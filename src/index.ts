export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** Supply a persistent store. Writes must replace a key atomically. */
export interface Storage {
  getItem(key: string): string | null | Promise<string | null>;
  setItem(key: string, value: string): unknown | Promise<unknown>;
}
export interface Operation {
  /** Stable, caller-supplied ID; use as the server idempotency key. */
  id: string;
  action: string;
  payload: Json;
}
export interface Entry extends Operation {
  createdAt: number;
  failures: number;
  nextAttemptAt: number;
  status: 'pending' | 'failed';
}
export type Outcome = 'success' | 'retry' | 'reject';
export interface QueueOptions {
  storage: Storage;
  /** Stable account/tenant identifier; not a credential. */
  scope: string;
  namespace?: string;
  /** Resolve fresh credentials for scope, never for an unrelated active user. */
  send(operation: Readonly<Operation>, scope: string): Promise<Outcome>;
  maxFailures?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  now?: () => number;
}
export interface FlushResult {
  sent: number;
  remaining: number;
  stopped: 'empty' | 'paused' | 'backoff' | 'failed';
  nextAttemptAt?: number;
}
interface State { version: 1; entries: Entry[] }

function nonEmpty(value: unknown, name: string): asserts value is string {
  if (typeof value !== 'string' || !value.trim() || value.length > 512) {
    throw new Error(`${name} must be a non-empty string of at most 512 characters`);
  }
}
function integer(value: number, name: string, min: number): number {
  if (!Number.isSafeInteger(value) || value < min) throw new Error(`Invalid ${name}`);
  return value;
}
function assertJson(value: unknown, ancestors = new Set<object>()): asserts value is Json {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return;
  if (typeof value === 'number' && Number.isFinite(value)) return;
  if (typeof value !== 'object' || value === null || ancestors.has(value)) throw new Error('Payload must contain only JSON values');
  ancestors.add(value);
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) assertJson(value[i], ancestors);
  } else {
    const proto = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) throw new Error('Payload must contain only plain JSON objects');
    for (const item of Object.values(value)) assertJson(item, ancestors);
  }
  ancestors.delete(value);
}
function clone<T>(value: T): T { return JSON.parse(JSON.stringify(value)) as T; }
function operationCopy(op: Operation): Operation {
  nonEmpty(op.id, 'id'); nonEmpty(op.action, 'action'); assertJson(op.payload);
  return clone({ id: op.id, action: op.action, payload: op.payload });
}
function validateState(raw: string | null): State {
  if (raw === null) return { version: 1, entries: [] };
  try {
    const state: State = JSON.parse(raw);
    if (state.version !== 1 || !Array.isArray(state.entries)) throw new Error();
    const seen = new Set<string>();
    for (const entry of state.entries) {
      operationCopy(entry);
      if (seen.has(entry.id)) throw new Error();
      seen.add(entry.id);
      integer(entry.createdAt, 'createdAt', 0);
      integer(entry.failures, 'failures', 0);
      integer(entry.nextAttemptAt, 'nextAttemptAt', 0);
      if (entry.status !== 'pending' && entry.status !== 'failed') throw new Error();
    }
    return state;
  } catch {
    // Never silently reset or overwrite unreadable state.
    throw new Error('Invalid or unsupported offline queue state; original data was not overwritten');
  }
}

/** One live instance per storage key. FIFO, explicit replay, no background service. */
export class OfflineQueue {
  private readonly storage: Storage;
  private readonly send: QueueOptions['send'];
  private readonly scope: string;
  private readonly key: string;
  private readonly maxFailures: number;
  private readonly baseDelayMs: number;
  private readonly maxDelayMs: number;
  private readonly now: () => number;
  private tail: Promise<unknown> = Promise.resolve();
  private paused = false;

  constructor(options: QueueOptions) {
    nonEmpty(options.scope, 'scope');
    const namespace = options.namespace ?? 'rn-offline-queue';
    nonEmpty(namespace, 'namespace');
    this.scope = options.scope;
    this.key = JSON.stringify([namespace, this.scope]);
    this.storage = options.storage;
    this.send = options.send;
    this.maxFailures = integer(options.maxFailures ?? 5, 'maxFailures', 1);
    this.baseDelayMs = integer(options.baseDelayMs ?? 1000, 'baseDelayMs', 1);
    this.maxDelayMs = integer(options.maxDelayMs ?? 60000, 'maxDelayMs', this.baseDelayMs);
    this.now = options.now ?? Date.now;
  }
  private clock(): number { return integer(this.now(), 'clock', 0); }
  private run<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.tail.then(fn);
    this.tail = result.then(() => undefined, () => undefined);
    return result;
  }
  private async load(): Promise<State> { return validateState(await this.storage.getItem(this.key)); }
  private async save(state: State): Promise<void> { await this.storage.setItem(this.key, JSON.stringify(state)); }

  /** Return only after storage acknowledges the write. */
  enqueue(op: Operation): Promise<Entry> {
    let copy: Operation;
    try { copy = operationCopy(op); } catch (error) { return Promise.reject(error); }
    return this.run(async () => {
      const state = await this.load();
      const existing = state.entries.find(e => e.id === copy.id);
      if (existing) {
        if (existing.action !== copy.action || JSON.stringify(existing.payload) !== JSON.stringify(copy.payload)) {
          throw new Error('Operation ID already exists with different contents');
        }
        return clone(existing);
      }
      const now = this.clock();
      const entry: Entry = { ...copy, createdAt: now, failures: 0, nextAttemptAt: now, status: 'pending' };
      state.entries.push(entry);
      await this.save(state);
      return clone(entry);
    });
  }
  list(): Promise<Entry[]> { return this.run(async () => clone((await this.load()).entries)); }

  /** Stops future sends, not a request already in flight. */
  pause(): void { this.paused = true; }
  resume(): void { this.paused = false; }

  /** A failed head blocks later operations until explicitly retried/discarded. */
  retryFailed(id: string): Promise<void> {
    return this.run(async () => {
      const state = await this.load();
      const entry = state.entries.find(e => e.id === id && e.status === 'failed');
      if (!entry) throw new Error('Failed operation not found');
      entry.status = 'pending'; entry.failures = 0; entry.nextAttemptAt = this.clock();
      await this.save(state);
    });
  }
  discardFailed(id: string): Promise<void> {
    return this.run(async () => {
      const state = await this.load();
      const index = state.entries.findIndex(e => e.id === id && e.status === 'failed');
      if (index < 0) throw new Error('Failed operation not found');
      state.entries.splice(index, 1); await this.save(state);
    });
  }

  /** Serialized per instance. Caller drives replay on reconnect / app resume. */
  flush(): Promise<FlushResult> {
    return this.run(async () => {
      const state = await this.load();
      let sent = 0;
      const stop = (stopped: FlushResult['stopped'], nextAttemptAt?: number): FlushResult => ({
        sent, remaining: state.entries.length, stopped, ...(nextAttemptAt === undefined ? {} : { nextAttemptAt })
      });
      while (state.entries.length) {
        if (this.paused) return stop('paused');
        const head = state.entries[0]!;
        if (head.status === 'failed') return stop('failed');
        if (head.nextAttemptAt > this.clock()) return stop('backoff', head.nextAttemptAt);
        let outcome: Outcome;
        try { outcome = await this.send(operationCopy(head), this.scope); }
        catch { outcome = 'retry'; }
        if (outcome === 'success') {
          state.entries.shift();
          // If this write fails, reject flush. The stored ID can be replayed.
          await this.save(state); sent++; continue;
        }
        head.failures++;
        if (outcome === 'reject' || head.failures >= this.maxFailures) {
          head.status = 'failed'; await this.save(state); return stop('failed');
        }
        const delay = Math.min(this.maxDelayMs, this.baseDelayMs * 2 ** Math.min(head.failures - 1, 1024));
        head.nextAttemptAt = Math.min(Number.MAX_SAFE_INTEGER, this.clock() + delay);
        await this.save(state);
        return stop('backoff', head.nextAttemptAt);
      }
      return stop('empty');
    });
  }
}
export function createOfflineQueue(options: QueueOptions): OfflineQueue { return new OfflineQueue(options); }
