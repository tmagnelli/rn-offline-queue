"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.OfflineQueue = void 0;
exports.createOfflineQueue = createOfflineQueue;
function nonEmpty(value, name) {
    if (typeof value !== 'string' || !value.trim() || value.length > 512) {
        throw new Error(`${name} must be a non-empty string of at most 512 characters`);
    }
}
function integer(value, name, min) {
    if (!Number.isSafeInteger(value) || value < min)
        throw new Error(`Invalid ${name}`);
    return value;
}
function assertJson(value, ancestors = new Set()) {
    if (value === null || typeof value === 'string' || typeof value === 'boolean')
        return;
    if (typeof value === 'number' && Number.isFinite(value))
        return;
    if (typeof value !== 'object' || value === null || ancestors.has(value))
        throw new Error('Payload must contain only JSON values');
    ancestors.add(value);
    if (Array.isArray(value)) {
        for (let i = 0; i < value.length; i++)
            assertJson(value[i], ancestors);
    }
    else {
        const proto = Object.getPrototypeOf(value);
        if (proto !== Object.prototype && proto !== null)
            throw new Error('Payload must contain only plain JSON objects');
        for (const item of Object.values(value))
            assertJson(item, ancestors);
    }
    ancestors.delete(value);
}
function clone(value) { return JSON.parse(JSON.stringify(value)); }
function operationCopy(op) {
    nonEmpty(op.id, 'id');
    nonEmpty(op.action, 'action');
    assertJson(op.payload);
    return clone({ id: op.id, action: op.action, payload: op.payload });
}
function validateState(raw) {
    if (raw === null)
        return { version: 1, entries: [] };
    try {
        const state = JSON.parse(raw);
        if (state.version !== 1 || !Array.isArray(state.entries))
            throw new Error();
        const seen = new Set();
        for (const entry of state.entries) {
            operationCopy(entry);
            if (seen.has(entry.id))
                throw new Error();
            seen.add(entry.id);
            integer(entry.createdAt, 'createdAt', 0);
            integer(entry.failures, 'failures', 0);
            integer(entry.nextAttemptAt, 'nextAttemptAt', 0);
            if (entry.status !== 'pending' && entry.status !== 'failed')
                throw new Error();
        }
        return state;
    }
    catch {
        // Never silently reset or overwrite unreadable state.
        throw new Error('Invalid or unsupported offline queue state; original data was not overwritten');
    }
}
/** One live instance per storage key. FIFO, explicit replay, no background service. */
class OfflineQueue {
    constructor(options) {
        var _a, _b, _c, _d, _e;
        this.tail = Promise.resolve();
        this.paused = false;
        nonEmpty(options.scope, 'scope');
        const namespace = (_a = options.namespace) !== null && _a !== void 0 ? _a : 'rn-offline-queue';
        nonEmpty(namespace, 'namespace');
        this.scope = options.scope;
        this.key = JSON.stringify([namespace, this.scope]);
        this.storage = options.storage;
        this.send = options.send;
        this.maxFailures = integer((_b = options.maxFailures) !== null && _b !== void 0 ? _b : 5, 'maxFailures', 1);
        this.baseDelayMs = integer((_c = options.baseDelayMs) !== null && _c !== void 0 ? _c : 1000, 'baseDelayMs', 1);
        this.maxDelayMs = integer((_d = options.maxDelayMs) !== null && _d !== void 0 ? _d : 60000, 'maxDelayMs', this.baseDelayMs);
        this.now = (_e = options.now) !== null && _e !== void 0 ? _e : Date.now;
    }
    clock() { return integer(this.now(), 'clock', 0); }
    run(fn) {
        const result = this.tail.then(fn);
        this.tail = result.then(() => undefined, () => undefined);
        return result;
    }
    async load() { return validateState(await this.storage.getItem(this.key)); }
    async save(state) { await this.storage.setItem(this.key, JSON.stringify(state)); }
    /** Return only after storage acknowledges the write. */
    enqueue(op) {
        let copy;
        try {
            copy = operationCopy(op);
        }
        catch (error) {
            return Promise.reject(error);
        }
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
            const entry = { ...copy, createdAt: now, failures: 0, nextAttemptAt: now, status: 'pending' };
            state.entries.push(entry);
            await this.save(state);
            return clone(entry);
        });
    }
    list() { return this.run(async () => clone((await this.load()).entries)); }
    /** Stops future sends, not a request already in flight. */
    pause() { this.paused = true; }
    resume() { this.paused = false; }
    /** A failed head blocks later operations until explicitly retried/discarded. */
    retryFailed(id) {
        return this.run(async () => {
            const state = await this.load();
            const entry = state.entries.find(e => e.id === id && e.status === 'failed');
            if (!entry)
                throw new Error('Failed operation not found');
            entry.status = 'pending';
            entry.failures = 0;
            entry.nextAttemptAt = this.clock();
            await this.save(state);
        });
    }
    discardFailed(id) {
        return this.run(async () => {
            const state = await this.load();
            const index = state.entries.findIndex(e => e.id === id && e.status === 'failed');
            if (index < 0)
                throw new Error('Failed operation not found');
            state.entries.splice(index, 1);
            await this.save(state);
        });
    }
    /** Serialized per instance. Caller drives replay on reconnect / app resume. */
    flush() {
        return this.run(async () => {
            const state = await this.load();
            let sent = 0;
            const stop = (stopped, nextAttemptAt) => ({
                sent, remaining: state.entries.length, stopped, ...(nextAttemptAt === undefined ? {} : { nextAttemptAt })
            });
            while (state.entries.length) {
                if (this.paused)
                    return stop('paused');
                const head = state.entries[0];
                if (head.status === 'failed')
                    return stop('failed');
                if (head.nextAttemptAt > this.clock())
                    return stop('backoff', head.nextAttemptAt);
                let outcome;
                try {
                    outcome = await this.send(operationCopy(head), this.scope);
                }
                catch {
                    outcome = 'retry';
                }
                if (outcome === 'success') {
                    state.entries.shift();
                    // If this write fails, reject flush. The stored ID can be replayed.
                    await this.save(state);
                    sent++;
                    continue;
                }
                head.failures++;
                if (outcome === 'reject' || head.failures >= this.maxFailures) {
                    head.status = 'failed';
                    await this.save(state);
                    return stop('failed');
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
exports.OfflineQueue = OfflineQueue;
function createOfflineQueue(options) { return new OfflineQueue(options); }
