export type Json = null | boolean | number | string | Json[] | {
    [key: string]: Json;
};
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
/** One live instance per storage key. FIFO, explicit replay, no background service. */
export declare class OfflineQueue {
    private readonly storage;
    private readonly send;
    private readonly scope;
    private readonly key;
    private readonly maxFailures;
    private readonly baseDelayMs;
    private readonly maxDelayMs;
    private readonly now;
    private tail;
    private paused;
    constructor(options: QueueOptions);
    private clock;
    private run;
    private load;
    private save;
    /** Return only after storage acknowledges the write. */
    enqueue(op: Operation): Promise<Entry>;
    list(): Promise<Entry[]>;
    /** Stops future sends, not a request already in flight. */
    pause(): void;
    resume(): void;
    /** A failed head blocks later operations until explicitly retried/discarded. */
    retryFailed(id: string): Promise<void>;
    discardFailed(id: string): Promise<void>;
    /** Serialized per instance. Caller drives replay on reconnect / app resume. */
    flush(): Promise<FlushResult>;
}
export declare function createOfflineQueue(options: QueueOptions): OfflineQueue;
