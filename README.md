# rn-offline-queue

A tiny, storage-agnostic persistent operation queue for React Native and Expo. Built for applications that cannot assume a reliable internet connection, particularly shared devices where different users sign in and out.

**Early release (0.1.0).** The TypeScript core is covered by automated Node.js tests. Native-device integration has not yet been verified. Contributions and reproducible bug reports are welcome.

## Why?

A request can reach a server just before a mobile client loses connectivity. A naive retry may duplicate the operation; clearing an in-memory queue on restart may lose it. A shared device also needs to avoid replaying a previous user's operations with a new user's credentials.

This library provides a small headless outbox with explicit account scoping, persistent FIFO replay, stable operation IDs, bounded retries and visible failed operations. It is not a replacement for a full offline database or a sync engine.

## Installation

Until a registry release is available, build from this repository:

```sh
npm install
npm test
npm pack
```

Install the generated `.tgz` in your React Native application with `npm install /path/to/tmagnelli-rn-offline-queue-0.1.0.tgz`.

The planned npm package name is `@tmagnelli/rn-offline-queue` (subject to ownership and availability). The core has **zero runtime dependencies**. Supply your own persistent storage and network transport.

## Quick start

```ts
import { createOfflineQueue } from '@tmagnelli/rn-offline-queue';
import AsyncStorage from '@react-native-async-storage/async-storage';

// Construct exactly one live instance for this account/tenant and namespace.
const queue = createOfflineQueue({
  storage: AsyncStorage,
  scope: 'tenant-42:user-17',
  maxFailures: 5,
  send: async (operation, scope) => {
    // Application-specific functions: resolve credentials for this exact scope.
    const token = await getTokenForActiveScope(scope);
    if (!token) return 'retry';
    const response = await fetch('https://api.example.com/operations', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${token}`,
        'Idempotency-Key': operation.id,
      },
      body: JSON.stringify({ action: operation.action, payload: operation.payload }),
    });
    if (response.ok) return 'success';
    if (response.status === 401 || response.status === 408 ||
        response.status === 429 || response.status >= 500) return 'retry';
    return 'reject';
  },
});

// Generate a unique ID in your app and retain it for this logical operation.
await queue.enqueue({
  id: 'order-1e58a4b9',
  action: 'create-order',
  payload: { productId: 123, quantity: 2 },
});

// Trigger on reconnect, app resume, or an explicit retry timer.
const result = await queue.flush();
console.log(result);
// { sent: 1, remaining: 0, stopped: 'empty' }
```

`getTokenForActiveScope` is a placeholder that your application must implement. Use a bounded request timeout in your transport. Do not put credentials in `payload`. Generate collision-resistant operation IDs using your application's UUID generator rather than a constant as in the illustration.

For AsyncStorage versions exposing `createAsyncStorage`, pass the returned storage instance instead. For MMKV, use a small adapter:

```ts
const storage = {
  getItem: (key: string) => mmkv.getString(key) ?? null,
  setItem: (key: string, value: string) => mmkv.set(key, value),
};
```

The MMKV instance is supplied by your app. The core only uses the adapter's `getItem` and `setItem` methods. Actual adapter/device integration is not yet tested.

## Connectivity and session lifecycle

The core deliberately does not own network listeners or background execution. Use your existing connectivity manager (e.g. NetInfo) to trigger `flush()` when connected and on app resume. If `stopped === 'backoff'`, schedule another flush no earlier than `nextAttemptAt` while the same user is active; cancel timers and listeners when signing out. Reachability events are hints, not proof that a server is reachable. Catch and report storage errors rather than ignoring them.

On logout, call `queue.pause()` immediately, cancel application-owned timers, invalidate the scope's credentials, and cancel in-flight network work where supported. Create a distinct queue for the next account. `pause()` does not cancel an already-started request. Do not resume a queue for a different user or use whichever token happens to be globally active in the transport.

## API

| Method | Behavior |
| --- | --- |
| `createOfflineQueue(options)` | Create a queue bound to a namespace and account scope. |
| `enqueue(operation)` | Persist a JSON operation before acknowledging it. Same pending ID and serialized contents are deduplicated; conflicting reuse throws. |
| `list()` | Return independent copies of persisted entries. |
| `flush()` | Replay in FIFO order, removing an operation after transport success and storage acknowledgement. |
| `pause()` / `resume()` | Gate future sends in this instance. |
| `retryFailed(id)` | Reset a failed operation's failure count and make it eligible for replay. |
| `discardFailed(id)` | Explicitly remove a failed operation; irreversible. |

`flush()` returns `sent`, `remaining`, `stopped` (`empty`, `paused`, `backoff`, `failed`), and `nextAttemptAt` when appropriate. A failed head blocks later operations until retried or discarded. `maxFailures` counts observed unsuccessful outcomes, not process deaths during a request. Backoff defaults to 1 second, doubling up to 60 seconds. The transport returns `success`, `retry`, or `reject`; thrown transport errors are retried. HTTP status classification is the transport's responsibility.

## Reliability contract and limitations

- At-least-once **replay semantics**, not guaranteed delivery: no server acknowledgement means an operation may be retried. Retry limits, permanent failures, storage loss, user decisions or lack of reconnect can prevent eventual delivery.
- Exactly-once effects require **server-side idempotency** scoped to the authenticated account. A server commit followed by client failure can cause a repeated request using the same ID. Completed IDs are not retained locally; use a stable ID and a suitable server retention policy.
- A storage adapter must provide atomic replacement of a key and durable acknowledgement for the guarantees you need. Clearing app data, uninstalling, storage failure or a device failure may still lose operations.
- Only one live queue instance per storage/namespace/scope is supported. There is no cross-process lock or transactional database. Mutating operations and sends are serialized within one instance; a slow send can delay enqueues and reads. Use a transport timeout and keep queues small.
- A corrupt or unknown storage format raises an error instead of silently replacing the data. The format is versioned; migrations will be required if it changes.
- Queue keys separate accounts logically, **not cryptographically**. The library does not encrypt payloads or provide a security boundary. Do not store secrets or sensitive personal data in plaintext stores. Use encrypted storage if needed and apply your own retention and account-deletion policy.
- No autonomous scheduling, native background tasks, automatic token refresh, conflict resolution, or native-device verification in this release. iOS/Android may suspend or terminate applications.

## Development

Requires Node.js 20+ and npm. TypeScript 5.8.3 is pinned as a development dependency.

```sh
npm install
npm test
npm pack --dry-run
```

Tests cover restart/replay, per-account and namespace separation, concurrent calls, retry/backoff, duplicate IDs, logout pause, failure retention, corrupt data, payload validation and acknowledgement failure. See `test/` for executable cases. CI runs these core tests on Node 20 and 22.

## Roadmap

- Validate AsyncStorage and MMKV adapters on real Android and iOS devices.
- Provide a tested React Native example and lifecycle integration.
- Add a transactional SQLite adapter with migration and large-queue support.
- Investigate transport cancellation, retry jitter, and a nonblocking enqueue architecture.
- Add integration tests covering process termination and server-side idempotency.

## License

MIT. See [LICENSE](LICENSE).
