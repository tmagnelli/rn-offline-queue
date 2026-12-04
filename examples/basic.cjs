// Demonstration only: memory storage is not durable on a real device.
const { createOfflineQueue } = require('../dist');
const data = new Map();
let online = false;
const queue = createOfflineQueue({
  scope: 'example-user',
  storage: { getItem: key => data.get(key) ?? null, setItem: (key, value) => data.set(key, value) },
  send: async operation => {
    if (!online) return 'retry';
    console.log('Sending operation:', operation.id);
    return 'success';
  },
});
(async () => {
  await queue.enqueue({ id: 'demo-operation', action: 'create-order', payload: { quantity: 2 } });
  console.log('While offline:', await queue.list());
  online = true;
  console.log('After reconnect:', await queue.flush());
})().catch(error => { console.error(error); process.exitCode = 1; });
