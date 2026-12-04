const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createOfflineQueue } = require('../dist');
function memory() {
  const data = new Map();
  return { data, getItem: async k => data.get(k) ?? null, setItem: async (k,v) => { data.set(k,v); } };
}
const op = (id, payload = { value: id }) => ({ id, action: 'submit', payload });
function queue(storage, send = async () => 'success', options = {}) {
  return createOfflineQueue({ storage, scope: 'alice', send, ...options });
}
test('persisted operations survive recreation and replay in order', async () => {
  const storage = memory(); const calls = [];
  const first = queue(storage); await first.enqueue(op('a')); await first.enqueue(op('b'));
  const next = queue(storage, async (o, s) => { calls.push([o.id,s]); return 'success'; });
  assert.deepEqual(await next.flush(), { sent: 2, remaining: 0, stopped: 'empty' });
  assert.deepEqual(calls, [['a','alice'],['b','alice']]); assert.deepEqual(await queue(storage).list(), []);
});
test('accounts and namespaces cannot read each other’s queues', async () => {
  const storage = memory(); const a = queue(storage); const b = queue(storage, undefined, {scope:'bob'});
  await a.enqueue(op('same')); await b.enqueue(op('same', {bob:true}));
  assert.equal((await a.list())[0].payload.value, 'same');
  assert.deepEqual((await b.list())[0].payload, {bob:true});
  assert.deepEqual(await queue(storage, undefined, {namespace:'other'}).list(), []);
  await b.flush(); assert.equal((await a.list()).length, 1);
});
test('concurrent enqueues are serialized without losing entries', async () => {
  const q = queue(memory()); await Promise.all(Array.from({length: 40}, (_,i) => q.enqueue(op(String(i)))));
  assert.deepEqual((await q.list()).map(o=>o.id), Array.from({length:40},(_,i)=>String(i)));
});
test('concurrent flushes do not duplicate a successful send in one instance', async () => {
  let calls = 0; const q = queue(memory(), async () => { calls++; return 'success'; });
  await q.enqueue(op('a')); await Promise.all([q.flush(),q.flush(),q.flush()]); assert.equal(calls,1);
});
test('same ID and contents deduplicate pending entries; conflicting contents fail', async () => {
  const q = queue(memory()); await q.enqueue(op('a')); await q.enqueue(op('a'));
  await assert.rejects(q.enqueue(op('a', {changed:true})), /different contents/); assert.equal((await q.list()).length,1);
});
test('payload and returned entries are defensive copies', async () => {
  const q = queue(memory()); const original = op('a',{nested:{n:1}}); const p = q.enqueue(original);
  original.payload.nested.n = 5; const saved = await p; saved.payload.nested.n = 9;
  const entries = await q.list(); entries[0].payload.nested.n = 10;
  assert.equal((await q.list())[0].payload.nested.n,1);
});
test('retries use persisted exponential backoff and keep FIFO', async () => {
  const store = memory(); let now=100; let calls=0; const send = async () => { calls++; return calls<3?'retry':'success'; };
  let q = queue(store,send,{now:()=>now,baseDelayMs:10,maxDelayMs:100});
  await q.enqueue(op('a')); await q.enqueue(op('b'));
  assert.deepEqual(await q.flush(),{sent:0,remaining:2,stopped:'backoff',nextAttemptAt:110});
  q=queue(store,send,{now:()=>now,baseDelayMs:10,maxDelayMs:100});
  assert.equal((await q.flush()).nextAttemptAt,110); assert.equal(calls,1); now=110;
  assert.equal((await q.flush()).nextAttemptAt,130); now=130; assert.equal((await q.flush()).sent,2);
});
test('transport exceptions retry; retry limit retains failed head', async () => {
  let now=100; const q=queue(memory(),async()=>{throw Error('network');},{now:()=>now,maxFailures:2,baseDelayMs:5});
  await q.enqueue(op('a')); await q.enqueue(op('b')); await q.flush(); now=105;
  assert.equal((await q.flush()).stopped,'failed'); assert.equal((await q.list())[0].failures,2);
  await q.discardFailed('a'); assert.equal((await q.list())[0].id,'b');
});
test('permanent rejection can be explicitly retried', async()=>{
  let outcome='reject'; const q=queue(memory(),async()=>outcome);
  await q.enqueue(op('a')); assert.equal((await q.flush()).stopped,'failed');
  outcome='success'; await q.retryFailed('a'); assert.equal((await q.flush()).sent,1);
});
test('pause prevents new sends, including after an in-flight send completes', async()=>{
  let finish, started; const gate=new Promise(r=>{finish=r;}); const began=new Promise(r=>{started=r;});
  const q=queue(memory(),async()=>{started(); await gate; return 'success';});
  await q.enqueue(op('a')); await q.enqueue(op('b')); const flushing=q.flush(); await began;
  q.pause(); finish(); assert.deepEqual(await flushing,{sent:1,remaining:1,stopped:'paused'});
  assert.equal((await q.flush()).sent,0); q.resume(); assert.equal((await q.flush()).sent,1);
});
test('failed initial persistence never acknowledges an enqueue', async()=>{
  const store=memory(); const set=store.setItem; store.setItem=async()=>{throw Error('disk full');};
  const q=queue(store); await assert.rejects(q.enqueue(op('a')),/disk full/);
  store.setItem=set; assert.deepEqual(await q.list(),[]); await q.enqueue(op('b')); assert.equal((await q.list()).length,1);
});
test('acknowledgement write failure preserves ID for replay after recreation', async()=>{
  const store=memory(); let fail=false; const set=store.setItem; const ids=[];
  store.setItem=async(k,v)=>{if(fail)throw Error('write failed'); return set(k,v);};
  const q=queue(store,async(o)=>{ids.push(o.id); fail=true; return 'success';});
  await q.enqueue(op('stable')); await assert.rejects(q.flush(),/write failed/); fail=false;
  const restarted=queue(store,async(o)=>{ids.push(o.id);return 'success';});
  assert.equal((await restarted.flush()).sent,1); assert.deepEqual(ids,['stable','stable']);
});
test('corrupt and unsupported state is not overwritten', async()=>{
  const store=memory(); const q=queue(store); await q.enqueue(op('a')); const k=[...store.data.keys()][0];
  for(const raw of ['{broken','{"version":2,"entries":[]}','{"version":1,"entries":[{}]}']){
    store.data.set(k,raw); await assert.rejects(q.enqueue(op('b')),/Invalid or unsupported/); assert.equal(store.data.get(k),raw);
  }
});
test('invalid JSON, sparse arrays, cycles and invalid IDs are rejected', async()=>{
  const q=queue(memory()); const cyclic={};cyclic.self=cyclic;
  for(const value of [undefined,NaN,Infinity,()=>{},new Date(),[,,],cyclic,{x:undefined}]) await assert.rejects(q.enqueue(op('x',value===undefined?{x:value}:value)),/JSON/);
  await assert.rejects(q.enqueue(op('')),/id/); assert.deepEqual(await q.list(),[]);
});
test('synchronous key/value adapters work', async()=>{
  const data=new Map(); const q=queue({getItem:k=>data.get(k)??null,setItem:(k,v)=>data.set(k,v)});
  await q.enqueue(op('a')); assert.equal((await q.flush()).sent,1);
});
test('operation metadata and authentication tokens supplied outside operation are not persisted', async()=>{
  const store=memory();const q=queue(store);await q.enqueue({...op('a'),headers:{Authorization:'secret'}});
  const raw=[...store.data.values()][0];assert.ok(!raw.includes('secret'));assert.ok(!raw.includes('headers'));
});
test('a real second Node process can read a file-persisted queue and replay it', async()=>{
  const fs=require('node:fs'); const os=require('node:os'); const path=require('node:path'); const {spawnSync}=require('node:child_process');
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'offline-queue-'));
  try {
    const filename=path.join(dir,'queue.json'); const modulePath=require.resolve('../dist');
    const prelude=`const fs=require('node:fs');const {createOfflineQueue}=require(${JSON.stringify(modulePath)});const f=${JSON.stringify(filename)};const q=createOfflineQueue({scope:'alice',storage:{getItem:()=>fs.existsSync(f)?fs.readFileSync(f,'utf8'):null,setItem:(_k,v)=>{fs.writeFileSync(f+'.tmp',v);fs.renameSync(f+'.tmp',f);}},send:async o=>{console.log(o.id);return 'success';}});`;
    let result=spawnSync(process.execPath,['-e',prelude+`q.enqueue({id:'restart-id',action:'submit',payload:{x:1}}).catch(e=>{console.error(e);process.exitCode=1;});`],{encoding:'utf8'});
    assert.equal(result.status,0,result.stderr);
    result=spawnSync(process.execPath,['-e',prelude+`q.flush().then(r=>console.log(JSON.stringify(r))).catch(e=>{console.error(e);process.exitCode=1;});`],{encoding:'utf8'});
    assert.equal(result.status,0,result.stderr); assert.match(result.stdout,/restart-id/); assert.match(result.stdout,/"sent":1/);
    assert.deepEqual(JSON.parse(fs.readFileSync(filename,'utf8')).entries,[]);
  } finally {fs.rmSync(dir,{recursive:true,force:true});}
});
