// Regression for #288: `begin()` and `savepoint()` used to wait for a pooled
// connection (and for the transaction's statement mutex) with
// `runtime().block_on(...)` — i.e. on the JS thread itself. The resources they
// waited for can only be released by JS continuations, so an exhausted pool
// froze the whole event loop forever: no error, no heartbeat, no recovery.
//
// These assertions pin the async contract: the calls may wait, but the event
// loop keeps running while they do, and the wait always ends.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const db = new Database(connStr, { maxSize: 2 });

let pass = 0;
let fail = 0;
function assert(cond, msg) {
  if (cond) {
    pass++;
  } else {
    fail++;
    console.error("FAIL:", msg);
  }
}

// Heartbeat: ticks every 100 ms as long as the event loop is alive.
let beats = 0;
const heartbeat = setInterval(() => {
  beats++;
}, 100);

// Never let a regression turn into a hanging test process.
function withTimeout(promise, ms, label) {
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      setTimeout(() => reject(new Error(`${label}: no result within ${ms}ms`)), ms);
    }),
  ]);
}

// ── Concurrent transactions > maxSize ──
// Pool of 2, three transactions alive at once. The third `begin()` has to wait
// for a connection; it must yield instead of freezing the loop, and must
// complete once one of the first two commits.
const finishedTx = [];
async function transaction(i) {
  const tx = await db.begin();
  // Hold the connection briefly so the third begin() really has to wait.
  await tx.queryOne("SELECT count(*)::int AS n FROM (SELECT pg_sleep(0.3)) s");
  finishedTx.push(i);
  await tx.commit();
}

const before = beats;
await withTimeout(
  Promise.all([transaction(1), transaction(2), transaction(3)]),
  10000,
  "3 concurrent transactions on maxSize 2",
);
assert(finishedTx.length === 3, "all 3 concurrent transactions completed");
assert(beats > before, "event loop ticked while begin() waited for a connection");

// ── savepoint() behind an in-flight statement ──
// `execute` holds the transaction mutex for the statement's duration, so
// `savepoint()` waits for it. That wait must be asynchronous too: it used to
// spin `block_on` on the JS thread for the whole statement.
//
// The statement has to be *running* before savepoint() is asked for, otherwise
// the two race: if savepoint wins the mutex it returns immediately and there is
// no wait to observe. Poll until the server reports our own pg_sleep backend.
const tx = await db.begin();
const slow = tx.execute("SELECT pg_sleep(2)");
let running = false;
for (let i = 0; i < 200; i++) {
  const row = await db.queryOne(
    "SELECT count(*)::int AS n FROM pg_stat_activity " +
      "WHERE query LIKE '%pg_sleep(2)%' AND state = 'active'",
  );
  if (row.n > 0) {
    running = true;
    break;
  }
  await Aike.sleep(10);
}
assert(running, "the statement was running before savepoint() was asked for");

const spBeats = beats;
const sp = await withTimeout(tx.savepoint(), 10000, "savepoint behind pg_sleep");
assert(beats - spBeats >= 2, `event loop ticked while savepoint() waited (${beats - spBeats} ticks)`);
await sp.release();
await slow;
await tx.commit();

clearInterval(heartbeat);
await db.close();

console.log(`pool_exhaustion: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("pool exhaustion test failures");
