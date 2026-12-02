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

// ── a statement's call order is kept, and savepoint() waits off the loop ──
// Two things used to be wrong here:
//
//  1. Order. Every method hands its work to the runtime's task pool, so which
//     task reached the connection first was decided by the scheduler, not by the
//     order of the calls. `tx.execute(x)` without an await could be overtaken by
//     the next call: a savepoint() then landed *before* x, and rolling back to
//     it undid the wrong rows (measured 3/30). The same race broke
//     read-your-writes: `execute` then `queryOne` read a stale table 2/40 times.
//  2. Blocking. savepoint() used to spin `block_on` on the JS thread while it
//     waited, freezing the loop for the whole statement.
//
// Assert the outcome, not a timing artefact. Two contracts:
//   * read-your-writes: a read must see a write issued (un-awaited) before it;
//   * savepoint placement: a savepoint taken after an un-awaited write must sit
//     *after* it, so rolling back to it keeps that row.
//
// Both need concurrency to be exercised: with one quiet connection the task pool
// usually happens to run things in order, so the race hides (measured 0/60
// serially but 12/150 with six workers on the unfixed build).
await db.execute("DROP TABLE IF EXISTS ap_order");
await db.execute("CREATE TABLE ap_order (id int, tag int)");

const WORKERS = 6;
const ROUNDS = 10;
let rywBad = 0;
let orderBad = 0;

async function orderWorker(w) {
  for (let r = 0; r < ROUNDS; r++) {
    const tx = await db.begin();
    tx.execute("INSERT INTO ap_order VALUES ($1, $2)", w * 100000 + r, r);
    const seen = await tx.queryOne(
      "SELECT count(*)::int AS n FROM ap_order WHERE id = $1",
      w * 100000 + r,
    );
    if (seen.n !== 1) rywBad++;
    await tx.commit();

    const tx2 = await db.begin();
    tx2.execute("INSERT INTO ap_order VALUES ($1, $2)", 9000000 + w * 100000 + r, r);
    const sp = await tx2.savepoint();
    await tx2.execute("INSERT INTO ap_order VALUES ($1, $2)", 8000000 + w * 100000 + r, r);
    await sp.rollback();
    await tx2.commit();
    const keep = await db.queryOne(
      "SELECT count(*)::int AS n FROM ap_order WHERE id = $1",
      9000000 + w * 100000 + r,
    );
    if (keep.n !== 1) orderBad++;
  }
}

await Promise.all(Array.from({ length: WORKERS }, (_, w) => orderWorker(w)));
const orderRuns = WORKERS * ROUNDS;
assert(rywBad === 0, `read-your-writes held under concurrency (${rywBad}/${orderRuns} stale)`);
assert(orderBad === 0, `savepoints landed in call order (${orderBad}/${orderRuns} misplaced)`);

// The wait itself must still be asynchronous: with a 0.6 s statement queued
// ahead, the heartbeat has to tick while savepoint() waits for its turn.
const tx = await db.begin();
const slow = tx.execute("SELECT pg_sleep(0.6)");
const spBeats = beats;
const sp = await withTimeout(tx.savepoint(), 10000, "savepoint behind pg_sleep");
assert(beats - spBeats >= 2, `event loop ticked while savepoint() waited (${beats - spBeats} ticks)`);
await sp.release();
await slow;
await tx.commit();

await db.execute("DROP TABLE IF EXISTS ap_order");

clearInterval(heartbeat);
await db.close();

console.log(`pool_exhaustion: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("pool exhaustion test failures");
