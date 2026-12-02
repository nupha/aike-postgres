// A transaction's statements must run in the order they were called.
//
// Every method hands its work to the module's shared tokio runtime, so which
// task reaches the connection first is decided by the scheduler — before the
// call-order chain, that had nothing to do with the order the calls were made
// in. Two user-visible consequences, both silent:
//
//   * read-your-writes broke: `tx.execute(w); tx.queryOne(...)` — the write not
//     awaited — could run the read first and return stale rows (8/150 with six
//     workers on the previous build);
//   * savepoint placement broke: a savepoint taken after an un-awaited write
//     could land *before* it, so `rollback()` undid the wrong rows (4/150).
//
// Concurrency is what exposes it: one quiet connection usually happens to run in
// order, so the serial case alone does not pin this down.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const db = new Database(connStr, { maxSize: 4 });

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

await db.execute("DROP TABLE IF EXISTS ap_order_seq");
await db.execute("CREATE TABLE ap_order_seq (id int, tag int)");

// ── read-your-writes under concurrency ──
const WORKERS = 6;
const ROUNDS = 10;
let rywBad = 0;
let savepointBad = 0;

async function worker(w) {
  for (let r = 0; r < ROUNDS; r++) {
    const id = w * 100000 + r;

    // Write not awaited, then a read on the same transaction.
    const tx = await db.begin();
    tx.execute("INSERT INTO ap_order_seq VALUES ($1, $2)", id, r);
    const seen = await tx.queryOne(
      "SELECT count(*)::int AS n FROM ap_order_seq WHERE id = $1",
      id,
    );
    if (seen.n !== 1) rywBad++;
    await tx.commit();

    // Write not awaited, savepoint, another write, roll back to the savepoint.
    const tx2 = await db.begin();
    tx2.execute("INSERT INTO ap_order_seq VALUES ($1, $2)", id + 9000000, r);
    const sp = await tx2.savepoint();
    await tx2.execute("INSERT INTO ap_order_seq VALUES ($1, $2)", id + 8000000, r);
    await sp.rollback();
    await tx2.commit();
    const kept = await db.queryOne(
      "SELECT count(*)::int AS n FROM ap_order_seq WHERE id = $1",
      id + 9000000,
    );
    if (kept.n !== 1) savepointBad++;
  }
}

await Promise.all(Array.from({ length: WORKERS }, (_, w) => worker(w)));
const runs = WORKERS * ROUNDS;

assert(rywBad === 0, `read-your-writes held under concurrency (${rywBad}/${runs} stale reads)`);
assert(savepointBad === 0, `savepoints landed after the writes they follow (${savepointBad}/${runs} misplaced)`);

// ── the same two contracts serially ──
// Cheap, and they name the failure precisely when concurrency is not the trigger.
// Ids are far outside the concurrent range above so the two sections cannot
// collide.
const s1 = await db.begin();
s1.execute("INSERT INTO ap_order_seq VALUES ($1, $2)", 7000001, 1);
const own = await s1.queryOne("SELECT tag FROM ap_order_seq WHERE id = $1", 7000001);
assert(own?.tag === 1, "a serial transaction reads its own un-awaited write");
await s1.commit();

const s2 = await db.begin();
s2.execute("INSERT INTO ap_order_seq VALUES ($1, $2)", 7000002, 2);
const sp2 = await s2.savepoint();
await s2.execute("INSERT INTO ap_order_seq VALUES ($1, $2)", 7000003, 3);
await sp2.rollback();
await s2.commit();
const keptTwo = await db.queryOne("SELECT count(*)::int AS n FROM ap_order_seq WHERE id = 7000002");
const goneThree = await db.queryOne("SELECT count(*)::int AS n FROM ap_order_seq WHERE id = 7000003");
assert(keptTwo.n === 1, "the row before the savepoint survived the rollback");
assert(goneThree.n === 0, "the row after the savepoint was undone");

await db.execute("DROP TABLE IF EXISTS ap_order_seq");
await db.close();

console.log(`ordering: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("statement ordering test failures");
