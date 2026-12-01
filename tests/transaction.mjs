// Transaction + Savepoint tests for the "postgres" module.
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

await db.execute("DROP TABLE IF EXISTS ap_tx");
await db.execute("CREATE TABLE ap_tx (id serial PRIMARY KEY, n int)");

// commit persists
let tx = await db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 1);
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 2);
await tx.commit();
let cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 2, "commit persisted 2 rows");

// rollback discards
tx = await db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 3);
await tx.rollback();
cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 2, "rollback discarded");

// savepoint partial rollback
tx = await db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 10);
const sp = await tx.savepoint();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 20);
await sp.rollback();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 30);
await tx.commit();
const kept = [];
for await (const row of db.query(
  "SELECT n FROM ap_tx WHERE n >= 10 ORDER BY n",
)) {
  kept.push(row.n);
}
assert(
  kept.length === 2 && kept[0] === 10 && kept[1] === 30,
  "savepoint rollback keeps 10 and 30",
);

// release
tx = await db.begin();
const sp2 = await tx.savepoint();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 40);
await sp2.release();
await tx.commit();
cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 5, "savepoint release keeps work");

// tx.query / tx.queryOne see uncommitted rows on the same connection
tx = await db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 99);
const one = await tx.queryOne("SELECT n FROM ap_tx WHERE n = $1", 99);
assert(one.n === 99, "tx.queryOne sees own writes");
const many = [];
for await (const row of tx.query("SELECT n FROM ap_tx ORDER BY n")) {
  many.push(row.n);
}
assert(many.length === 6, "tx.query streams all rows");
const outside = await db.queryOne(
  "SELECT count(*)::int AS c FROM ap_tx WHERE n = $1",
  99,
);
assert(outside.c === 0, "db.queryOne does not see tx's uncommitted row");
await tx.rollback();
cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 5, "rollback after mixed work");

// tx methods throw after commit/rollback
for (const end of ["commit", "rollback"]) {
  tx = await db.begin();
  await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 50);
  await tx[end]();
  const calls = [
    () => tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 51),
    () => tx.queryOne("SELECT n FROM ap_tx WHERE n = $1", 50),
    () => tx.commit(),
    () => tx.rollback(),
  ];
  for (const fn of calls) {
    try {
      await fn();
      throw Error("expected throw");
    } catch (e) {
      assert(
        String(e).includes("transaction is already closed"),
        `after ${end}, method throws closed (got: ${e})`,
      );
    }
  }
  assert(true, `${end} closes tx for further methods`);
}

// ── multiple transactions: parallel, isolated, independent outcomes ──
await db.execute("DROP TABLE IF EXISTS ap_tx_conc, ap_tx_log, ap_tx_dlk");
await db.execute("CREATE TABLE ap_tx_conc (n int PRIMARY KEY)");
await db.execute("CREATE TABLE ap_tx_log (msg text)");
await db.execute("CREATE TABLE ap_tx_dlk (n int PRIMARY KEY)");

// each tx owns its own connection, so a slow tx does not queue the others
const t1 = await db.begin();
const t2 = await db.begin();
const t0 = Date.now();
const elapsed = {};
const slow = (async () => {
  await t1.execute("SELECT pg_sleep(1.5)");
  elapsed.slow = Date.now() - t0;
})();
const fast = (async () => {
  await t2.execute("INSERT INTO ap_tx_log (msg) VALUES ('fast')");
  elapsed.fast = Date.now() - t0;
})();
await Promise.all([slow, fast]);
assert(
  elapsed.fast < 1000,
  `concurrent tx not queued behind a sleeping one (fast=${elapsed.fast}ms, slow=${elapsed.slow}ms)`,
);
assert(elapsed.slow >= 1400, `pg_sleep actually slept (${elapsed.slow}ms)`);

// no uncommitted reads across transactions
await t1.execute("INSERT INTO ap_tx_conc (n) VALUES (1)");
const unseen = await t2.queryOne("SELECT count(*)::int AS c FROM ap_tx_conc");
assert(unseen.c === 0, "tx2 does not see tx1's uncommitted row");

// a conflicting insert waits on the server-side row lock tx1 holds
let t2Done = false;
const blocked = t2.execute("INSERT INTO ap_tx_conc (n) VALUES (1)").then(() => {
  t2Done = true;
});
await new Promise((r) => setTimeout(r, 500));
assert(!t2Done, "conflicting insert blocked by tx1's row lock");
await t1.rollback(); // releases the lock
await blocked; // tx1's row is gone, so the insert proceeds
await t2.commit();
const locked = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx_conc");
assert(locked.c === 1, "only the winning insert survives");

// one tx commits while another is still open: outcomes are independent
const ta = await db.begin();
const tb = await db.begin();
await ta.execute("INSERT INTO ap_tx_log (msg) VALUES ('a')");
await tb.execute("INSERT INTO ap_tx_log (msg) VALUES ('b')");
await tb.commit();
await ta.rollback();
const logs = await db.queryOne(
  "SELECT array_agg(msg ORDER BY msg) AS m FROM ap_tx_log",
);
assert(
  JSON.stringify(logs.m) === '["b","fast"]',
  `independent outcomes (got ${JSON.stringify(logs.m)})`,
);

// opposite lock order deadlocks: exactly one side dies with SQLSTATE 40P01
const d1 = await db.begin();
const d2 = await db.begin();
await d1.execute("INSERT INTO ap_tx_dlk VALUES (1)");
await d2.execute("INSERT INTO ap_tx_dlk VALUES (2)");
const settled = await Promise.allSettled([
  d1.execute("INSERT INTO ap_tx_dlk VALUES (2)"),
  d2.execute("INSERT INTO ap_tx_dlk VALUES (1)"),
]);
const aborted = settled.filter((s) => s.status === "rejected");
assert(
  aborted.length === 1,
  `deadlock aborts exactly one side (got ${aborted.length})`,
);
assert(
  aborted.length === 1 &&
    String(aborted[0].reason).includes("deadlock detected (SQLSTATE 40P01)"),
  `abort carries 40P01 (got: ${aborted.length ? aborted[0].reason : "n/a"})`,
);
// the aborted tx is dead; the survivor just needs to be closed
await d1.rollback();
await d2.rollback();

await db.execute(
  "DROP TABLE IF EXISTS ap_tx, ap_tx_conc, ap_tx_log, ap_tx_dlk",
);
await db.close();

console.log(`transaction: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("transaction test failures");
