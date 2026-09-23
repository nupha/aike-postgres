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
let tx = db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 1);
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 2);
await tx.commit();
let cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 2, "commit persisted 2 rows");

// rollback discards
tx = db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 3);
await tx.rollback();
cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 2, "rollback discarded");

// savepoint partial rollback
tx = db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 10);
const sp = tx.savepoint();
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
tx = db.begin();
const sp2 = tx.savepoint();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 40);
await sp2.release();
await tx.commit();
cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 5, "savepoint release keeps work");

// tx.query / tx.queryOne see uncommitted rows on the same connection
tx = db.begin();
await tx.execute("INSERT INTO ap_tx (n) VALUES ($1)", 99);
const one = await tx.queryOne("SELECT n FROM ap_tx WHERE n = $1", 99);
assert(one.n === 99, "tx.queryOne sees own writes");
const many = [];
for await (const row of tx.query("SELECT n FROM ap_tx ORDER BY n")) {
  many.push(row.n);
}
assert(many.length === 6, "tx.query streams all rows");
await tx.rollback();
cnt = await db.queryOne("SELECT count(*)::int AS c FROM ap_tx");
assert(cnt.c === 5, "rollback after mixed work");

// tx methods throw after commit/rollback
for (const end of ["commit", "rollback"]) {
  tx = db.begin();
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

await db.execute("DROP TABLE IF EXISTS ap_tx");
await db.close();

console.log(`transaction: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("transaction test failures");
