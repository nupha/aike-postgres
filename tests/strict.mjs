// Strict-mode binding-count checks, on both the pooled and transactional paths.
//
// `strict` used to be hardcoded to `false` inside `transaction.rs`, so a
// transaction silently ignored the Database's setting. These assertions pin the
// flag through both paths.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const db = new Database(connStr, { maxSize: 4, strict: true });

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

// Capture the error type and whether the message named both counts.
async function capture(fn) {
  try {
    await fn();
    return { ok: true };
  } catch (e) {
    return { ok: false, range: e instanceof RangeError, text: String(e) };
  }
}

await db.execute("DROP TABLE IF EXISTS ap_strict");
await db.execute("CREATE TABLE ap_strict (id int)");

// Pooled path: a mismatch under strict is a RangeError naming both counts.
let r = await capture(() => db.execute("INSERT INTO ap_strict VALUES ($1), ($2)", 1));
assert(!r.ok, "pooled mismatch throws");
assert(r.range, "pooled mismatch -> RangeError");
assert(
  r.text.includes("2") && r.text.includes("1"),
  `pooled mismatch names both counts (got: ${r.text})`,
);

// The same mismatch through the streaming path.
r = await capture(async () => {
  for await (const _ of db.query("SELECT * FROM ap_strict WHERE id = $1", 1, 2)) {
  }
});
assert(!r.ok, "pooled query mismatch throws");
assert(r.range, "pooled query mismatch -> RangeError");

// Transactional path — this is what regressed: `strict` was not plumbed
// through TxInner, so all three methods took the non-strict branch.
const tx = await db.begin();
r = await capture(() => tx.execute("INSERT INTO ap_strict VALUES ($1), ($2)", 1));
assert(!r.ok, "tx.execute mismatch throws");
assert(r.range, "tx.execute mismatch -> RangeError");

r = await capture(() => tx.queryOne("SELECT id FROM ap_strict WHERE id = $1", 1, 2));
assert(!r.ok, "tx.queryOne mismatch throws");
assert(r.range, "tx.queryOne mismatch -> RangeError");

r = await capture(async () => {
  for await (const _ of tx.query("SELECT * FROM ap_strict WHERE id = $1", 1, 2)) {
  }
});
assert(!r.ok, "tx.query mismatch throws");
assert(r.range, "tx.query mismatch -> RangeError");

await tx.rollback();

// A correct count still works inside a transaction, so the check above is not
// simply rejecting everything.
const tx2 = await db.begin();
const ok = await tx2.execute("INSERT INTO ap_strict VALUES ($1)", 7);
assert(ok.changes === 1, "tx.execute correct count still works");
await tx2.commit();
const back = await db.queryOne("SELECT count(*)::int AS c FROM ap_strict");
assert(back.c === 1, "row committed");

await db.execute("DROP TABLE IF EXISTS ap_strict");
await db.close();

console.log(`strict: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("strict test failures");
