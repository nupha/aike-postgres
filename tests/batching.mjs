// Batch-boundary regression tests for the row-batching streaming path.
//
// The producer hands rows over in batches of BATCH_ROWS (64) and marks the
// final one `exhausted`. Every row count below sits relative to that boundary,
// because the interesting failures are all off-by-one at the seam: a dropped
// tail row, a lost `exhausted` flag (which strands the closing `for await`
// probe), or a spurious empty batch at the end.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const BATCH_ROWS = 64;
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

await db.execute("DROP TABLE IF EXISTS ap_batch");
await db.execute("CREATE TABLE ap_batch (id int PRIMARY KEY, tag text)");

// One bulk insert, then every boundary count is served by a range query so the
// rows themselves are identical apart from how many there are.
await db.execute(
  "INSERT INTO ap_batch (id, tag) SELECT g, 'tag-' || g FROM generate_series(0, 300) g",
);

// Counts chosen to cover: empty result, single row, one short of a batch, an
// exact batch, one past a batch, and two exact batches plus a remainder.
const COUNTS = [
  0, 1, BATCH_ROWS - 1, BATCH_ROWS, BATCH_ROWS + 1,
  2 * BATCH_ROWS, 2 * BATCH_ROWS + 7, 301,
];

for (const n of COUNTS) {
  const rows = [];
  for await (const row of db.query(
    "SELECT id, tag FROM ap_batch WHERE id < $1 ORDER BY id",
    n,
  )) {
    rows.push(row);
  }
  assert(rows.length === n, `count=${n}: yielded ${rows.length} rows`);
  // Order and payload must survive batching, not just the row count. Guarded on
  // the count so a lost row reports as one clean failure instead of a throw
  // that hides the remaining cases.
  if (rows.length === n && n > 0) {
    const ids = rows.map((r) => r.id);
    assert(
      ids.every((v, i) => i === 0 || ids[i - 1] < v),
      `count=${n}: ids strictly ascending`,
    );
    assert(rows[0].tag === "tag-0", `count=${n}: first row tag`);
    assert(rows[n - 1].tag === `tag-${n - 1}`, `count=${n}: last row tag`);
  }
}

// A row whose values are wider than the batch boundary must not be split or
// merged: every row carries both columns, including at the seam.
const wide = [];
for await (const row of db.query(
  "SELECT id, tag FROM ap_batch WHERE id < $1 ORDER BY id",
  BATCH_ROWS + 3,
)) {
  wide.push(row);
}
assert(
  wide.length === BATCH_ROWS + 3 &&
    wide.every((r) => typeof r.id === "number" && typeof r.tag === "string"),
  "every row keeps both columns across the seam",
);

// Abandoning a cursor early must not wedge the pool: the producer stops on the
// next failed send and the connection returns.
for (let i = 0; i < 5; i++) {
  let taken = 0;
  for await (const row of db.query("SELECT id FROM ap_batch ORDER BY id")) {
    if (++taken === 3) break;
  }
  assert(taken === 3, `early break #${i} stops after 3 rows`);
}
// The pool is only 4 wide, so this would time out if early breaks leaked.
const after = await db.queryOne("SELECT count(*)::int AS c FROM ap_batch");
assert(after.c === 301, "pool still usable after early breaks");

// `queryOne` reads a single row and must not be affected by the batching path.
const one = await db.queryOne(
  "SELECT id, tag FROM ap_batch WHERE id = $1",
  BATCH_ROWS,
);
assert(one.id === BATCH_ROWS && one.tag === `tag-${BATCH_ROWS}`, "queryOne id");

// A statement with no result rows at all still terminates.
const none = await db.queryOne(
  "SELECT id FROM ap_batch WHERE id < 0",
);
assert(none === null, "queryOne empty -> null");

await db.execute("DROP TABLE IF EXISTS ap_batch");
await db.close();

console.log(`batching: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("batching test failures");
