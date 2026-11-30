// CRUD + error-mapping tests for the "postgres" module.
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

await db.execute("DROP TABLE IF EXISTS ap_crud, ap_kinds, ap_u");
await db.execute(
  "CREATE TABLE ap_crud (id serial PRIMARY KEY, name text NOT NULL, age int)",
);

let r = await db.execute(
  "INSERT INTO ap_crud (name, age) VALUES ($1, $2)",
  "alice",
  30,
);
assert(r.changes === 1, "insert changes=1");
r = await db.execute(
  "INSERT INTO ap_crud (name, age) VALUES ($1, $2)",
  "bob",
  25,
);
assert(r.changes === 1, "insert2 changes=1");

const alice = await db.queryOne(
  "SELECT * FROM ap_crud WHERE name = $1",
  "alice",
);
assert(alice.name === "alice" && alice.age === 30, "queryOne alice");
assert(typeof alice.id === "number", "id is number");

const names = [];
for await (const row of db.query(
  "SELECT name FROM ap_crud ORDER BY age DESC",
)) {
  names.push(row.name);
}
assert(names.length === 2 && names[0] === "alice", "query order");

const missing = await db.queryOne(
  "SELECT * FROM ap_crud WHERE name = $1",
  "nobody",
);
assert(missing === null, "queryOne missing -> null");

r = await db.execute("UPDATE ap_crud SET age = age + 1 WHERE name = $1", "bob");
assert(r.changes === 1, "update changes=1");
r = await db.execute("DELETE FROM ap_crud WHERE name = $1", "bob");
assert(r.changes === 1, "delete changes=1");

// changes=0: a matched-nothing UPDATE and any DDL
r = await db.execute(
  "UPDATE ap_crud SET age = age + 1 WHERE name = $1",
  "nobody",
);
assert(r.changes === 0, "no-match update changes=0");
r = await db.execute("CREATE TABLE ap_noop (n int)");
assert(r.changes === 0, "DDL changes=0");
await db.execute("DROP TABLE ap_noop");

// one call = one statement: semicolon-separated SQL is rejected outright
let multiErr = null;
try {
  await db.execute(
    "INSERT INTO ap_crud (name) VALUES ('x'); INSERT INTO ap_crud (name) VALUES ('y')",
  );
} catch (e) {
  multiErr = String(e);
}
assert(
  multiErr && multiErr.includes("multiple commands"),
  `multi-statement execute rejected (got: ${multiErr})`,
);

// two autocommit calls = two transactions: the earlier one survives a later failure
await db.execute("INSERT INTO ap_crud (name) VALUES ('first')");
let laterErr = null;
try {
  await db.execute("INSERT INTO ap_crud (name) VALUES (1/0)");
} catch (e) {
  laterErr = String(e);
}
assert(laterErr, "division by zero throws");
const kept = await db.queryOne(
  "SELECT count(*)::int AS c FROM ap_crud WHERE name = 'first'",
);
assert(kept.c === 1, "earlier autocommit call kept after a later call fails");

// one multi-row INSERT is one statement = one implicit transaction: if any row
// fails, the rows already staged are rolled back (no partial write). nextval is
// not transactional, so it advances even when the insert rolls back — that is
// what proves the statement really evaluated its first row. Without it, "0 rows"
// would pass just as well when the statement never ran at all.
await db.execute("DROP SEQUENCE IF EXISTS ap_crud_seq");
await db.execute("CREATE SEQUENCE ap_crud_seq");
// warm the sequence up so the first nextval below really moves last_value
// (a fresh sequence reports last_value=1/is_called=false, which would not)
await db.execute("SELECT nextval('ap_crud_seq')");
r = await db.execute(
  "INSERT INTO ap_crud (name, age) VALUES ('atomic-a', 1), ('atomic-b', 2)",
);
assert(r.changes === 2, "multi-row insert changes=2");
const seqBefore = await db.queryOne(
  "SELECT last_value, is_called FROM ap_crud_seq",
);
let badRowErr = null;
try {
  // row 1 evaluates nextval and would be staged; row 2 breaks name NOT NULL
  await db.execute(
    "INSERT INTO ap_crud (name, age) VALUES " +
      "('atomic-c', nextval('ap_crud_seq')::int), (NULL, 4)",
  );
} catch (e) {
  badRowErr = String(e);
}
assert(
  badRowErr && badRowErr.includes("23502"),
  `failing multi-row insert throws not-null (got: ${badRowErr})`,
);
const seqAfter = await db.queryOne(
  "SELECT last_value, is_called FROM ap_crud_seq",
);
assert(
  seqAfter.last_value > seqBefore.last_value,
  `statement evaluated its rows before failing (seq ${seqBefore.last_value} -> ${seqAfter.last_value})`,
);
const staged = await db.queryOne(
  "SELECT count(*)::int AS c FROM ap_crud WHERE name = 'atomic-c'",
);
assert(staged.c === 0, "staged row rolled back (statement is atomic)");

// null / bool / float bindings
await db.execute("CREATE TABLE ap_kinds (b boolean, f float8, t text)");
await db.execute("INSERT INTO ap_kinds VALUES ($1, $2, $3)", true, 1.5, null);
const k = await db.queryOne("SELECT * FROM ap_kinds");
assert(k.b === true && k.f === 1.5 && k.t === null, "bind kinds");

// strict mode: parameter-count mismatch -> RangeError
await db.execute("CREATE TABLE ap_u (id int PRIMARY KEY)");
let threw = false;
try {
  await db.execute("INSERT INTO ap_u VALUES ($1), ($2)", 1);
} catch (e) {
  threw = e instanceof RangeError;
}
assert(threw, "strict param count -> RangeError");

// unique violation (SQLSTATE 23505) -> RangeError
await db.execute("INSERT INTO ap_u VALUES ($1)", 1);
let isRange = false;
try {
  await db.execute("INSERT INTO ap_u VALUES ($1)", 1);
} catch (e) {
  isRange = e instanceof RangeError;
}
assert(isRange, "unique violation -> RangeError");

await db.execute("DROP TABLE IF EXISTS ap_crud, ap_kinds, ap_u");
await db.execute("DROP SEQUENCE IF EXISTS ap_crud_seq");
await db.close();

console.log(`crud: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("crud test failures");
