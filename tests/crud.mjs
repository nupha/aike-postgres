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
for await (const row of db.query("SELECT name FROM ap_crud ORDER BY age DESC")) {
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
await db.close();

console.log(`crud: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("crud test failures");
