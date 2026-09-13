// Type round-trip tests for the "postgres" module.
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

await db.execute("DROP TABLE IF EXISTS ap_types");
await db.execute(`CREATE TABLE ap_types (
  id serial PRIMARY KEY,
  b boolean,
  i2 smallint,
  i4 int,
  i8 bigint,
  f4 real,
  f8 double precision,
  num numeric(20,5),
  t text,
  v varchar(10),
  by bytea,
  j jsonb,
  u uuid,
  d date,
  tm time,
  ts timestamp,
  tstz timestamptz,
  ia int[],
  ta text[]
)`);

const uuid = "11111111-2222-3333-4444-555555555555";
await db.execute(
  `INSERT INTO ap_types (b,i2,i4,i8,f4,f8,num,t,v,by,j,u,d,tm,ts,tstz,ia,ta)
   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`,
  true,
  1,
  2,
  3,
  1.5,
  2.5,
  "12345.67890",
  "hi",
  "hey",
  new Uint8Array([1, 2, 255]),
  { a: 1, b: [2, 3] },
  uuid,
  "2024-01-02",
  "03:04:05",
  "2024-01-02T03:04:05",
  "2024-01-02T03:04:05Z",
  [1, 2, 3],
  ["x", "y"],
);

const row = await db.queryOne("SELECT * FROM ap_types");
assert(row.b === true, "boolean");
assert(row.i2 === 1 && row.i4 === 2 && row.i8 === 3, "integers");
assert(row.f4 === 1.5 && row.f8 === 2.5, "floats");
assert(row.num === "12345.67890", "numeric -> exact string");
assert(row.t === "hi" && row.v === "hey", "text");
assert(
  row.by instanceof Uint8Array && row.by.length === 3 && row.by[2] === 255,
  "bytea -> Uint8Array",
);
assert(
  row.j && row.j.a === 1 && Array.isArray(row.j.b) && row.j.b[1] === 3,
  "jsonb -> object",
);
assert(row.u === uuid, "uuid -> string");
assert(row.d === "2024-01-02", "date -> string");
assert(row.tm.startsWith("03:04:05"), "time -> string");
assert(row.ts.startsWith("2024-01-02T03:04:05"), "timestamp -> string");
assert(row.tstz.startsWith("2024-01-02T03:04:05"), "timestamptz -> string");
assert(
  Array.isArray(row.ia) && row.ia.length === 3 && row.ia[2] === 3,
  "int[] -> array",
);
assert(
  Array.isArray(row.ta) && row.ta[0] === "x" && row.ta[1] === "y",
  "text[] -> array",
);

// NULL across typed columns
await db.execute("INSERT INTO ap_types (b, num, j) VALUES ($1, $2, $3)", null, null, null);
const nul = await db.queryOne("SELECT b, num, j FROM ap_types WHERE id = 2");
assert(nul.b === null && nul.num === null && nul.j === null, "null round-trip");

// numeric precision: sign, zero, large exact value, NaN
const nums = await db.queryOne(
  "SELECT (-12345.678::numeric(20,3)) AS a, 0::numeric AS z, " +
    "123456789012345678901.123::numeric AS big, 'NaN'::numeric AS nan",
);
assert(nums.a === "-12345.678", "negative numeric exact");
assert(nums.z === "0", "zero numeric");
assert(nums.big === "123456789012345678901.123", "large numeric exact");
assert(nums.nan === "NaN", "numeric NaN");

// safeIntegers: int8 -> bigint
const big = new Database(connStr, { maxSize: 2, safeIntegers: true });
const bigRow = await big.queryOne("SELECT 9007199254740993::bigint AS big");
assert(bigRow.big === 9007199254740993n, "safeIntegers -> bigint");
await big.close();

await db.execute("DROP TABLE IF EXISTS ap_types");
await db.close();

console.log(`types: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("types test failures");
