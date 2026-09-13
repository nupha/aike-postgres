// Exhaustive type round-trip tests for the "postgres" module.
//
// Covers every PostgreSQL type the module maps (scalars + arrays), NULL
// handling, and confirms unsupported types raise a clear error.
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
const eq = (a, b, msg) => assert(a === b, `${msg} (got ${JSON.stringify(a)})`);

// ── A. Scalar read ──────────────────────────────────────────────────────
const s = await db.queryOne(`SELECT
  true::boolean                         AS b,
  'A'::"char"                           AS c1,
  'ab'::char(5)                         AS bp,
  'nm'::name                            AS nm,
  1::smallint                           AS i2,
  2::int                                AS i4,
  3::bigint                             AS i8,
  1.5::real                             AS f4,
  2.5::double precision                 AS f8,
  -12345.678::numeric(20,3)             AS num,
  'hi'::text                            AS t,
  'hey'::varchar(10)                    AS v,
  '\\x0102ff'::bytea                    AS by,
  '{"a":1}'::json                       AS j,
  '{"b":2}'::jsonb                      AS jb,
  '11111111-2222-3333-4444-555555555555'::uuid AS u,
  42::oid                               AS o,
  '2024-01-02'::date                    AS d,
  '03:04:05.123'::time                  AS tm,
  '2024-01-02 03:04:05.123'::timestamp  AS ts,
  '2024-01-02 03:04:05+00'::timestamptz AS tstz`);

eq(s.b, true, "boolean");
eq(s.c1, 65, "char -> number (ascii)");
eq(s.bp, "ab   ", "bpchar -> padded string");
eq(s.nm, "nm", "name -> string");
eq(s.i2, 1, "smallint");
eq(s.i4, 2, "int");
eq(s.i8, 3, "bigint");
eq(s.f4, 1.5, "real");
eq(s.f8, 2.5, "double");
eq(s.num, "-12345.678", "numeric -> exact string");
eq(s.t, "hi", "text");
eq(s.v, "hey", "varchar");
assert(s.by instanceof Uint8Array && s.by.length === 3 && s.by[2] === 255, "bytea");
eq(s.j.a, 1, "json");
eq(s.jb.b, 2, "jsonb");
eq(s.u, "11111111-2222-3333-4444-555555555555", "uuid");
eq(s.o, 42, "oid");
eq(s.d, "2024-01-02", "date");
assert(s.tm.startsWith("03:04:05.123"), "time w/ fraction");
assert(s.ts.startsWith("2024-01-02T03:04:05.123"), "timestamp w/ fraction");
assert(s.tstz.startsWith("2024-01-02T03:04:05"), "timestamptz");

// ── B. Array read ───────────────────────────────────────────────────────
const a = await db.queryOne(`SELECT
  ARRAY[true,false]::boolean[]              AS ab,
  ARRAY[65,66]::"char"[]                    AS ac,
  ARRAY[1,2]::smallint[]                    AS ai2,
  ARRAY[1,2]::int[]                         AS ai4,
  ARRAY[1,2]::bigint[]                      AS ai8,
  ARRAY[1.5,2.5]::real[]                    AS af4,
  ARRAY[1.5,2.5]::double precision[]        AS af8,
  ARRAY[1,2]::numeric[]                     AS anum,
  ARRAY['x','y']::text[]                    AS at,
  ARRAY['x','y']::varchar(10)[]             AS av,
  ARRAY['ab','cd']::char(5)[]               AS abp,
  ARRAY['nm']::name[]                       AS anm,
  ARRAY['\\x0102'::bytea]                   AS aby,
  ARRAY['{"a":1}'::json]                    AS aj,
  ARRAY['{"b":2}'::jsonb]                   AS ajb,
  ARRAY['11111111-2222-3333-4444-555555555555'::uuid] AS au,
  ARRAY['2024-01-02'::date]                 AS ad,
  ARRAY['03:04:05'::time]                   AS atm,
  ARRAY['2024-01-02 03:04:05'::timestamp]   AS ats,
  ARRAY['2024-01-02 03:04:05+00'::timestamptz] AS atstz,
  ARRAY[42]::oid[]                          AS ao,
  ARRAY[1,NULL,3]::int[]                    AS anull,
  ARRAY[]::int[]                            AS aempty`);

assert(Array.isArray(a.ab) && a.ab[0] === true && a.ab[1] === false, "bool[]");
assert(Array.isArray(a.ac) && a.ac[0] === 65 && a.ac[1] === 66, "char[]");
assert(Array.isArray(a.ai2) && a.ai2[0] === 1 && a.ai2[1] === 2, "smallint[]");
assert(Array.isArray(a.ai4) && a.ai4[0] === 1 && a.ai4[1] === 2, "int[]");
assert(Array.isArray(a.ai8) && a.ai8[0] === 1 && a.ai8[1] === 2, "bigint[]");
assert(Array.isArray(a.af4) && a.af4[0] === 1.5 && a.af4[1] === 2.5, "real[]");
assert(Array.isArray(a.af8) && a.af8[0] === 1.5 && a.af8[1] === 2.5, "double[]");
assert(Array.isArray(a.anum) && a.anum[0] === "1" && a.anum[1] === "2", "numeric[]");
assert(Array.isArray(a.at) && a.at[0] === "x" && a.at[1] === "y", "text[]");
assert(Array.isArray(a.av) && a.av[0] === "x" && a.av[1] === "y", "varchar[]");
assert(Array.isArray(a.abp) && a.abp[0] === "ab   " && a.abp[1] === "cd   ", "char(5)[]");
assert(Array.isArray(a.anm) && a.anm[0] === "nm", "name[]");
assert(
  Array.isArray(a.aby) && a.aby[0] instanceof Uint8Array && a.aby[0][1] === 2,
  "bytea[]",
);
assert(Array.isArray(a.aj) && a.aj[0].a === 1, "json[]");
assert(Array.isArray(a.ajb) && a.ajb[0].b === 2, "jsonb[]");
assert(Array.isArray(a.au) && a.au[0] === "11111111-2222-3333-4444-555555555555", "uuid[]");
assert(Array.isArray(a.ad) && a.ad[0] === "2024-01-02", "date[]");
assert(Array.isArray(a.atm) && a.atm[0].startsWith("03:04:05"), "time[]");
assert(Array.isArray(a.ats) && a.ats[0].startsWith("2024-01-02T03:04:05"), "timestamp[]");
assert(Array.isArray(a.atstz) && a.atstz[0].startsWith("2024-01-02T03:04:05"), "timestamptz[]");
assert(Array.isArray(a.ao) && a.ao[0] === 42, "oid[]");
assert(
  Array.isArray(a.anull) && a.anull.length === 3 && a.anull[0] === 1 && a.anull[1] === null && a.anull[2] === 3,
  "int[] with NULL element",
);
assert(Array.isArray(a.aempty) && a.aempty.length === 0, "empty int[]");

// ── C. Scalar + array write (bindings) ──────────────────────────────────
await db.execute("DROP TABLE IF EXISTS ap_t2");
await db.execute(`CREATE TABLE ap_t2 (
  b boolean, i2 smallint, i4 int, i8 bigint, f4 real, f8 double precision,
  num numeric, t text, v varchar(10), by bytea, j json, jb jsonb, u uuid, o oid,
  d date, tm time, ts timestamp, tstz timestamptz,
  ab boolean[], ai4 int[], ai8 bigint[], af8 double precision[], anum numeric[],
  at text[], aby bytea[], ajb jsonb[], au uuid[], ad date[], atstz timestamptz[])`);
await db.execute(
  `INSERT INTO ap_t2 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,
     $15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29)`,
  true,
  1,
  2,
  3,
  1.5,
  2.5,
  "10",
  "hi",
  "hey",
  new Uint8Array([1, 2]),
  { a: 1 },
  { b: 2 },
  "11111111-2222-3333-4444-555555555555",
  42,
  "2024-01-02",
  "03:04:05",
  "2024-01-02T03:04:05",
  "2024-01-02T03:04:05Z",
  [true, false],
  [1, 2, 3],
  [4, 5],
  [1.5, 2.5],
  ["1", "2"],
  ["x", "y"],
  [new Uint8Array([9, 8])],
  [{ k: 1 }],
  ["11111111-2222-3333-4444-555555555555"],
  ["2024-01-02"],
  ["2024-01-02T03:04:05Z"],
);
const w = await db.queryOne("SELECT * FROM ap_t2");
eq(w.b, true, "write boolean");
eq(w.i2, 1, "write smallint");
eq(w.i4, 2, "write int");
eq(w.i8, 3, "write bigint");
eq(w.f4, 1.5, "write real");
eq(w.f8, 2.5, "write double");
eq(w.num, "10", "write numeric");
eq(w.t, "hi", "write text");
eq(w.v, "hey", "write varchar");
assert(w.by instanceof Uint8Array && w.by[1] === 2, "write bytea");
eq(w.j.a, 1, "write json");
eq(w.jb.b, 2, "write jsonb");
eq(w.u, "11111111-2222-3333-4444-555555555555", "write uuid");
eq(w.o, 42, "write oid");
eq(w.d, "2024-01-02", "write date");
assert(w.tm.startsWith("03:04:05"), "write time");
assert(w.ts.startsWith("2024-01-02T03:04:05"), "write timestamp");
assert(w.tstz.startsWith("2024-01-02T03:04:05"), "write timestamptz");
assert(Array.isArray(w.ab) && w.ab[0] === true && w.ab[1] === false, "write bool[]");
assert(Array.isArray(w.ai4) && w.ai4[2] === 3, "write int[]");
assert(Array.isArray(w.ai8) && w.ai8[1] === 5, "write bigint[]");
assert(Array.isArray(w.af8) && w.af8[1] === 2.5, "write double[]");
assert(Array.isArray(w.anum) && w.anum[0] === "1", "write numeric[]");
assert(Array.isArray(w.at) && w.at[0] === "x", "write text[]");
assert(Array.isArray(w.aby) && w.aby[0] instanceof Uint8Array && w.aby[0][0] === 9, "write bytea[]");
assert(Array.isArray(w.ajb) && w.ajb[0].k === 1, "write jsonb[]");
assert(Array.isArray(w.au) && w.au[0].length === 36, "write uuid[]");
assert(Array.isArray(w.ad) && w.ad[0] === "2024-01-02", "write date[]");
assert(Array.isArray(w.atstz) && w.atstz[0].startsWith("2024-01-02T03:04:05"), "write timestamptz[]");
await db.execute("DROP TABLE ap_t2");

// ── D. Unsupported types must raise, not silently mangle ────────────────
const unsupported = [
  ["'1 day'::interval", "interval"],
  ["'1.2.3.4'::inet", "inet"],
  ["'1.2.3.4/24'::cidr", "cidr"],
  ["'08:00:00+01'::timetz", "timetz"],
  ["'1.50'::money", "money"],
  ["'<a/>'::xml", "xml"],
  ["'[1,3)'::int4range", "int4range"],
  ["'(1,1)'::point", "point"],
  ["'$.a'::jsonpath", "jsonpath"],
  ["'08:00:00:00:00:01'::macaddr", "macaddr"],
  ["'a:1'::tsvector", "tsvector"],
];
for (const [expr, name] of unsupported) {
  let threw = false;
  try {
    await db.queryOne(`SELECT ${expr} AS v`);
  } catch (e) {
    threw = true;
  }
  assert(threw, `${name}: unsupported -> throws`);
}

await db.close();
console.log(`types_full: ${pass} passed, ${fail} failed`);
if (fail) throw new Error("types_full failures");
