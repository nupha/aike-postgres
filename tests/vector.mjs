// pgvector round-trip tests: vector, halfvec, sparsevec, bit, and arrays.
//
// Requires the pgvector extension. Skips (exit 0) when the server does not
// have it, so `make test` stays green without it.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const db = new Database(connStr, { maxSize: 4 });

async function hasVector() {
  try {
    await db.execute("CREATE EXTENSION IF NOT EXISTS vector");
  } catch {
    // May already exist without CREATE privilege; probe the type directly.
  }
  try {
    await db.queryOne("SELECT '[1,2,3]'::vector AS v");
    return true;
  } catch {
    return false;
  }
}

if (!(await hasVector())) {
  console.log("vector: skipped (pgvector not installed)");
  await db.close();
} else {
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
  const hasF16 = typeof Float16Array !== "undefined";

  // ── vector ──
  await db.execute("DROP TABLE IF EXISTS ap_vec");
  await db.execute("CREATE TABLE ap_vec (id serial PRIMARY KEY, e vector(3))");
  await db.execute("INSERT INTO ap_vec (e) VALUES ($1)", new Float32Array([1, 2, 3]));
  await db.execute("INSERT INTO ap_vec (e) VALUES ($1)", [4, 5, 6]);
  const r1 = await db.queryOne("SELECT e FROM ap_vec WHERE id = $1", 1);
  assert(r1.e instanceof Float32Array, "vector -> Float32Array");
  assert(r1.e.length === 3 && r1.e[0] === 1 && r1.e[2] === 3, "vector round-trip");
  await db.execute("UPDATE ap_vec SET e = $1 WHERE id = $2", new Float32Array([7, 8, 9]), 1);
  const r3 = await db.queryOne("SELECT e FROM ap_vec WHERE id = $1", 1);
  assert(r3.e[0] === 7 && r3.e[2] === 9, "vector update");
  const k = await db.queryOne(
    "SELECT id FROM ap_vec ORDER BY e <-> $1 LIMIT 1",
    new Float32Array([4, 5, 6]),
  );
  assert(k.id === 2, "vector KNN (<->)");
  await db.execute("INSERT INTO ap_vec (e) VALUES ($1)", null);
  const rn = await db.queryOne("SELECT e FROM ap_vec WHERE e IS NULL LIMIT 1");
  assert(rn.e === null, "vector NULL");

  // vector[] write + read.
  await db.execute("DROP TABLE IF EXISTS ap_vec_arr");
  await db.execute("CREATE TABLE ap_vec_arr (id serial PRIMARY KEY, es vector(3)[])");
  await db.execute("INSERT INTO ap_vec_arr (es) VALUES ($1)", [
    new Float32Array([1, 2, 3]),
    new Float32Array([4, 5, 6]),
  ]);
  const va = await db.queryOne("SELECT es FROM ap_vec_arr WHERE id = 1");
  assert(Array.isArray(va.es) && va.es.length === 2, "vector[] length");
  assert(va.es[0] instanceof Float32Array && va.es[0][2] === 3, "vector[] element 0");
  assert(va.es[1][0] === 4, "vector[] element 1");

  // ── halfvec ──
  await db.execute("DROP TABLE IF EXISTS ap_half");
  await db.execute("CREATE TABLE ap_half (id serial PRIMARY KEY, e halfvec(3))");
  await db.execute("INSERT INTO ap_half (e) VALUES ($1)", [1, 2, 3]);
  await db.execute("INSERT INTO ap_half (e) VALUES ($1)", [4, 5, 6]);
  const h1 = await db.queryOne("SELECT e FROM ap_half WHERE id = $1", 1);
  assert(h1.e.length === 3 && h1.e[0] === 1 && h1.e[2] === 3, "halfvec round-trip (number[])");
  const hk = await db.queryOne(
    "SELECT id FROM ap_half ORDER BY e <-> $1 LIMIT 1",
    [4, 5, 6],
  );
  assert(hk.id === 2, "halfvec KNN (<->)");
  if (hasF16) {
    await db.execute("INSERT INTO ap_half (e) VALUES ($1)", new Float16Array([7, 8, 9]));
    const h2 = await db.queryOne("SELECT e FROM ap_half WHERE e = $1", new Float16Array([7, 8, 9]));
    assert(h2.e instanceof Float16Array && h2.e[0] === 7, "halfvec Float16Array round-trip");
  }

  // ── sparsevec ──
  await db.execute("DROP TABLE IF EXISTS ap_sparse");
  await db.execute("CREATE TABLE ap_sparse (id serial PRIMARY KEY, e sparsevec(5))");
  const sv = { dim: 5, indices: [0, 2], values: [1.5, 2.5] };
  await db.execute("INSERT INTO ap_sparse (e) VALUES ($1)", sv);
  const s1 = await db.queryOne("SELECT e FROM ap_sparse WHERE id = 1");
  assert(s1.e.dim === 5, "sparsevec dim");
  assert(s1.e.indices instanceof Int32Array && s1.e.indices[0] === 0 && s1.e.indices[1] === 2, "sparsevec indices");
  assert(
    s1.e.values instanceof Float32Array && s1.e.values[0] === 1.5 && s1.e.values[1] === 2.5,
    "sparsevec values",
  );
  const sk = await db.queryOne(
    "SELECT id FROM ap_sparse ORDER BY e <-> $1 LIMIT 1",
    { dim: 5, indices: [0, 2], values: [1.5, 2.5] },
  );
  assert(sk.id === 1, "sparsevec KNN (<->)");

  // ── bit ──
  await db.execute("DROP TABLE IF EXISTS ap_bit");
  await db.execute("CREATE TABLE ap_bit (id serial PRIMARY KEY, b bit(8))");
  await db.execute("INSERT INTO ap_bit (b) VALUES ($1)", new Uint8Array([0xaa]));
  await db.execute("INSERT INTO ap_bit (b) VALUES ($1)", new Uint8Array([0xaa]));
  await db.execute("INSERT INTO ap_bit (b) VALUES ($1)", new Uint8Array([0x55]));
  const b1 = await db.queryOne("SELECT b FROM ap_bit WHERE id = 1");
  assert(b1.b instanceof Uint8Array && b1.b[0] === 0xaa, "bit -> Uint8Array");
  const bk = await db.queryOne(
    "SELECT id FROM ap_bit ORDER BY b <~> $1 LIMIT 1",
    new Uint8Array([0xaa]),
  );
  assert(bk.id === 1 || bk.id === 2, "bit KNN (<~> hamming)");
  const bj = await db.queryOne(
    "SELECT id FROM ap_bit ORDER BY b <%> $1 LIMIT 1",
    new Uint8Array([0xaa]),
  );
  assert(bj.id === 1 || bj.id === 2, "bit KNN (<%> jaccard)");

  // ── array reads of the custom types ──
  const arr = await db.queryOne(`SELECT
    ARRAY['[1,2,3]'::halfvec, '[4,5,6]'::halfvec]   AS hv,
    ARRAY['{1:1,3:2}/5'::sparsevec]                 AS sv,
    ARRAY['101'::bit(3), '011'::bit(3)]             AS bv`);
  assert(Array.isArray(arr.hv) && arr.hv[0].length === 3 && arr.hv[0][2] === 3, "halfvec[]");
  assert(Array.isArray(arr.sv) && arr.sv[0].dim === 5 && arr.sv[0].values[1] === 2, "sparsevec[]");
  assert(Array.isArray(arr.bv) && arr.bv[0] instanceof Uint8Array, "bit[]");

  await db.execute("DROP TABLE ap_vec, ap_vec_arr, ap_half, ap_sparse, ap_bit");
  await db.close();
  console.log(`vector: ${pass} passed, ${fail} failed`);
  if (fail) throw new Error("vector test failures");
}
