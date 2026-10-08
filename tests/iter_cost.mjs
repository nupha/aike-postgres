// Where does the per-row cost of a streaming scan actually go?
//
// Compares the postgres scan against a pure-JS async generator doing the same
// number of `for await` iterations. The generator involves no extension code at
// all, so the gap between the two is the engine's per-iteration protocol —
// which is what makes row batching (see adjusts.md item 3) unable to help.
//
// Run with the same aike that runs `make test`; do NOT compare across builds,
// and note that a packaged/distro aike may not even load this module (see
// adjusts.md, "模块解析顺序").
// Not part of `make test` — timings only.
import { Database } from "postgres";

const db = new Database("postgres://test:test@192.168.0.5:5432/testing", {
  maxSize: 8,
});
const N = Number(process.env.PROBE_ROWS ?? 20000);

function report(label, n, ms) {
  console.log(
    `${label.padEnd(42)} ${String(n).padStart(6)} iters ${String(ms).padStart(6)}ms ` +
      `${(ms * 1e6 / Math.max(n, 1)).toFixed(0).padStart(7)} ns/iter`,
  );
}

await db.execute("DROP TABLE IF EXISTS ap_it");
await db.execute("CREATE TABLE ap_it (id bigint PRIMARY KEY, name text, score float8)");
await db.execute(
  "INSERT INTO ap_it (id, name, score) SELECT g, 'n-' || g, g / 1000.0 FROM generate_series(0, $1) g",
  N - 1,
);

// 1. Pure-JS async generator, yields undefined: the floor for N `for await`
//    iterations with nothing from the extension involved.
async function* genScalar(n) {
  for (let i = 0; i < n; i++) yield undefined;
}
{
  const t = Date.now();
  let seen = 0;
  for await (const _ of genScalar(N)) seen++;
  report("JS async gen, yield undefined", seen, Date.now() - t);
}

// 2. Same, but yields a pre-built 3-property object: isolates the per-row object
//    the consumer receives from the per-iteration protocol.
const proto = { id: 0, name: "", score: 0 };
async function* genObject(n) {
  for (let i = 0; i < n; i++) yield proto;
}
{
  const t = Date.now();
  let seen = 0;
  for await (const _ of genObject(N)) seen++;
  report("JS async gen, yield shared object", seen, Date.now() - t);
}

// 3. A plain synchronous `for` over the same count, for scale.
{
  const t = Date.now();
  let acc = 0;
  for (let i = 0; i < N; i++) acc += i;
  report("plain JS for loop", N, Date.now() - t);
}

// 4. The real thing: N `for await` iterations over the native async iterator.
{
  const t = Date.now();
  let seen = 0;
  for await (const _ of db.query("SELECT id, name, score FROM ap_it ORDER BY id")) seen++;
  report("postgres db.query, 3 cols", seen, Date.now() - t);
}

await db.execute("DROP TABLE IF EXISTS ap_it");
await db.close();
