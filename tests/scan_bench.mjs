// Scan benchmark for the "postgres" module.
//
// Not part of `make test` — it prints timings instead of asserting.
//
// Three sections:
//   1. throughput of a plain `for await` scan;
//   2. a per-column cost check (is building the row object significant?);
//   3. a producer/consumer split check (is the producer ever the bottleneck?).
//
// Section 3 is the one that explains the scan numbers: giving the producer a
// multi-second head start does not make draining any faster, so a scan's cost
// is the engine's per-`next()` cost, not the producer's row rate or the
// extension's channel traffic. Row batching therefore does not move end-to-end
// scan time — see adjusts.md.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const ROWS = Number(process.env.SCAN_ROWS ?? 20000);
const ROUNDS = Number(process.env.SCAN_ROUNDS ?? 3);
const db = new Database(connStr, { maxSize: 8 });

// Busy-wait rather than a timer: the producer runs on the tokio runtime, so
// spinning the JS thread still lets it get ahead, which is what section 3 needs.
function spin(ms) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
  }
}

function report(label, n, ms, note = "") {
  console.log(
    `${label.padEnd(36)} ${String(n).padStart(6)} rows ${String(ms).padStart(6)}ms ` +
      `${(ms * 1e6 / Math.max(n, 1)).toFixed(0).padStart(7)} ns/row ${note}`,
  );
}

await db.execute("DROP TABLE IF EXISTS ap_scan");
await db.execute("CREATE TABLE ap_scan (id bigint PRIMARY KEY, name text, score float8)");
await db.execute(
  "INSERT INTO ap_scan (id, name, score) " +
    "SELECT g, 'name-' || g, g / 1000.0 FROM generate_series(0, $1) g",
  ROWS - 1,
);
const have = await db.queryOne("SELECT count(*)::int AS c FROM ap_scan");
console.log(`rows in table: ${have.c}`);

// 1. Throughput.
for (let round = 0; round < ROUNDS; round++) {
  const t = Date.now();
  let seen = 0;
  let checksum = 0;
  for await (const row of db.query("SELECT id, name, score FROM ap_scan ORDER BY id")) {
    seen++;
    checksum += row.id;
  }
  report(`scan ${round}`, seen, Date.now() - t, `checksum ${checksum}`);
}

// 2. Per-column cost: one column vs three, never touching the row.
{
  const t = Date.now();
  let seen = 0;
  for await (const _ of db.query("SELECT id, name, score FROM ap_scan ORDER BY id")) seen++;
  report("3 cols, untouched", seen, Date.now() - t);
}
{
  const t = Date.now();
  let seen = 0;
  for await (const _ of db.query("SELECT id FROM ap_scan ORDER BY id")) seen++;
  report("1 col, untouched", seen, Date.now() - t);
}

// 3. Producer head start: if the producer were the bottleneck, pre-filling the
// channel would make the drain markedly faster. It does not.
for (const wait of [200, 1000]) {
  const it = db.query("SELECT id FROM ap_scan ORDER BY id");
  spin(wait);
  const t = Date.now();
  let seen = 0;
  for await (const _ of it) seen++;
  report(`drain after ${wait}ms head start`, seen, Date.now() - t);
}

// 4. Time to first row vs total, on a result big enough that the server has to
//    put it on the wire in pieces. The producer only sends once a batch fills,
//    so if the server dribbles rows out this is where BATCH_ROWS would show up
//    as added first-row latency. If first ~= total, the server materialised the
//    whole result before sending and batching costs nothing here.
//
//    Note: a `pg_sleep`-paced cursor cannot be used to probe this — PG evaluates
//    the whole plan server-side and buffers it, so first ~= total either way.
{
  const t = Date.now();
  let first = -1;
  let seen = 0;
  for await (const _ of db.query("SELECT id, name, score FROM ap_scan ORDER BY id")) {
    if (first < 0) first = Date.now() - t;
    seen++;
  }
  const total = Date.now() - t;
  const ratio = ((first / total) * 100).toFixed(1);
  console.log(
    `${"first row vs total".padEnd(36)} ` +
      `first=${first}ms total=${total}ms (${ratio}% of total)`,
  );
}

await db.execute("DROP TABLE IF EXISTS ap_scan");
await db.close();
