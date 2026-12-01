// Concurrent-cursor scenario test for the "postgres" module.
//
// Mirrors aike-sqlite/tests/concurrent_cursors.mjs: N tasks each hold a lazy
// db.query() cursor open at the same time (rendezvous barrier) while concurrent
// writers run more queries on the same pool. sqlite's single-active-cursor slot
// dropped the first cursor when a second query started; postgres uses a pool,
// so every query owns its own connection and cursors must interleave cleanly.
import { Database } from "postgres";

const connStr = "postgres://test:test@192.168.0.5:5432/testing";
const db = new Database(connStr, { maxSize: 32, strict: true });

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

await db.execute("DROP TABLE IF EXISTS ap_conc_sessions");
await db.execute(
  "CREATE TABLE ap_conc_sessions (id text PRIMARY KEY, root_agent text, updated_at bigint)",
);
for (let i = 0; i < 200; i++) {
  await db.execute(
    "INSERT INTO ap_conc_sessions VALUES ($1, $2, $3)",
    "sess-" + i,
    "agent-" + (i % 10),
    i,
  );
}

const N = 8; // concurrent cursor holders
const RENDEZVOUS = 5; // rows read before the barrier
const reached = new Array(N).fill(false);
let barrierResolve;
const barrier = new Promise((r) => { barrierResolve = r; });

// listSessions: SELECT * FROM sessions ORDER BY updated_at DESC
const listTasks = [];
for (let t = 0; t < N; t++) {
  listTasks.push((async () => {
    const rows = [];
    for await (const row of db.query(
      "SELECT id FROM ap_conc_sessions ORDER BY updated_at DESC",
    )) {
      rows.push(String(row.id));
      if (rows.length === RENDEZVOUS && !reached[t]) {
        reached[t] = true;
        if (reached.every(Boolean)) barrierResolve();
        await barrier; // hold the cursor open until every task is here
      }
    }
    return rows;
  })());
}

// Concurrent writers: loadMessages-style reads + upsertSession-style writes.
const writerTasks = [];
for (let w = 0; w < 4; w++) {
  writerTasks.push((async () => {
    const all = [];
    for (let i = 0; i < 10; i++) {
      for await (const r of db.query(
        "SELECT id FROM ap_conc_sessions WHERE updated_at >= 0 ORDER BY id LIMIT 20",
      )) all.push(String(r.id));
      await db.execute(
        "UPDATE ap_conc_sessions SET updated_at = updated_at + 1 WHERE id = $1",
        "sess-" + (i % 200),
      );
      await db.execute(
        "INSERT INTO ap_conc_sessions (id, root_agent, updated_at) VALUES ($1, $2, $3) " +
          "ON CONFLICT (id) DO UPDATE SET updated_at = EXCLUDED.updated_at",
        "tmp-" + w + "-" + i,
        "agent",
        0,
      );
    }
    return all;
  })());
}

const [lists, writerRows] = await Promise.all([
  Promise.all(listTasks),
  Promise.all(writerTasks),
]);

for (const rows of lists) assert(rows.length >= 200, "listSessions cursor truncated");
assert(lists[0][0] === "sess-199", "ORDER BY updated_at DESC puts newest first");
assert(writerRows.length === 4, "all writers completed");

// Transaction cursor must also survive a second query on the same connection.
const tx = await db.begin();
try {
  const outer = [];
  for await (const row of tx.query(
    "SELECT id FROM ap_conc_sessions WHERE updated_at >= 0 ORDER BY id LIMIT 10",
  )) {
    outer.push(String(row.id));
    if (outer.length === 3) {
      const inner = await tx.queryOne(
        "SELECT COUNT(*)::int AS c FROM ap_conc_sessions",
      );
      assert(inner.c >= 200, "tx.queryOne mid-cursor works");
    }
  }
  assert(outer.length === 10, "tx cursor drained fully");
} finally {
  await tx.rollback();
}

if (fail === 0) console.log("ALL PASS (" + pass + " asserts)");
else { console.log(fail + " FAILURES (" + pass + " passed, " + fail + " failed)"); process.exit(1); }
