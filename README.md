# aike-postgres

PostgreSQL access for JS/TS scripts on the [aike](https://github.com/nupha/aike) runtime, exposed as a zapi native extension. Built on `deadpool-postgres` + `tokio-postgres`: a real connection pool driven by a shared async runtime, with no per-connection thread.

See [types/postgres.d.ts](types/postgres.d.ts) for the module's type declearation.

## Two execution modes

Every statement method comes in two flavors — pick one mode, then use the same three methods:

|                                 | Autocommit ( `db = Database`)                                                                   | Transaction (`tx = await db.begin()`)                            |
| ------------------------------- | ----------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| Statement methods               | `db.execute` / `db.query` / `db.queryOne`                                                       | `tx.execute` / `tx.query` / `tx.queryOne`                        |
| Transaction scope               | one call = one statement = one implicit transaction (commits on success, rolls back on failure) | one `BEGIN` … `commit()` / `rollback()` covering every statement |
| Connection                      | any free pooled connection, per call                                                            | one dedicated connection for the transaction's whole life        |
| Sees its own uncommitted writes | no                                                                                              | yes                                                              |
| Atomicity across calls          | none — two calls are two transactions                                                           | all statements commit or roll back together                      |

Autocommit is the default: the module never sends `BEGIN` outside `db.begin()`, so each bare statement runs in PostgreSQL's implicit transaction at the server's default isolation (usually `READ COMMITTED`). Multi-statement strings (`"...; ..."`) are rejected — atomicity across statements requires a transaction.

## Quick start

```ts
import { Database } from "postgres";

// connecting database
const db = new Database("postgres://user:pass@localhost:5432/mydb", {
  maxSize: 4,
});

//
// Auto commit: each call is one statement, committed on its own.
//
await db.execute("INSERT INTO users (name, age) VALUES ($1, $2)", "alice", 30);
const row = await db.queryOne("SELECT name, age FROM users WHERE id = $1", 1);
console.log(row.name, row.age);

//
// Transaction: several statements as one unit — all or nothing.
//
const tx = await db.begin();
try {
  await tx.execute("INSERT INTO users (name) VALUES ($1)", "bob");
  await tx.execute("INSERT INTO audit (msg) VALUES ($1)", "added bob");

  // tx.query streams inside the transaction — it sees the uncommitted inserts above.
  for await (const r of tx.query("SELECT id, name FROM users ORDER BY id")) {
    console.log(r.id, r.name);
  }
  await tx.commit();
} catch (e) {
  await tx.rollback();
  throw e;
}

await db.close();
```

## Connecting

`new Database(connStr, options?)` creates the connection pool shared by both modes:

```ts
import { Database } from "postgres";

// One pool serves both modes; size it for your concurrent traffic.
const db = new Database("postgres://user:pass@localhost:5432/mydb", {
  maxSize: 4,
  safeIntegers: false,
  strict: true,
});

// ...use it...

await db.close(); // closes the pool
```

| Option         | Meaning                                                                                    |
| -------------- | ------------------------------------------------------------------------------------------ |
| `maxSize`      | Maximum pooled connections (if unset: 2 × the machine's CPU core count).                   |
| `safeIntegers` | Return `bigint` for `int8` instead of `number`.                                            |
| `strict`       | Report binding-count mismatches as `RangeError` naming both counts (default: `TypeError`). |

## Auto commit

### `Database.execute(sql, ...bindings)` → `Promise<{ changes }>`

Runs one statement and resolves with `{ changes }`: **the number of rows the server reported as affected** — a matched `INSERT`/`UPDATE`/`DELETE` returns its row count, a statement that matched nothing or DDL returns `0`.

```ts
const r = await db.execute(
  "INSERT INTO users (name, age) VALUES ($1, $2)",
  "alice",
  30,
);
console.log(r.changes); // 1

const u = await db.execute("UPDATE users SET age = 31 WHERE name = 'nobody'");
console.log(u.changes); // 0 — nothing matched
```

Each call is exactly one statement in its own implicit transaction: a later failing call never undoes an earlier call's writes. To make several statements atomic, use [transactions](#part-2-transactions).

### `Database.query(sql, ...bindings)` → `AsyncIterableIterator<row>`

Streams rows lazily — iterate with `for await`. Each row is a plain object keyed by column name.

```ts
for await (const row of db.query("SELECT id, name FROM users ORDER BY id")) {
  console.log(row.id, row.name);
  if (row.id > 100) break; // early break is safe: the connection returns to the pool
}
```

An open cursor holds one pooled connection until it ends (normally or via `break`). Any number of cursors can be open at once — they interleave freely, bounded only by `maxSize`.

### `Database.queryOne(sql, ...bindings)` → `Promise<row | null>`

First row as an object, or `null` when the result is empty.

```ts
const u = await db.queryOne("SELECT * FROM users WHERE name = $1", "alice");
if (u === null) console.log("no such user");
```

## Transactions

### Starting and ending a transaction

- **Start**: `await Database.begin()` checks out a dedicated pooled connection, issues `BEGIN`, and resolves with a `Transaction`.
- **End**: `Transaction.commit()` or `Transaction.rollback()`. Both **return the connection to the pool**; any later call on that transaction throws `"transaction is already closed"`.

```ts
const tx = await db.begin();
try {
  await tx.execute("INSERT INTO users (name) VALUES ($1)", "bob");
  await tx.execute("INSERT INTO audit (msg) VALUES ($1)", "added bob");
  await tx.commit();
} catch (e) {
  await tx.rollback();
  throw e;
}
```

### `Transaction.execute` / `Transaction.query` / `Transaction.queryOne`

- `Transaction.execute(sql, ...bindings)` → `Promise<{ changes }>` — same as `Database.execute`
- `Transaction.query(sql, ...bindings)` → `AsyncIterableIterator<row>` — same as `Database.query`
- `Transaction.queryOne(sql, ...bindings)` → `Promise<row | null>` — same as `Database.queryOne`

They run on the transaction's connection, so they **see the transaction's own uncommitted writes**, while `Database.*` calls on other connections see only committed data:

```ts
const tx = await db.begin(); // start transaction

await tx.execute("INSERT INTO audit (msg) VALUES ('uncommitted')");

// same trans: c includes the uncommitted row
await tx.queryOne("SELECT count(*)::int AS c FROM audit");
for await (const row of tx.query("SELECT msg FROM audit")) {
  console.log(row.msg);
}

// the isolated autocommit trans: c does not
await db.queryOne("SELECT count(*)::int AS c FROM audit");

await tx.commit(); // end transaction
```

Statements inside one transaction run in the order you call them, and each one finishes before the next starts. You still have to `await` a statement before relying on its result — an un-awaited `tx.execute()` is not a barrier — but you never have to worry about two calls to the same transaction overtaking each other, even under concurrency.

### `Transaction.savepoint()` — partial rollback

`await Transaction.savepoint()` resolves with a `Savepoint` with two methods: `Savepoint.rollback()` undoes everything since the savepoint; `Savepoint.release()` keeps the work and just drops the savepoint.

```ts
const tx = await db.begin();
await tx.execute("INSERT INTO audit (msg) VALUES ('kept')");
const sp = await tx.savepoint();
await tx.execute("INSERT INTO audit (msg) VALUES ('discarded')");
await sp.rollback(); // undo everything since the savepoint
await tx.commit(); // 'kept' persists, 'discarded' never happened
```

### Multiple transactions: parallel, not queued

Each `await db.begin()` checks out a pooled connection of its own — the module keeps no global transaction gate — so concurrent transactions run **in parallel**, and a second transaction's statements do **not** wait for the first one to commit. Only an exhausted pool makes a `begin()` wait for a slot, and that wait is asynchronous.

- `tx1.execute("SELECT pg_sleep(1.5)")` running concurrently with `tx2.execute(...)`: tx2 finished in ~14 ms while tx1 was still sleeping (verified against a live server).
- Outcomes are independent: one transaction can commit while another stays open, and the other can still roll back.
- A transaction never sees another's uncommitted rows (default `READ COMMITTED`).

Waiting happens only **inside PostgreSQL**, on row locks: if tx1 holds an uncommitted insert of a primary key and tx2 inserts the same key, tx2's statement blocks server-side until tx1 commits or rolls back — other statements of both transactions are unaffected. Opposite lock orders deadlock, and PostgreSQL resolves it by aborting one side with SQLSTATE `40P01` (surfaced as an error on that transaction's statement).

Pool sizing is the real limit: each open transaction holds one connection until it ends, and `maxSize` caps the total. When transactions occupy the pool, other statements wait for a free connection — and `db.begin()` waits **asynchronously**, so the JS event loop keeps running and the wait ends as soon as a transaction commits or rolls back — so provision at least as many slots as you keep concurrent transactions.

## Type mapping (both modes)

Bindings accept plain JS values; rows come back as:

| PostgreSQL                            | JS                                                   |
| ------------------------------------- | ---------------------------------------------------- |
| `boolean`                             | `boolean`                                            |
| `int2` / `int4` / `float4` / `float8` | `number`                                             |
| `int8`                                | `number` (`bigint` with `safeIntegers`)              |
| `numeric`                             | exact decimal `string` (no float rounding)           |
| `text` / `varchar` / `uuid`           | `string`                                             |
| `date` / `time` / `timestamp(tz)`     | ISO-ish `string`                                     |
| `bytea`                               | `Uint8Array`                                         |
| `json` / `jsonb`                      | parsed object                                        |
| arrays (`int[]`, `text[]`, …)         | `Array`                                              |
| `vector` (pgvector)                   | `Float32Array`                                       |
| `halfvec`                             | `Float16Array` or `number[]`                         |
| `sparsevec`                           | `{ dim, indices: Int32Array, values: Float32Array }` |
| `bit`                                 | `Uint8Array`                                         |

`NULL` round-trips as `null`. Date/time/uuid columns can also be bound from plain strings.

## pgvector

Optional — everything below works when the server has [pgvector](https://github.com/pgvector/pgvector) installed:

```ts
await db.execute("CREATE TABLE docs (id serial PRIMARY KEY, e vector(3))");
await db.execute(
  "INSERT INTO docs (e) VALUES ($1)",
  new Float32Array([1, 2, 3]),
);

const hit = await db.queryOne(
  "SELECT id FROM docs ORDER BY e <-> $1 LIMIT 1",
  new Float32Array([1, 2, 3]),
);
```

## Errors

Server errors are re-thrown with the SQLSTATE in the message:

- SQLSTATE class `22xxx` (data exception) or `23xxx` (integrity constraint) → `RangeError`
- everything else (including `40P01` deadlocks and `42601` syntax) → `TypeError`

Binding-count mismatches are always checked; `strict: true` selects `RangeError` with both counts named.

## License

Apache-2.0
