/**
 * Server-side errors are reported as a `RangeError` when their SQLSTATE is a
 * data-exception (`22xxx`) or integrity-constraint (`23xxx`) class, and as a
 * `TypeError` otherwise. The message always carries the SQLSTATE.
 */
declare module "postgres" {
  export interface DatabaseOptions {
    /**
     * Maximum number of pooled connections.
     * If unset, defaults to 2 × the machine's CPU core count.
     */
    maxSize?: number;
    /** Return 64-bit integers as bigint instead of number. */
    safeIntegers?: boolean;
    /**
     * Enforce an exact match between bindings and the statement's parameters.
     *
     * The count is always checked — the server would reject a mismatch anyway.
     * This flag only selects how a mismatch is reported: with `true` it is a
     * `RangeError` naming both counts, otherwise a `TypeError` carrying the
     * same text. Applies to `Transaction` and `Savepoint` statements too.
     */
    strict?: boolean;
  }

  export interface ExecResult {
    /** Number of rows affected by the statement. */
    changes: number;
  }

  export class Database {
    constructor(connStr: string, options?: DatabaseOptions);

    /**
     * Run a statement in autocommit mode: the call is its own single-statement
     * transaction — committed on success, rolled back on failure. Separate
     * calls are separate transactions.
     *
     * @param sql Statement text with positional parameters ($1, $2, …).
     * @param bindings Values bound to $1, $2, … in order; must match the
     *                 statement's parameter count.
     * Resolves with `{ changes }`: rows affected (`0` for DDL or no match).
     */
    execute(sql: string, ...bindings: unknown[]): Promise<ExecResult>;

    /**
     * Run a query in autocommit mode (its own single-statement transaction)
     * and stream its rows lazily with `for await`.
     *
     * @param sql Statement text with positional parameters ($1, $2, …).
     * @param bindings Values bound to $1, $2, … in order.
     * Yields one plain object per row, keyed by column name. An open cursor
     * holds one pooled connection; early `break` is safe.
     */
    query<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): AsyncIterableIterator<Row>;

    /**
     * Run a query in autocommit mode (its own single-statement transaction)
     * and return its first row.
     *
     * @param sql Statement text with positional parameters ($1, $2, …).
     * @param bindings Values bound to $1, $2, … in order.
     * Resolves with the first row as an object, or `null` when empty.
     */
    queryOne<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): Promise<Row | null>;

    /**
     * Start a transaction: checks out a dedicated pooled connection and
     * issues `BEGIN`.
     *
     * Resolves asynchronously, so waiting for a free connection never blocks
     * the JS event loop: with a busy pool the promise settles when a
     * connection is released, and other code keeps running in the meantime.
     */
    begin(): Promise<Transaction>;

    close(): void;
  }

  export class Transaction {
    /** Created by `Database.begin()`; the constructor always throws. */
    private constructor();

    /**
     * Like `Database.execute`, but runs inside the transaction: it is
     * committed or rolled back together with it, and it sees the
     * transaction's own uncommitted writes.
     */
    execute(sql: string, ...bindings: unknown[]): Promise<ExecResult>;

    /**
     * Like `Database.query`, but runs inside the transaction (sees its
     * uncommitted writes); statements in one transaction are serialized.
     */
    query<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): AsyncIterableIterator<Row>;

    /**
     * Like `Database.queryOne`, but runs inside the transaction (sees its
     * uncommitted writes).
     */
    queryOne<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): Promise<Row | null>;

    /**
     * Create a savepoint inside this transaction.
     *
     * Resolves asynchronously: if a statement of this transaction is still in
     * flight, the call waits for it without blocking the JS event loop.
     */
    savepoint(): Promise<Savepoint>;

    /** End the transaction and return the connection to the pool. */
    commit(): Promise<void>;
    /** Discard the transaction and return the connection to the pool. */
    rollback(): Promise<void>;
  }

  export class Savepoint {
    /** Created by `Transaction.savepoint()`; the constructor always throws. */
    private constructor();

    /** Undo everything executed since this savepoint. */
    rollback(): Promise<void>;
    /** Keep the work since this savepoint and drop the savepoint. */
    release(): Promise<void>;
  }
}
