/**
 * Server-side errors are reported as a `RangeError` when their SQLSTATE is a
 * data-exception (`22xxx`) or integrity-constraint (`23xxx`) class, and as a
 * `TypeError` otherwise. The message always carries the SQLSTATE.
 */
declare module "postgres" {
  export interface DatabaseOptions {
    /** Maximum number of pooled connections (defaults to the deadpool default). */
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

  export interface Changes {
    /** Number of rows affected by the statement. */
    changes: number;
  }

  export class Database {
    constructor(connStr: string, options?: DatabaseOptions);

    execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
    query<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): AsyncIterableIterator<Row>;
    queryOne<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): Promise<Row | null>;

    begin(): Transaction;

    close(): void;
  }

  export class Transaction {
    execute(sql: string, ...bindings: unknown[]): Promise<Changes>;
    query<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): AsyncIterableIterator<Row>;
    queryOne<Row = Record<string, unknown>>(
      sql: string,
      ...bindings: unknown[]
    ): Promise<Row | null>;

    savepoint(): Savepoint;

    commit(): Promise<void>;
    rollback(): Promise<void>;
  }

  export class Savepoint {
    rollback(): Promise<void>;
    release(): Promise<void>;
  }
}
