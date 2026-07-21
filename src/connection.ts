import {
  type CompiledQuery,
  type DatabaseConnection,
  type QueryResult,
  type TransactionSettings,
} from "kysely"
import type { PGlite, Results, Transaction } from "@electric-sql/pglite"
import type { PGliteWorker } from "@electric-sql/pglite/worker"

interface Deferred<T> {
  readonly promise: Promise<T>
  resolve(value: T): void
  reject(reason: unknown): void
}

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

/**
 * A connection onto one PGlite instance.
 *
 * Statements outside a transaction go straight to `client.query`. Statements
 * inside one go to the `Transaction` object PGlite hands out, because PGlite
 * holds its transaction lock only for the duration of the callback it hands
 * that object to. Sending `begin` and `commit` as ordinary statements would
 * take and release that lock once per statement rather than once per
 * transaction, and under `PGliteWorker` — where every tab's statements arrive
 * on the leader's single Postgres session — two tabs' `begin..commit` blocks
 * would then interleave on it: each would read the other's uncommitted rows,
 * every `begin` after the first would do nothing but warn, and the first
 * `commit` would end both.
 *
 * So `beginTransaction` starts that callback and parks it, and
 * `commitTransaction`/`rollbackTransaction` let it return.
 */
export class PGliteConnection implements DatabaseConnection {
  private readonly client: PGlite | PGliteWorker
  /** The open transaction, while there is one. */
  private tx: Transaction | undefined
  /** Ends the parked callback: `true` rolls back, `false` commits. */
  private end: ((rollback: boolean) => void) | undefined
  /** The parked callback itself, settled once `end` has been called. */
  private block: Promise<void> | undefined

  constructor(client: PGlite | PGliteWorker) {
    this.client = client
  }

  async beginTransaction(settings: TransactionSettings): Promise<void> {
    if (this.block !== undefined) {
      throw new Error("A transaction is already open on this connection")
    }
    const opened = deferred<void>()
    const ending = deferred<boolean>()
    const block = this.client
      .transaction(async (tx) => {
        // `set transaction` has to be the first statement of the transaction,
        // and it is: PGlite has just issued `BEGIN` and nothing else can reach
        // this session while the callback runs.
        if (settings.isolationLevel) {
          await tx.exec(
            `set transaction isolation level ${settings.isolationLevel}`,
          )
        }
        this.tx = tx
        opened.resolve()
        if (await ending.promise) {
          await tx.rollback()
        }
      })
      .finally(() => {
        this.tx = undefined
      })
    // A failure before the transaction opens is this call's to report. One
    // after it opened belongs to whoever ends it, and `block` is awaited there.
    block.catch(opened.reject)
    this.block = block
    this.end = ending.resolve
    await opened.promise
  }

  async commitTransaction(): Promise<void> {
    await this.endTransaction(false)
  }

  async rollbackTransaction(): Promise<void> {
    await this.endTransaction(true)
  }

  private async endTransaction(rollback: boolean): Promise<void> {
    const block = this.block
    const end = this.end
    if (block === undefined || end === undefined) {
      throw new Error("No transaction is open on this connection")
    }
    this.block = undefined
    this.end = undefined
    end(rollback)
    await block
  }

  private async run(compiledQuery: CompiledQuery): Promise<Results<unknown>> {
    const params = [...compiledQuery.parameters]
    if (this.tx !== undefined) {
      return await this.tx.query(compiledQuery.sql, params)
    }
    return await this.client.query(compiledQuery.sql, params)
  }

  async executeQuery<O>(compiledQuery: CompiledQuery): Promise<QueryResult<O>> {
    const result = await this.run(compiledQuery)

    if (result.affectedRows) {
      const numAffectedRows = BigInt(result.affectedRows)
      return {
        numAffectedRows,
        rows: result.rows as O[],
      }
    }

    return {
      rows: result.rows as O[],
    }
  }

  async *streamQuery<O>(
    compiledQuery: CompiledQuery,
    chunkSize: number,
  ): AsyncIterableIterator<QueryResult<O>> {
    if (!Number.isInteger(chunkSize) || chunkSize <= 0) {
      throw new Error("chunkSize must be a positive integer")
    }
    const result = await this.run(compiledQuery)
    for (let i = 0; i < result.rows.length; i = i + chunkSize) {
      const chunk = result.rows.slice(i, i + chunkSize)
      yield { rows: chunk as O[] }
    }
  }
}
