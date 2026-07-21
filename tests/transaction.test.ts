import test from "ava"
import { Kysely, sql } from "kysely"
import { PGliteDialect } from "../src"
import { PGlite } from "@electric-sql/pglite"

interface Schema {
  counter: { id: number; value: number }
}

const kyselyOver = (pglite: PGlite) =>
  new Kysely<Schema>({ dialect: new PGliteDialect(pglite) })

// PGlite has one connection, so every client sharing an instance shares one
// Postgres session. `begin` and `commit` sent as ordinary statements do not
// keep two clients' blocks apart on it: the second `begin` warns and does
// nothing, both read the same row, and one update is lost. A transaction has to
// be the PGlite transaction, whose lock is held for the whole block.
test.serial(
  "transactions are serial across clients sharing an instance",
  async (t) => {
    const pglite = new PGlite()
    const one = kyselyOver(pglite)
    const two = kyselyOver(pglite)

    await sql`CREATE TABLE counter (id INT PRIMARY KEY, value INT)`.execute(one)
    await one.insertInto("counter").values({ id: 1, value: 0 }).execute()

    const increment = (db: Kysely<Schema>) =>
      db.transaction().execute(async (trx) => {
        const row = await trx
          .selectFrom("counter")
          .select("value")
          .where("id", "=", 1)
          .executeTakeFirstOrThrow()
        await trx
          .updateTable("counter")
          .set({ value: row.value + 1 })
          .where("id", "=", 1)
          .execute()
      })

    await Promise.all([increment(one), increment(two)])

    const row = await one
      .selectFrom("counter")
      .select("value")
      .where("id", "=", 1)
      .executeTakeFirstOrThrow()
    t.deepEqual(row.value, 2)

    await one.destroy()
  },
)

test.serial(
  "a rolled back transaction leaves earlier statements alone",
  async (t) => {
    const db = kyselyOver(new PGlite())

    await sql`CREATE TABLE counter (id INT PRIMARY KEY, value INT)`.execute(db)
    await db.insertInto("counter").values({ id: 1, value: 7 }).execute()

    await t.throwsAsync(
      db.transaction().execute(async (trx) => {
        await trx
          .updateTable("counter")
          .set({ value: 8 })
          .where("id", "=", 1)
          .execute()
        throw new Error("give up")
      }),
      { message: "give up" },
    )

    const row = await db
      .selectFrom("counter")
      .select("value")
      .where("id", "=", 1)
      .executeTakeFirstOrThrow()
    t.deepEqual(row.value, 7)

    // The connection is usable again once the rollback has been taken.
    await db
      .updateTable("counter")
      .set({ value: 9 })
      .where("id", "=", 1)
      .execute()
    const after = await db
      .selectFrom("counter")
      .select("value")
      .where("id", "=", 1)
      .executeTakeFirstOrThrow()
    t.deepEqual(after.value, 9)

    await db.destroy()
  },
)
