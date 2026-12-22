import type { Kysely } from 'kysely'

const TABLES = ['space_like', 'space_repost'] as const

// Lets a feed read a space's likes and reposts newest first without sorting them.
export async function up(db: Kysely<unknown>): Promise<void> {
  for (const table of TABLES) {
    await db.schema.dropIndex(`${table}_space_idx`).execute()
    await db.schema
      .createIndex(`${table}_space_sort_at_idx`)
      .on(table)
      .columns(['spaceUri', 'sortAt', 'uri'])
      .execute()
  }
}

export async function down(db: Kysely<unknown>): Promise<void> {
  for (const table of TABLES) {
    await db.schema.dropIndex(`${table}_space_sort_at_idx`).execute()
    await db.schema
      .createIndex(`${table}_space_idx`)
      .on(table)
      .column('spaceUri')
      .execute()
  }
}
