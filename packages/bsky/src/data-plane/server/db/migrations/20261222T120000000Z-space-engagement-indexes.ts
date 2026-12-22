import type { Kysely } from 'kysely'

const TABLES = ['space_like', 'space_repost'] as const

export async function up(db: Kysely<unknown>): Promise<void> {
  for (const table of TABLES) {
    // One person's like or repost of one subject counts once, as in the public tables.
    await db.schema.dropIndex(`${table}_subject_creator_idx`).execute()
    await db.schema
      .createIndex(`${table}_unique_subject`)
      .unique()
      .on(table)
      .columns(['subject', 'creator'])
      .execute()
    // Lets a feed read a space's likes and reposts newest first without sorting them.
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
    await db.schema.dropIndex(`${table}_unique_subject`).execute()
    await db.schema
      .createIndex(`${table}_subject_creator_idx`)
      .on(table)
      .columns(['subject', 'creator'])
      .execute()
  }
}
