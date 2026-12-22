import { type Kysely, sql } from 'kysely'

const TABLES = ['space_like', 'space_repost'] as const

export async function up(db: Kysely<unknown>): Promise<void> {
  for (const table of TABLES) {
    // One person's like or repost of one subject counts once, as in the public tables.
    // Of duplicates, the record with the smallest URI stays, the one the indexer stores.
    await sql`
      delete from ${sql.table(table)} as extra
      using ${sql.table(table)} as kept
      where extra.subject = kept.subject
        and extra.creator = kept.creator
        and extra.uri collate "C" > kept.uri collate "C"
    `.execute(db)
    await db.schema.dropIndex(`${table}_subject_creator_idx`).execute()
    await db.schema
      .createIndex(`${table}_unique_subject`)
      .unique()
      .on(table)
      .columns(['subject', 'creator'])
      .execute()
    // Lets a page of who liked or reposted a post stop at its limit.
    await db.schema
      .createIndex(`${table}_subject_sort_at_idx`)
      .on(table)
      .columns(['subject', 'sortAt', 'uri'])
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
    await db.schema.dropIndex(`${table}_subject_sort_at_idx`).execute()
    await db.schema.dropIndex(`${table}_unique_subject`).execute()
    await db.schema
      .createIndex(`${table}_subject_creator_idx`)
      .on(table)
      .columns(['subject', 'creator'])
      .execute()
  }
}
