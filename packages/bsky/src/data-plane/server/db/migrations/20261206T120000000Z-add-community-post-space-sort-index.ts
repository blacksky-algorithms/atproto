import { type Kysely, sql } from 'kysely'

export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
    create index if not exists community_post_space_sort_idx
    on community_post (space_uri, "sortAt" desc)
  `.execute(db)
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await sql`drop index if exists community_post_space_sort_idx`.execute(db)
}
