import { type Kysely, sql } from 'kysely'

// Labels projected from space `com.atproto.label.record`s live apart from the
// public `label` table so no public label reader can ever return one.
export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
    create table if not exists space_label (
      record_uri varchar primary key,
      space_uri varchar not null,
      src varchar not null,
      uri varchar not null,
      cid varchar not null,
      val varchar not null,
      cts varchar not null,
      exp varchar
    )
  `.execute(db)
  await sql`
    create index if not exists space_label_uri_idx on space_label (uri)
  `.execute(db)
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await sql`drop table if exists space_label`.execute(db)
}
