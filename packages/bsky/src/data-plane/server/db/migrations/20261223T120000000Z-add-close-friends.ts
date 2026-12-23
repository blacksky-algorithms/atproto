import type { Kysely } from 'kysely'

export async function up(db: Kysely<unknown>): Promise<void> {
  await db.schema
    .createTable('space_close_friend')
    .addColumn('uri', 'varchar', (col) => col.primaryKey())
    .addColumn('spaceUri', 'varchar', (col) => col.notNull())
    .addColumn('creator', 'varchar', (col) => col.notNull())
    .addColumn('subjectDid', 'varchar', (col) => col.notNull())
    .addColumn('followUri', 'varchar', (col) => col.notNull())
    .addColumn('followedByUri', 'varchar', (col) => col.notNull())
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .addColumn('indexedAt', 'varchar', (col) => col.notNull())
    .execute()
  await db.schema
    .createIndex('space_close_friend_creator_subject_idx')
    .on('space_close_friend')
    .columns(['creator', 'subjectDid'])
    .execute()

  await db.schema
    .createTable('audience_left')
    .addColumn('ownerDid', 'varchar', (col) => col.notNull())
    .addColumn('did', 'varchar', (col) => col.notNull())
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .addPrimaryKeyConstraint('audience_left_pkey', ['ownerDid', 'did'])
    .execute()
  await db.schema
    .createIndex('audience_left_did_idx')
    .on('audience_left')
    .columns(['did', 'createdAt'])
    .execute()
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await db.schema.dropTable('audience_left').execute()
  await db.schema.dropTable('space_close_friend').execute()
}
