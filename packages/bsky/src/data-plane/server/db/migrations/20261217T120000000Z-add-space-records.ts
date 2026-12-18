import { type Kysely, sql } from 'kysely'

// Private records never share a table with public ones, so that no query over
// public data can return one.
export async function up(db: Kysely<unknown>): Promise<void> {
  await db.schema
    .createTable('space_record')
    .addColumn('uri', 'varchar', (col) => col.primaryKey())
    .addColumn('cid', 'varchar', (col) => col.notNull())
    .addColumn('spaceUri', 'varchar', (col) => col.notNull())
    .addColumn('did', 'varchar', (col) => col.notNull())
    .addColumn('collection', 'varchar', (col) => col.notNull())
    .addColumn('rkey', 'varchar', (col) => col.notNull())
    .addColumn('rev', 'varchar', (col) => col.notNull())
    .addColumn('json', 'text', (col) => col.notNull())
    .addColumn('source', 'varchar', (col) => col.notNull())
    .addColumn('indexedAt', 'varchar', (col) => col.notNull())
    .execute()
  await db.schema
    .createIndex('space_record_space_did_idx')
    .on('space_record')
    .columns(['spaceUri', 'did', 'collection', 'rkey'])
    .execute()
  await db.schema
    .createIndex('space_record_did_idx')
    .on('space_record')
    .column('did')
    .execute()
  await db.schema
    .createIndex('space_record_source_idx')
    .on('space_record')
    .column('source')
    .execute()

  await db.schema
    .createTable('space_post')
    .addColumn('uri', 'varchar', (col) => col.primaryKey())
    .addColumn('cid', 'varchar', (col) => col.notNull())
    .addColumn('spaceUri', 'varchar', (col) => col.notNull())
    .addColumn('creator', 'varchar', (col) => col.notNull())
    .addColumn('replyRoot', 'varchar')
    .addColumn('replyRootCid', 'varchar')
    .addColumn('replyParent', 'varchar')
    .addColumn('replyParentCid', 'varchar')
    .addColumn('quoteUri', 'varchar')
    .addColumn('quoteCid', 'varchar')
    .addColumn('invalidReplyRoot', 'boolean')
    .addColumn('violatesThreadGate', 'boolean')
    .addColumn('violatesEmbeddingRules', 'boolean')
    .addColumn('hasThreadGate', 'boolean')
    .addColumn('hasPostGate', 'boolean')
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .addColumn('indexedAt', 'varchar', (col) => col.notNull())
    .addColumn('sortAt', 'varchar', (col) =>
      col
        .generatedAlwaysAs(sql`least("createdAt", "indexedAt")`)
        .stored()
        .notNull(),
    )
    .execute()
  await db.schema
    .createIndex('space_post_space_sort_at_idx')
    .on('space_post')
    .columns(['spaceUri', 'sortAt', 'uri'])
    .execute()
  await db.schema
    .createIndex('space_post_creator_sort_at_idx')
    .on('space_post')
    .columns(['creator', 'sortAt', 'uri'])
    .execute()
  await db.schema
    .createIndex('space_post_reply_root_idx')
    .on('space_post')
    .column('replyRoot')
    .where(sql.ref('replyRoot'), 'is not', null)
    .execute()
  await db.schema
    .createIndex('space_post_reply_parent_idx')
    .on('space_post')
    .column('replyParent')
    .where(sql.ref('replyParent'), 'is not', null)
    .execute()
  await db.schema
    .createIndex('space_post_quote_uri_idx')
    .on('space_post')
    .columns(['quoteUri', 'sortAt'])
    .where(sql.ref('quoteUri'), 'is not', null)
    .execute()

  for (const table of ['space_like', 'space_repost'] as const) {
    await db.schema
      .createTable(table)
      .addColumn('uri', 'varchar', (col) => col.primaryKey())
      .addColumn('cid', 'varchar', (col) => col.notNull())
      .addColumn('spaceUri', 'varchar', (col) => col.notNull())
      .addColumn('creator', 'varchar', (col) => col.notNull())
      .addColumn('subject', 'varchar', (col) => col.notNull())
      .addColumn('subjectCid', 'varchar', (col) => col.notNull())
      .addColumn('createdAt', 'varchar', (col) => col.notNull())
      .addColumn('indexedAt', 'varchar', (col) => col.notNull())
      .addColumn('sortAt', 'varchar', (col) =>
        col
          .generatedAlwaysAs(sql`least("createdAt", "indexedAt")`)
          .stored()
          .notNull(),
      )
      .execute()
    await db.schema
      .createIndex(`${table}_subject_creator_idx`)
      .on(table)
      .columns(['subject', 'creator'])
      .execute()
    await db.schema
      .createIndex(`${table}_creator_sort_at_idx`)
      .on(table)
      .columns(['creator', 'sortAt'])
      .execute()
    await db.schema
      .createIndex(`${table}_space_sort_at_idx`)
      .on(table)
      .columns(['spaceUri', 'sortAt', 'uri'])
      .execute()
  }

  await db.schema
    .createTable('space_label')
    .addColumn('uri', 'varchar', (col) => col.primaryKey())
    .addColumn('spaceUri', 'varchar', (col) => col.notNull())
    .addColumn('src', 'varchar', (col) => col.notNull())
    .addColumn('subject', 'varchar', (col) => col.notNull())
    .addColumn('subjectCid', 'varchar')
    .addColumn('val', 'varchar', (col) => col.notNull())
    .addColumn('cts', 'varchar', (col) => col.notNull())
    .addColumn('exp', 'varchar')
    .addColumn('indexedAt', 'varchar', (col) => col.notNull())
    .execute()
  await db.schema
    .createIndex('space_label_subject_idx')
    .on('space_label')
    .column('subject')
    .execute()
  await db.schema
    .createIndex('space_label_space_idx')
    .on('space_label')
    .column('spaceUri')
    .execute()

  await db.schema
    .createTable('space_takedown')
    .addColumn('uri', 'varchar', (col) => col.primaryKey())
    .addColumn('takedownRef', 'varchar', (col) => col.notNull())
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .execute()

  await db.schema
    .createTable('audience_space')
    .addColumn('uri', 'varchar', (col) => col.primaryKey())
    .addColumn('did', 'varchar', (col) => col.notNull())
    .addColumn('audience', 'varchar', (col) => col.notNull())
    .addColumn('managingApp', 'varchar', (col) => col.notNull())
    .addColumn('active', 'boolean', (col) => col.notNull().defaultTo(true))
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .addColumn('updatedAt', 'varchar', (col) => col.notNull())
    .execute()
  await db.schema
    .createIndex('audience_space_did_audience_active_idx')
    .unique()
    .on('audience_space')
    .columns(['did', 'audience'])
    .where(sql.ref('active'), 'is', true)
    .execute()

  await db.schema
    .createTable('audience_writer')
    .addColumn('spaceUri', 'varchar', (col) => col.notNull())
    .addColumn('did', 'varchar', (col) => col.notNull())
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .addPrimaryKeyConstraint('audience_writer_pkey', ['spaceUri', 'did'])
    .execute()
  await db.schema
    .createIndex('audience_writer_did_idx')
    .on('audience_writer')
    .column('did')
    .execute()

  await db.schema
    .createTable('audience_app_request')
    .addColumn('spaceUri', 'varchar', (col) => col.notNull())
    .addColumn('clientId', 'varchar', (col) => col.notNull())
    .addColumn('allowed', 'boolean', (col) => col.notNull())
    .addColumn('firstAskedAt', 'varchar', (col) => col.notNull())
    .addColumn('lastAskedAt', 'varchar', (col) => col.notNull())
    .addPrimaryKeyConstraint('audience_app_request_pkey', [
      'spaceUri',
      'clientId',
    ])
    .execute()

  await db.schema
    .createTable('detached_quote')
    .addColumn('postUri', 'varchar', (col) => col.primaryKey())
    .addColumn('quoteUri', 'varchar', (col) => col.notNull())
    .addColumn('did', 'varchar', (col) => col.notNull())
    .addColumn('createdAt', 'varchar', (col) => col.notNull())
    .execute()
  await db.schema
    .createIndex('detached_quote_did_idx')
    .on('detached_quote')
    .column('did')
    .execute()
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await db.schema.dropTable('detached_quote').execute()
  await db.schema.dropTable('audience_app_request').execute()
  await db.schema.dropTable('audience_writer').execute()
  await db.schema.dropTable('audience_space').execute()
  await db.schema.dropTable('space_takedown').execute()
  await db.schema.dropTable('space_label').execute()
  await db.schema.dropTable('space_repost').execute()
  await db.schema.dropTable('space_like').execute()
  await db.schema.dropTable('space_post').execute()
  await db.schema.dropTable('space_record').execute()
}
