import type { ServiceImpl } from '@connectrpc/connect'
import { AtUri, SPACE_URI_PREFIX } from '@atproto/syntax'
import type { Service } from '../../../proto/bsky_connect.js'
import type { Database } from '../db/index.js'

// Takedown state for like/follow/repost/block lives on the typed tables
// (their record rows are being dropped); everything else stays on record.
const takedownTableForUri = (uri: string) => {
  switch (new AtUri(uri).collection) {
    case 'app.bsky.feed.like':
      return 'like' as const
    case 'app.bsky.feed.repost':
      return 'repost' as const
    case 'app.bsky.graph.follow':
      return 'follow' as const
    case 'app.bsky.graph.block':
      return 'actor_block' as const
    default:
      return 'record' as const
  }
}

export default (db: Database): Partial<ServiceImpl<typeof Service>> => ({
  async getTagsForSubjects() {
    // @NOTE The local dataplane does not ingest moderation tags.
    return { tags: [] }
  },

  async getActorTakedown(req) {
    const { did } = req
    const res = await db.db
      .selectFrom('actor')
      .where('did', '=', did)
      .select('takedownRef')
      .executeTakeFirst()
    return {
      takenDown: !!res?.takedownRef,
      takedownRef: res?.takedownRef || undefined,
    }
  },

  async getBlobTakedown(req) {
    const { did, cid } = req
    const res = await db.db
      .selectFrom('blob_takedown')
      .where('did', '=', did)
      .where('cid', '=', cid)
      .select('takedownRef')
      .executeTakeFirst()
    return {
      takenDown: !!res,
      takedownRef: res?.takedownRef || undefined,
    }
  },

  async getRecordTakedown(req) {
    const { recordUri } = req
    if (recordUri.startsWith(SPACE_URI_PREFIX)) {
      const [refused, held] = await Promise.all([
        db.db
          .selectFrom('space_takedown')
          .where('uri', '=', recordUri)
          .select('takedownRef')
          .executeTakeFirst(),
        db.db
          .selectFrom('space_record')
          .where('uri', '=', recordUri)
          .select('cid')
          .executeTakeFirst(),
      ])
      return {
        takenDown: !!refused,
        takedownRef: refused?.takedownRef,
        cid: held?.cid,
      }
    }
    const res = await db.db
      .selectFrom(takedownTableForUri(recordUri))
      .where('uri', '=', recordUri)
      .select('takedownRef')
      .executeTakeFirst()
    return {
      takenDown: !!res?.takedownRef,
      takedownRef: res?.takedownRef || undefined,
    }
  },

  async takedownActor(req) {
    const { did, ref } = req
    await db.db
      .updateTable('actor')
      .set({ takedownRef: ref || 'TAKEDOWN' })
      .where('did', '=', did)
      .execute()
  },

  async takedownBlob(req) {
    const { did, cid, ref } = req
    await db.db
      .insertInto('blob_takedown')
      .values({
        did,
        cid,
        takedownRef: ref || 'TAKEDOWN',
      })
      .execute()
  },

  async takedownRecord(req) {
    const { recordUri, ref } = req
    // A space, or a record in one, is refused here whether or not it has
    // arrived, and stays so until this is lifted.
    if (recordUri.startsWith(SPACE_URI_PREFIX)) {
      const takedownRef = ref || 'TAKEDOWN'
      await db.db
        .insertInto('space_takedown')
        .values({
          uri: recordUri,
          takedownRef,
          createdAt: (req.seen?.toDate() ?? new Date()).toISOString(),
        })
        .onConflict((oc) => oc.column('uri').doUpdateSet({ takedownRef }))
        .execute()
      return
    }
    await db.db
      .updateTable(takedownTableForUri(recordUri))
      .set({ takedownRef: ref || 'TAKEDOWN' })
      .where('uri', '=', recordUri)
      .execute()
  },

  async untakedownActor(req) {
    const { did } = req
    await db.db
      .updateTable('actor')
      .set({ takedownRef: null })
      .where('did', '=', did)
      .execute()
  },

  async untakedownBlob(req) {
    const { did, cid } = req
    await db.db
      .deleteFrom('blob_takedown')
      .where('did', '=', did)
      .where('cid', '=', cid)
      .executeTakeFirst()
  },

  async untakedownRecord(req) {
    const { recordUri } = req
    if (recordUri.startsWith(SPACE_URI_PREFIX)) {
      await db.db
        .deleteFrom('space_takedown')
        .where('uri', '=', recordUri)
        .execute()
      return
    }
    await db.db
      .updateTable(takedownTableForUri(recordUri))
      .set({ takedownRef: null })
      .where('uri', '=', recordUri)
      .execute()
  },
})
