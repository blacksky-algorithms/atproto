import type { Kysely } from 'kysely'
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { TestNetwork } from '@atproto/dev-env'
import { up as rewriteAlphaSpaceUrisToBeta } from '../../src/data-plane/server/db/migrations/20261215T120000000Z-rewrite-alpha-space-uris-to-beta.js'
import type { Database } from '../../src/index.js'

const AUTHORITY = 'did:plc:tenant111111111111111111'
const ALICE = 'did:plc:alice1111111111111111111'
const BOB = 'did:plc:bob111111111111111111111'
const ALPHA_SPACE = `at://${AUTHORITY}/space/community.blacksky.feed/private`
const BETA_SPACE = `at:space/${AUTHORITY}/community.blacksky.feed/private`
const OTHER_BETA_SPACE = `at:space/${AUTHORITY}/community.blacksky.feed/other`

const alphaUri = (did: string, collection: string, rkey: string) =>
  `${ALPHA_SPACE}/${did}/${collection}/${rkey}`
const betaUri = (
  did: string,
  collection: string,
  rkey: string,
  space = BETA_SPACE,
) => `${space}/${did}/${collection}/${rkey}`

describe('20261215T120000000Z-rewrite-alpha-space-uris-to-beta', () => {
  let network: TestNetwork
  let db: Database

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_space_uri_beta_migration',
    })
    db = network.bsky.db
  })

  beforeEach(async () => {
    await db.pool.query('DELETE FROM community_post')
    await db.pool.query('DELETE FROM "like"')
    await db.pool.query('DELETE FROM repost')
    await db.pool.query('DELETE FROM space_label')
  })

  afterAll(async () => {
    await network?.close()
  })

  it('rewrites Alpha space URIs to Beta idempotently while leaving Beta, public, and duplicate rows safe', async () => {
    const now = '2026-12-15T00:00:00.000Z'

    // --- 1. community_post ---
    // Alpha root post + Alpha reply post with moderation_flagged_by
    const alphaRoot = alphaUri(ALICE, 'app.bsky.feed.post', 'root1')
    const betaRoot = betaUri(ALICE, 'app.bsky.feed.post', 'root1')
    const alphaReply = alphaUri(BOB, 'app.bsky.feed.post', 'reply1')
    const betaReply = betaUri(BOB, 'app.bsky.feed.post', 'reply1')
    const alphaModAction = alphaUri(
      AUTHORITY,
      'community.blacksky.moderation.action',
      'mod1',
    )
    const betaModAction = betaUri(
      AUTHORITY,
      'community.blacksky.moderation.action',
      'mod1',
    )

    // Partial-cutover duplicate: BOTH Alpha and Beta rows exist for dup1
    const alphaDupPost = alphaUri(ALICE, 'app.bsky.feed.post', 'dup1')
    const betaDupPost = betaUri(ALICE, 'app.bsky.feed.post', 'dup1')

    // Native Beta post + legacy public post (space_uri IS NULL)
    const nativeBetaPost = betaUri(
      ALICE,
      'app.bsky.feed.post',
      'native1',
      OTHER_BETA_SPACE,
    )
    const legacyPublicPost = `at://${ALICE}/community.blacksky.feed.post/legacy1`

    await db.pool.query(
      `INSERT INTO community_post
        (uri, cid, rkey, creator, text, "replyRoot", "replyParent", "createdAt", "indexedAt", space_uri, moderation_flagged_at, moderation_flagged_by)
       VALUES
        ($1, 'bafyroot', 'root1', $8, 'alpha root', NULL, NULL, $10, $10, $11, NULL, NULL),
        ($2, 'bafyreply', 'reply1', $9, 'alpha reply', $1, $1, $10, $10, $11, $10, $3),
        ($4, 'bafydup_old', 'dup1', $8, 'stale alpha dup', NULL, NULL, $10, $10, $11, NULL, NULL),
        ($5, 'bafydup_new', 'dup1', $8, 'canonical beta dup', NULL, NULL, $10, $10, $12, NULL, NULL),
        ($6, 'bafynative', 'native1', $8, 'native beta', NULL, NULL, $10, $10, $13, NULL, NULL),
        ($7, 'bafylegacy', 'legacy1', $8, 'legacy public', NULL, NULL, $10, $10, NULL, NULL, NULL)`,
      [
        alphaRoot,
        alphaReply,
        alphaModAction,
        alphaDupPost,
        betaDupPost,
        nativeBetaPost,
        legacyPublicPost,
        ALICE,
        BOB,
        now,
        ALPHA_SPACE,
        BETA_SPACE,
        OTHER_BETA_SPACE,
      ],
    )

    // --- 2. "like" (includes unique (subject, creator) conflict case + public like) ---
    const alphaLike = alphaUri(BOB, 'app.bsky.feed.like', 'like1')
    const betaLike = betaUri(BOB, 'app.bsky.feed.like', 'like1')
    const alphaDupLike = alphaUri(ALICE, 'app.bsky.feed.like', 'duplike_old')
    const betaDupLike = betaUri(ALICE, 'app.bsky.feed.like', 'duplike_new')
    const publicLike = `at://${ALICE}/app.bsky.feed.like/publike1`
    const publicPost = `at://${BOB}/app.bsky.feed.post/pubpost1`

    await db.pool.query(
      `INSERT INTO "like" (uri, cid, creator, subject, "subjectCid", "createdAt", "indexedAt", space_uri)
       VALUES
        ($1, 'bafylike1', $6, $7, 'bafyroot', $9, $9, $10),
        ($2, 'bafyduplike_old', $5, $8, 'bafydup_old', $9, $9, $10),
        ($3, 'bafyduplike_new', $5, $12, 'bafydup_new', $9, $9, $11),
        ($4, 'bafypublike', $5, $13, 'bafypub', $9, $9, NULL)`,
      [
        alphaLike,
        alphaDupLike,
        betaDupLike,
        publicLike,
        ALICE,
        BOB,
        alphaRoot,
        alphaDupPost,
        now,
        ALPHA_SPACE,
        BETA_SPACE,
        betaDupPost,
        publicPost,
      ],
    )

    // --- 3. repost (includes unique (creator, subject) conflict case + public repost) ---
    const alphaRepost = alphaUri(BOB, 'app.bsky.feed.repost', 'rep1')
    const betaRepost = betaUri(BOB, 'app.bsky.feed.repost', 'rep1')
    const publicRepost = `at://${ALICE}/app.bsky.feed.repost/pubrep1`
    await db.pool.query(
      `INSERT INTO repost (uri, cid, creator, subject, "subjectCid", "createdAt", "indexedAt", space_uri)
       VALUES
        ($1, 'bafyrep1', $4, $5, 'bafyroot', $6, $6, $7),
        ($2, 'bafypubrep', $3, $8, 'bafypub', $6, $6, NULL)`,
      [
        alphaRepost,
        publicRepost,
        ALICE,
        BOB,
        alphaRoot,
        now,
        ALPHA_SPACE,
        publicPost,
      ],
    )

    // --- 4. space_label ---
    const alphaLabelRec = alphaUri(
      AUTHORITY,
      'com.atproto.label.record',
      'lbl1',
    )
    const betaLabelRec = betaUri(AUTHORITY, 'com.atproto.label.record', 'lbl1')
    await db.pool.query(
      `INSERT INTO space_label (record_uri, space_uri, src, uri, cid, val, cts, exp)
       VALUES ($1, $2, $3, $4, 'bafyroot', 'spam', $5, NULL)`,
      [alphaLabelRec, ALPHA_SPACE, AUTHORITY, alphaRoot, now],
    )

    // Run migration TWICE to verify full idempotency
    const kyselyDb = db.db as unknown as Kysely<unknown>
    await rewriteAlphaSpaceUrisToBeta(kyselyDb)
    await rewriteAlphaSpaceUrisToBeta(kyselyDb)

    // Assert community_post results
    const posts = await db.pool.query(
      `SELECT uri, text, space_uri, "replyRoot", "replyParent", moderation_flagged_by
       FROM community_post ORDER BY uri`,
    )
    const byUri = new Map(posts.rows.map((r) => [r.uri, r]))
    expect(byUri.size).toBe(5)
    expect(byUri.get(betaRoot)).toMatchObject({
      uri: betaRoot,
      space_uri: BETA_SPACE,
      text: 'alpha root',
    })
    expect(byUri.get(betaReply)).toMatchObject({
      uri: betaReply,
      space_uri: BETA_SPACE,
      replyRoot: betaRoot,
      replyParent: betaRoot,
      moderation_flagged_by: betaModAction,
    })
    expect(byUri.get(betaDupPost)).toMatchObject({
      uri: betaDupPost,
      space_uri: BETA_SPACE,
      text: 'canonical beta dup',
    })
    expect(byUri.get(nativeBetaPost)).toMatchObject({
      uri: nativeBetaPost,
      space_uri: OTHER_BETA_SPACE,
      text: 'native beta',
    })
    expect(byUri.get(legacyPublicPost)).toMatchObject({
      uri: legacyPublicPost,
      space_uri: null,
      text: 'legacy public',
    })

    // Assert "like" results
    const likes = await db.pool.query(
      `SELECT uri, subject, space_uri FROM "like" ORDER BY uri`,
    )
    const likesByUri = new Map(likes.rows.map((r) => [r.uri, r]))
    expect(likesByUri.size).toBe(3)
    expect(likesByUri.get(betaLike)).toMatchObject({
      uri: betaLike,
      subject: betaRoot,
      space_uri: BETA_SPACE,
    })
    expect(likesByUri.get(betaDupLike)).toMatchObject({
      uri: betaDupLike,
      subject: betaDupPost,
      space_uri: BETA_SPACE,
    })
    expect(likesByUri.get(publicLike)).toMatchObject({
      uri: publicLike,
      subject: publicPost,
      space_uri: null,
    })

    // Assert repost results
    const reposts = await db.pool.query(
      `SELECT uri, subject, space_uri FROM repost ORDER BY uri`,
    )
    const repostsByUri = new Map(reposts.rows.map((r) => [r.uri, r]))
    expect(repostsByUri.size).toBe(2)
    expect(repostsByUri.get(betaRepost)).toMatchObject({
      uri: betaRepost,
      subject: betaRoot,
      space_uri: BETA_SPACE,
    })
    expect(repostsByUri.get(publicRepost)).toMatchObject({
      uri: publicRepost,
      subject: publicPost,
      space_uri: null,
    })

    // Assert space_label results
    const labels = await db.pool.query(
      `SELECT record_uri, space_uri, uri FROM space_label`,
    )
    expect(labels.rows).toEqual([
      {
        record_uri: betaLabelRec,
        space_uri: BETA_SPACE,
        uri: betaRoot,
      },
    ])
  })
})
