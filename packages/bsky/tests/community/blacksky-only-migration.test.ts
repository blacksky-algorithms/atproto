import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest'
import { type SeedClient, TestNetwork, usersSeed } from '@atproto/dev-env'
import { buildCommunityThread } from '../../src/api/community/blacksky/feed/communityThread.js'
import { buildCommunityPostView } from '../../src/api/community/blacksky/views/communityPostView.js'
import communityRoutes from '../../src/data-plane/server/routes/community.js'
import labelRoutes from '../../src/data-plane/server/routes/labels.js'
import type { Database } from '../../src/index.js'

// Access decisions belong to the managing app; these tests are about what the
// appview does with the rows once a viewer is allowed to read them.
vi.mock(
  '../../src/api/community/blacksky/tenant-gate.js',
  async (importOriginal) => ({
    ...(await importOriginal<object>()),
    canViewCommunityPost: vi.fn(async () => true),
  }),
)

const SPACE = 'at:space/did:plc:blacksky/community.blacksky.feed/blacksky'
const OTHER = 'at:space/did:plc:tenant/community.blacksky.feed/other'
const LABELER = 'did:plc:spacelabeler'

const legacyUri = (did: string, rkey: string) =>
  `at://${did}/community.blacksky.feed.post/${rkey}`
const spaceRecordUri = (
  did: string,
  rkey: string,
  space = SPACE,
  collection = 'app.bsky.feed.post',
) => `${space}/${did}/${collection}/${rkey}`

describe('Blacksky Only migration foundation', () => {
  let network: TestNetwork
  let sc: SeedClient
  let db: Database
  let routes: any
  let alice: string
  let bob: string
  let carol: string
  let dan: string

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_blacksky_only_migration',
    })
    sc = network.getSeedClient()
    await usersSeed(sc)
    await network.processAll()
    db = network.bsky.db
    routes = communityRoutes(db, undefined)
    alice = sc.dids.alice
    bob = sc.dids.bob
    carol = sc.dids.carol
    dan = sc.dids.dan
    await db.pool.query(
      `CREATE UNIQUE INDEX IF NOT EXISTS notification_did_record_uri_reason_unique
       ON notification (did, "recordUri", reason)`,
    )
  })

  beforeEach(async () => {
    vi.stubEnv('BLACKSKY_SPACE_URI', SPACE)
    vi.stubEnv('BLACKSKY_SPACE_LABELER_DIDS', LABELER)
    await db.pool.query('DELETE FROM community_post')
    await db.pool.query('DELETE FROM space_label')
    await db.pool.query('DELETE FROM notification')
  })

  afterEach(() => {
    vi.unstubAllEnvs()
    vi.restoreAllMocks()
  })

  afterAll(async () => {
    await network?.close()
  })

  const insertLegacy = async (
    did: string,
    rkey: string,
    gates: { threadgateAllow?: unknown[]; embeddingRules?: unknown[] } = {},
  ) => {
    const now = new Date().toISOString()
    await db.pool.query(
      `INSERT INTO community_post
        (uri, cid, rkey, creator, text, "createdAt", "indexedAt",
         "threadgateAllow", "embeddingRules")
       VALUES ($1, 'bafylegacy', $2::varchar, $3, $2::text, $4, $4, $5, $6)`,
      [
        legacyUri(did, rkey),
        rkey,
        did,
        now,
        gates.threadgateAllow ? JSON.stringify(gates.threadgateAllow) : null,
        gates.embeddingRules ? JSON.stringify(gates.embeddingRules) : null,
      ],
    )
    return legacyUri(did, rkey)
  }

  const postOp = (
    author: string,
    rkey: string,
    record: Record<string, unknown> = {},
    space = SPACE,
  ) => ({
    spaceUri: space,
    author,
    uri: spaceRecordUri(author, rkey, space),
    cid: `bafy${rkey}`,
    revision: '1',
    operation: 'create',
    collection: 'app.bsky.feed.post',
    actionUri: '',
    allowedNotificationDids: [] as string[],
    recordJson: JSON.stringify({
      text: rkey,
      createdAt: new Date().toISOString(),
      ...record,
    }),
  })

  const labelOp = (
    author: string,
    rkey: string,
    label: Record<string, unknown>,
    operation = 'create',
  ) => ({
    spaceUri: SPACE,
    author,
    uri: spaceRecordUri(author, rkey, SPACE, 'com.atproto.label.record'),
    cid: `bafy${rkey}`,
    revision: '1',
    operation,
    collection: 'com.atproto.label.record',
    actionUri: '',
    allowedNotificationDids: [] as string[],
    recordJson:
      operation === 'delete'
        ? ''
        : JSON.stringify({ cts: new Date().toISOString(), ...label }),
  })

  const replyTo = (uri: string) => ({
    reply: { root: { uri, cid: 'bafyroot' }, parent: { uri, cid: 'bafyroot' } },
  })

  const project = (...ops: unknown[]) => routes.projectCommunityRecords({ ops })

  const storedUris = async () =>
    (await db.pool.query('SELECT uri FROM community_post')).rows
      .map((row) => row.uri)
      .sort()

  describe('batch atomicity (I-10)', () => {
    it('commits nothing when a later op is rejected', async () => {
      const res = await project(postOp(alice, 'first'), {
        ...postOp(bob, 'second'),
        recordJson: '{}',
      })
      expect(res).toEqual({ rejected: 'InvalidRecord' })
      expect(await storedUris()).toEqual([])
    })

    it('commits nothing when a co-batched gate record is malformed', async () => {
      const declared = (collection: string) => ({
        ...postOp(bob, `3k${collection.split('.').at(-1)}`),
        collection,
        uri: spaceRecordUri(bob, '3kdeclared', SPACE, collection),
        recordJson: JSON.stringify({
          subject: { uri: spaceRecordUri(alice, 'first'), cid: 'bafyfirst' },
          createdAt: new Date().toISOString(),
        }),
      })
      const res = await project(
        postOp(alice, 'first'),
        declared('app.bsky.feed.repost'),
        declared('app.bsky.feed.threadgate'),
        declared('app.bsky.feed.postgate'),
      )
      expect(res).toEqual({ rejected: 'InvalidRecord' })
      expect(await storedUris()).toEqual([])
      const { rows } = await db.pool.query(
        'SELECT 1 FROM repost WHERE space_uri IS NOT NULL',
      )
      expect(rows).toEqual([])
    })

    it('commits nothing when a later op is in an unknown collection', async () => {
      const res = await project(postOp(alice, 'first'), {
        ...postOp(bob, 'profile'),
        collection: 'app.bsky.actor.profile',
        uri: spaceRecordUri(bob, 'self', SPACE, 'app.bsky.actor.profile'),
      })
      expect(res).toEqual({ rejected: 'UnknownCollection' })
      expect(await storedUris()).toEqual([])
    })

    it('commits nothing when a later op fails in the database', async () => {
      await expect(
        project(postOp(alice, 'first'), {
          ...postOp(bob, 'second'),
          cid: null,
        }),
      ).rejects.toThrow()
      expect(await storedUris()).toEqual([])
    })
  })

  describe('legacy copies (I-6, Option F)', () => {
    it('skips a backfilled copy and never deletes the legacy row', async () => {
      const legacy = await insertLegacy(alice, '3kold')
      await project(postOp(alice, '3kold'), postOp(alice, '3knew'))
      expect(await storedUris()).toEqual(
        [spaceRecordUri(alice, '3knew'), legacy].sort(),
      )

      await project({
        ...postOp(alice, '3kold'),
        operation: 'delete',
        recordJson: '',
      })
      expect(await storedUris()).toContain(legacy)
    })

    it('still projects a matching rkey in any other space', async () => {
      await insertLegacy(alice, '3kold')
      await project(postOp(alice, '3kold', {}, OTHER))
      expect(await storedUris()).toContain(
        spaceRecordUri(alice, '3kold', OTHER),
      )
    })
  })

  describe('legacy gates on space replies and quotes (I-11)', () => {
    it('drops a space reply the legacy threadgate forbids without failing the batch', async () => {
      const root = await insertLegacy(alice, 'gated', { threadgateAllow: [] })
      const res = await project(
        postOp(bob, 'reply', replyTo(root)),
        postOp(bob, 'unrelated'),
      )
      expect(res).toEqual({ rejected: '' })
      await project(postOp(alice, 'selfreply', replyTo(root)))
      expect(await storedUris()).toEqual(
        [
          spaceRecordUri(alice, 'selfreply'),
          spaceRecordUri(bob, 'unrelated'),
          root,
        ].sort(),
      )
    })

    it('drops a space quote of a legacy post with quoting disabled', async () => {
      const quoted = await insertLegacy(alice, 'noquotes', {
        embeddingRules: [
          { $type: 'community.blacksky.feed.postgate#disableRule' },
        ],
      })
      const embed = {
        $type: 'app.bsky.embed.record',
        record: { uri: quoted, cid: 'bafylegacy' },
      }
      await project(
        postOp(bob, 'quote', { embed }),
        postOp(alice, 'selfquote', { embed }),
      )
      expect(await storedUris()).toEqual(
        [spaceRecordUri(alice, 'selfquote'), quoted].sort(),
      )
    })
  })

  describe('stub author notifications (I-11)', () => {
    it('notifies the legacy author of a space reply and a space quote', async () => {
      const root = await insertLegacy(alice, 'stub')
      await project(
        {
          ...postOp(bob, 'reply', replyTo(root)),
          allowedNotificationDids: [alice],
        },
        {
          ...postOp(carol, 'quote', {
            embed: {
              $type: 'app.bsky.embed.recordWithMedia',
              record: {
                $type: 'app.bsky.embed.record',
                record: { uri: root, cid: 'bafylegacy' },
              },
              media: { $type: 'app.bsky.embed.images', images: [] },
            },
          }),
          allowedNotificationDids: [alice],
        },
      )
      const { rows } = await db.pool.query(
        `SELECT did, author, reason, "reasonSubject" FROM notification
         ORDER BY reason`,
      )
      expect(rows).toEqual([
        { did: alice, author: carol, reason: 'quote', reasonSubject: root },
        { did: alice, author: bob, reason: 'reply', reasonSubject: root },
      ])
    })
  })

  describe('mixed reads (I-6)', () => {
    it('serves legacy and Blacksky space rows together, never another space', async () => {
      const legacy = await insertLegacy(bob, 'legacy')
      await project(postOp(bob, 'space'), postOp(bob, 'other', {}, OTHER))
      const timeline = await routes.getCommunityTimeline({
        limit: 10,
        cursor: '',
      })
      const byActor = await routes.getCommunityFeedByActor({
        actorDid: bob,
        limit: 10,
        cursor: '',
      })
      const expected = [legacy, spaceRecordUri(bob, 'space')].sort()
      expect(timeline.posts.map((p: any) => p.uri).sort()).toEqual(expected)
      expect(byActor.posts.map((p: any) => p.uri).sort()).toEqual(expected)

      vi.stubEnv('BLACKSKY_SPACE_URI', '')
      const legacyOnly = await routes.getCommunityTimeline({
        limit: 10,
        cursor: '',
      })
      expect(legacyOnly.posts.map((p: any) => p.uri)).toEqual([legacy])
    })

    it('walks a legacy thread into Blacksky space replies only', async () => {
      const root = await insertLegacy(alice, 'root')
      await project(
        postOp(bob, 'reply', replyTo(root)),
        postOp(carol, 'other', replyTo(root), OTHER),
      )
      const replies = await routes.getCommunityPostReplies({
        parentUri: root,
        limit: 10,
        allowedSpaceUris: [SPACE, OTHER],
      })
      expect(replies.posts.map((p: any) => p.uri)).toEqual([
        spaceRecordUri(bob, 'reply'),
      ])
      await expect(
        routes.getCommunityPostReplyCount({ uri: root }),
      ).resolves.toEqual({ count: 1 })
    })
  })

  describe('space label records (I-4)', () => {
    it('projects an allowlisted label and negates it on delete', async () => {
      const post = spaceRecordUri(bob, 'labeled')
      await project(postOp(bob, 'labeled'))
      await project(labelOp(LABELER, 'l1', { uri: post, val: 'spam' }))
      const labels = labelRoutes(db) as any
      const read = async () =>
        (await labels.getLabels({ subjects: [post], issuers: [LABELER] }))
          .labels
      expect(await read()).toHaveLength(1)

      await project(labelOp(LABELER, 'l1', {}, 'delete'))
      expect(await read()).toHaveLength(0)
    })

    it('rejects an allowlisted label with a malformed expiry', async () => {
      const post = spaceRecordUri(bob, 'expiring')
      await project(postOp(bob, 'expiring'))
      await expect(
        project(
          labelOp(LABELER, 'badexp', { uri: post, val: 'spam', exp: 'soon' }),
        ),
      ).resolves.toEqual({ rejected: 'InvalidRecord' })
      const { rowCount } = await db.pool.query('SELECT 1 FROM space_label')
      expect(rowCount).toBe(0)
    })

    it('ignores a label forged by a member', async () => {
      const post = spaceRecordUri(bob, 'target')
      await project(postOp(bob, 'target'))
      await expect(
        project(labelOp(carol, 'forged', { uri: post, val: '!takedown' })),
      ).resolves.toEqual({ rejected: '' })
      const { rowCount } = await db.pool.query('SELECT 1 FROM space_label')
      expect(rowCount).toBe(0)
    })

    it('ignores a label whose subject is outside its space', async () => {
      await project(
        labelOp(LABELER, 'cross', {
          uri: spaceRecordUri(bob, 'x', OTHER),
          val: '!takedown',
        }),
        labelOp(LABELER, 'stub', {
          uri: legacyUri(bob, 'x'),
          val: '!takedown',
        }),
      )
      const { rowCount } = await db.pool.query('SELECT 1 FROM space_label')
      expect(rowCount).toBe(0)
    })

    it('never returns a space label from public queryLabels', async () => {
      const post = spaceRecordUri(bob, 'private')
      await project(postOp(bob, 'private'))
      await project(labelOp(LABELER, 'l2', { uri: post, val: 'spam' }))
      const params = new URLSearchParams({
        uriPatterns: post,
        sources: LABELER,
      })
      const res = await fetch(
        `${network.bsky.url}/xrpc/com.atproto.label.queryLabels?${params}`,
      )
      expect(await res.json()).toEqual({ labels: [] })
      const { rowCount } = await db.pool.query(
        'SELECT 1 FROM label WHERE uri = $1',
        [post],
      )
      expect(rowCount).toBe(0)
    })
  })

  describe('post view moderation (I-3, I-4)', () => {
    const view = async (uri: string) => {
      const ctx = network.bsky.ctx
      const hydrateCtx = await ctx.hydrator.createContext({
        labelers: { dids: [], redact: new Set() },
        viewer: carol as any,
      })
      const { post } = await routes.getCommunityPost({
        uri,
        allowedSpaceUris: [SPACE],
      })
      return buildCommunityPostView(ctx as any, hydrateCtx, post, 0, carol)
    }

    it('hides a space post carrying an allowlisted !takedown label', async () => {
      const post = spaceRecordUri(bob, 'takedown')
      await project(postOp(bob, 'takedown'))
      await expect(view(post)).resolves.toBeDefined()
      await project(labelOp(LABELER, 'td', { uri: post, val: '!takedown' }))
      await expect(view(post)).resolves.toBeUndefined()
    })

    it('hides posts of an author carrying a !takedown account label the request did not ask for', async () => {
      const legacy = await insertLegacy(dan, 'labeled')
      const space = spaceRecordUri(dan, 'labeledspace')
      await project(postOp(dan, 'labeledspace'))
      await expect(view(legacy)).resolves.toBeDefined()
      await expect(view(space)).resolves.toBeDefined()

      await db.pool.query(
        `INSERT INTO label (src, uri, cid, val, neg, cts)
         VALUES ($1, $2, '', '!takedown', false, $3)`,
        [LABELER, dan, new Date().toISOString()],
      )
      try {
        await expect(view(legacy)).resolves.toBeUndefined()
        await expect(view(space)).resolves.toBeUndefined()
      } finally {
        await db.pool.query('DELETE FROM label WHERE src = $1 AND uri = $2', [
          LABELER,
          dan,
        ])
      }
    })

    it.each([
      [
        'taken down by Ozone',
        (did: string) =>
          network.bsky.ctx.dataplane.takedownActor({ did, ref: 'ozone' }),
        (did: string) => network.bsky.ctx.dataplane.untakedownActor({ did }),
      ],
      [
        'deactivated',
        (did: string) =>
          network.bsky.ctx.dataplane.updateActorUpstreamStatus({
            actorDid: did,
            upstreamStatus: 'deactivated',
          }),
        (did: string) =>
          network.bsky.ctx.dataplane.updateActorUpstreamStatus({
            actorDid: did,
            upstreamStatus: 'active',
          }),
      ],
    ])(
      'hides space and legacy posts of an author %s',
      async (_name, hide, restore) => {
        const legacy = await insertLegacy(dan, 'legacy')
        const space = spaceRecordUri(dan, 'space')
        await project(postOp(dan, 'space'))
        await expect(view(legacy)).resolves.toBeDefined()
        await expect(view(space)).resolves.toBeDefined()

        await hide(dan)
        try {
          await expect(view(legacy)).resolves.toBeUndefined()
          await expect(view(space)).resolves.toBeUndefined()
        } finally {
          await restore(dan)
        }
      },
    )
  })

  describe('legacy import source (I-8)', () => {
    it('returns every field the backfill copies from a legacy post', async () => {
      const root = await insertLegacy(alice, 'importroot')
      const createdAt = new Date().toISOString()
      const facets = [
        {
          index: { byteStart: 0, byteEnd: 5 },
          features: [{ $type: 'app.bsky.richtext.facet#tag', tag: 'hello' }],
        },
      ]
      const embed = {
        $type: 'app.bsky.embed.external',
        external: { uri: 'https://example.com', title: 't', description: 'd' },
      }
      const labels = {
        $type: 'com.atproto.label.defs#selfLabels',
        values: [{ val: 'nudity' }],
      }
      const rkey = '3kimport'
      await routes.submitCommunityPost({
        uri: legacyUri(alice, rkey),
        rkey,
        creator: alice,
        text: '#hello world',
        facets: JSON.stringify(facets),
        replyRoot: root,
        replyRootCid: 'bafylegacy',
        replyParent: root,
        replyParentCid: 'bafylegacy',
        embed: JSON.stringify(embed),
        langs: 'en,fr',
        labels: JSON.stringify(labels),
        tags: 'blacksky,import',
        createdAt,
        expectedCid: '',
        threadgateAllow: '',
        embeddingRules: '',
      })

      const { posts } = await routes.getCommunityFeedByActor({
        actorDid: alice,
        limit: 10,
        cursor: '',
      })
      const row = posts.find((p: any) => p.uri === legacyUri(alice, rkey))
      const ctx = network.bsky.ctx
      const hydrateCtx = await ctx.hydrator.createContext({
        labelers: { dids: [], redact: new Set() },
        viewer: alice as any,
      })
      const view = await buildCommunityPostView(
        ctx as any,
        hydrateCtx,
        row,
        0,
        alice,
      )
      expect(view?.record).toEqual({
        $type: 'app.bsky.feed.post',
        text: '#hello world',
        createdAt,
        facets,
        langs: ['en', 'fr'],
        tags: ['blacksky', 'import'],
        embed,
        labels,
        reply: {
          root: { uri: root, cid: 'bafylegacy' },
          parent: { uri: root, cid: 'bafylegacy' },
        },
      })
    })
  })

  describe('mixed threads (I-11)', () => {
    const thread = async (
      anchor: string,
      mixed: ReadonlySet<string>,
      above = false,
    ) => {
      const ctx = network.bsky.ctx
      const hydrateCtx = await ctx.hydrator.createContext({
        labelers: { dids: [], redact: new Set() },
        viewer: carol as any,
      })
      const { body } = await buildCommunityThread(
        ctx,
        hydrateCtx,
        { anchor, above, below: 5 },
        carol,
        mixed,
      )
      return (body as any).thread.map((item: any) => item.uri)
    }

    it('renders a legacy root with its space replies, in both directions', async () => {
      const root = await insertLegacy(alice, 'root')
      const reply = spaceRecordUri(bob, 'reply')
      await project(
        postOp(bob, 'reply', replyTo(root)),
        postOp(carol, 'other', replyTo(root), OTHER),
      )

      expect(await thread(root, new Set([SPACE]))).toEqual([root, reply])
      expect(await thread(reply, new Set([SPACE]), true)).toEqual([root, reply])
      expect(await thread(root, new Set())).toEqual([root])
    })
  })

  describe('kill switch and self-delete over XRPC (I-9, I-14)', () => {
    const xrpc = async (did: string, nsid: string, body: unknown) => {
      const res = await fetch(`${network.bsky.url}/xrpc/${nsid}`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          ...(await network.serviceHeaders(did, nsid)),
        },
        body: JSON.stringify(body),
      })
      return { status: res.status, body: await res.json().catch(() => null) }
    }

    it('refuses submitPost with UpdateRequired before writing anything', async () => {
      const features = network.bsky.ctx.featureGatesClient
      const scope = features.scope.bind(features)
      vi.spyOn(features, 'scope').mockImplementation((userContext) => ({
        ...scope(userContext),
        checkGate: (gate) => gate === features.Gate.BlackskyOnlyMigration,
      }))
      const res = await xrpc(alice, 'community.blacksky.feed.submitPost', {
        rkey: '3kblocked',
        text: 'old client',
        createdAt: new Date().toISOString(),
      })
      expect(res).toMatchObject({
        status: 400,
        body: {
          error: 'UpdateRequired',
          message:
            'Please update the Blacksky app to continue posting Blacksky Only.',
        },
      })
      expect(await storedUris()).toEqual([])
    })

    it('lets a non-member delete only their own legacy post', async () => {
      const mine = await insertLegacy(alice, 'mine')
      await expect(
        xrpc(bob, 'community.blacksky.feed.deletePost', { uri: mine }),
      ).resolves.toMatchObject({ status: 400 })
      await expect(
        xrpc(alice, 'community.blacksky.feed.deletePost', { uri: mine }),
      ).resolves.toMatchObject({ status: 200 })
      expect(await storedUris()).toEqual([])
    })
  })
})
