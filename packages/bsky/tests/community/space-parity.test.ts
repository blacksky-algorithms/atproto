import { type Server, createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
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
import {
  RecordRef,
  type SeedClient,
  TestNetwork,
  usersSeed,
} from '@atproto/dev-env'
import type { DidString } from '@atproto/syntax'
import communityRoutes from '../../src/data-plane/server/routes/community.js'
import feedRoutes from '../../src/data-plane/server/routes/feeds.js'
import repostRoutes from '../../src/data-plane/server/routes/reposts.js'
import type { Database } from '../../src/index.js'
import { FeedType } from '../../src/proto/bsky_pb.js'

const SPACE_DID = 'did:plc:blacksky'
const SPACE = `at:space/${SPACE_DID}/community.blacksky.feed/blacksky`
const OTHER = 'at:space/did:plc:tenant/community.blacksky.feed/other'
const CID = 'bafyreiacsg6vsw7ppwbnowzsdgstulhrwftirtcnvkcbnfgvhwjrnzfmsu'
const MANAGING_APP_DID = 'did:web:managing.test'

const recordUri = (
  did: string,
  collection: string,
  rkey: string,
  space = SPACE,
) => `${space}/${did}/${collection}/${rkey}`
const postUri = (did: string, rkey: string, space = SPACE) =>
  recordUri(did, 'app.bsky.feed.post', rkey, space)
const legacyUri = (did: string, rkey: string) =>
  `at://${did}/community.blacksky.feed.post/${rkey}`

describe('space launch parity', () => {
  let network: TestNetwork
  let sc: SeedClient
  let db: Database
  let community: any
  let feeds: any
  let reposts: any
  let stub: Server
  let stubUrl: string
  let alice: DidString
  let bob: DidString
  let carol: DidString
  let dan: DidString
  const members = new Set<string>()

  beforeAll(async () => {
    stub = createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://stub')
      const did = url.searchParams.get('did') ?? ''
      res.writeHead(200, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ allowed: members.has(did) }))
    })
    await new Promise<void>((resolve) => stub.listen(0, '127.0.0.1', resolve))
    stubUrl = `http://127.0.0.1:${(stub.address() as AddressInfo).port}`
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_space_parity',
    })
    sc = network.getSeedClient()
    await usersSeed(sc)
    alice = sc.dids.alice
    bob = sc.dids.bob
    carol = sc.dids.carol
    dan = sc.dids.dan
    await sc.follow(bob, alice)
    await network.processAll()
    db = network.bsky.db
    community = communityRoutes(db, undefined)
    feeds = feedRoutes(db)
    reposts = repostRoutes(db)
    await db.pool.query(
      `CREATE UNIQUE INDEX IF NOT EXISTS notification_did_record_uri_reason_unique
       ON notification (did, "recordUri", reason)`,
    )
    const didResolver = network.bsky.ctx.idResolver.did
    const resolve = didResolver.resolve.bind(didResolver)
    vi.spyOn(didResolver, 'resolve').mockImplementation(async (did, ...rest) =>
      did === MANAGING_APP_DID
        ? {
            id: MANAGING_APP_DID,
            service: [
              { id: '#bsky_fg', type: 'Managing', serviceEndpoint: stubUrl },
            ],
          }
        : resolve(did, ...rest),
    )
  })

  beforeEach(async () => {
    vi.stubEnv('BLACKSKY_SPACE_URI', SPACE)
    vi.stubEnv('BLACKSKY_SPACE_LABELER_DIDS', dan)
    vi.stubEnv('COMMUNITY_SPACE_MANAGING_APP', `${MANAGING_APP_DID}#bsky_fg`)
    vi.stubEnv('COMMUNITY_ACCESS_CACHE_TTL_MS', '1')
    members.clear()
    await db.pool.query('DELETE FROM community_post')
    await db.pool.query('DELETE FROM repost WHERE space_uri IS NOT NULL')
    await db.pool.query('DELETE FROM space_label')
    await db.pool.query('DELETE FROM notification')
  })

  afterEach(() => {
    vi.unstubAllEnvs()
  })

  afterAll(async () => {
    vi.restoreAllMocks()
    await network?.close()
    await new Promise((resolve) => stub?.close(resolve))
  })

  const op = (
    author: string,
    collection: string,
    rkey: string,
    record: Record<string, unknown> | null,
    opts: { space?: string; notify?: string[] } = {},
  ) => ({
    spaceUri: opts.space ?? SPACE,
    author,
    uri: recordUri(author, collection, rkey, opts.space),
    cid: CID,
    revision: '1',
    operation: record ? 'create' : 'delete',
    collection,
    actionUri: '',
    allowedNotificationDids: opts.notify ?? [],
    recordJson: record
      ? JSON.stringify({ createdAt: new Date().toISOString(), ...record })
      : '',
  })
  const post = (
    author: string,
    rkey: string,
    record: Record<string, unknown> = {},
    space?: string,
  ) =>
    op(author, 'app.bsky.feed.post', rkey, { text: rkey, ...record }, { space })
  const repost = (
    author: string,
    rkey: string,
    subject: string,
    opts: { space?: string; notify?: string[] } = {},
  ) =>
    op(
      author,
      'app.bsky.feed.repost',
      rkey,
      { subject: { uri: subject, cid: CID } },
      opts,
    )
  const project = async (...ops: unknown[]) => {
    const { rejected } = await community.projectCommunityRecords({ ops })
    expect(rejected).toBe('')
  }
  const gateColumns = async (uri: string) =>
    (
      await db.pool.query(
        'SELECT "threadgateAllow", "embeddingRules" FROM community_post WHERE uri = $1',
        [uri],
      )
    ).rows[0]
  const storedUris = async () =>
    (await db.pool.query('SELECT uri FROM community_post')).rows
      .map((row) => row.uri)
      .sort()
  const insertLegacy = async (did: string, rkey: string) => {
    const now = new Date().toISOString()
    await db.pool.query(
      `INSERT INTO community_post (uri, cid, rkey, creator, text, "createdAt", "indexedAt")
       VALUES ($1, $2, $3::varchar, $4, $3::text, $5, $5)`,
      [legacyUri(did, rkey), CID, rkey, did, now],
    )
    return legacyUri(did, rkey)
  }
  const xrpc = async (
    did: string,
    nsid: string,
    params: Record<string, string>,
  ) => {
    const qs = new URLSearchParams(params)
    const res = await fetch(`${network.bsky.url}/xrpc/${nsid}?${qs}`, {
      headers: await network.serviceHeaders(did, nsid),
    })
    return { status: res.status, body: await res.json().catch(() => null) }
  }

  describe('threadgates and postgates on space posts', () => {
    const threadgate = (
      author: string,
      rkey: string,
      record: Record<string, unknown> | null,
      space?: string,
    ) => op(author, 'app.bsky.feed.threadgate', rkey, record, { space })
    const postgate = (
      author: string,
      rkey: string,
      record: Record<string, unknown> | null,
    ) => op(author, 'app.bsky.feed.postgate', rkey, record)

    it('gates replies from the same batch and clears the gate on delete', async () => {
      const root = postUri(alice, 'root')
      await project(
        post(alice, 'root'),
        threadgate(alice, 'root', { post: root, allow: [] }),
      )
      expect(await gateColumns(root)).toMatchObject({ threadgateAllow: [] })
      await expect(
        community.checkCommunityReplyAllowed({ rootUri: root, viewerDid: bob }),
      ).resolves.toEqual({ allowed: false })

      const replyTo = {
        root: { uri: root, cid: CID },
        parent: { uri: root, cid: CID },
      }
      await project(post(bob, 'blocked', { reply: replyTo }))
      expect(await storedUris()).toEqual([root])

      await project(threadgate(alice, 'root', null))
      expect(await gateColumns(root)).toMatchObject({ threadgateAllow: null })
      await project(post(bob, 'allowed', { reply: replyTo }))
      expect(await storedUris()).toEqual([postUri(bob, 'allowed'), root].sort())
    })

    it('ignores a gate naming another post, author or space', async () => {
      const root = postUri(alice, 'root')
      await project(
        post(alice, 'root'),
        threadgate(alice, 'other', { post: root, allow: [] }),
        threadgate(bob, 'root', { post: root, allow: [] }),
        threadgate(alice, 'root', {
          post: postUri(alice, 'root', OTHER),
          allow: [],
        }),
      )
      expect(await gateColumns(root)).toEqual({
        threadgateAllow: null,
        embeddingRules: null,
      })
    })

    it('drops a quote of a space post whose postgate disables embedding', async () => {
      const quoted = postUri(alice, 'quoted')
      const embed = {
        $type: 'app.bsky.embed.record',
        record: { uri: quoted, cid: CID },
      }
      await project(
        post(alice, 'quoted'),
        postgate(alice, 'quoted', {
          post: quoted,
          embeddingRules: [{ $type: 'app.bsky.feed.postgate#disableRule' }],
        }),
        post(bob, 'quote', { embed }),
        post(alice, 'selfquote', { embed }),
      )
      expect(await storedUris()).toEqual(
        [quoted, postUri(alice, 'selfquote')].sort(),
      )
    })
  })

  describe('space reposts', () => {
    it('projects a same-space repost privately and notifies the author', async () => {
      const subject = postUri(alice, 'p')
      const uri = recordUri(bob, 'app.bsky.feed.repost', 'r')
      await project(
        post(alice, 'p'),
        repost(bob, 'r', subject, { notify: [alice] }),
      )

      await expect(
        community.getCommunityPostRepostCount({ uri: subject }),
      ).resolves.toEqual({ count: 1 })
      await expect(
        reposts.getRepostsBySubject({ subject: { uri: subject }, limit: 10 }),
      ).resolves.toMatchObject({ uris: [uri] })
      await expect(
        reposts.getRepostsByActorAndSubjects({
          actorDid: bob,
          refs: [{ uri: subject }],
        }),
      ).resolves.toEqual({ uris: [uri] })
      await expect(
        reposts.getActorReposts({ actorDid: bob, limit: 10 }),
      ).resolves.toMatchObject({ uris: [] })
      const { rows } = await db.pool.query(
        `SELECT did, reason, "reasonSubject" FROM notification WHERE "recordUri" = $1`,
        [uri],
      )
      expect(rows).toEqual([
        { did: alice, reason: 'repost', reasonSubject: subject },
      ])

      await project(op(bob, 'app.bsky.feed.repost', 'r', null))
      await expect(
        community.getCommunityPostRepostCount({ uri: subject }),
      ).resolves.toEqual({ count: 0 })
    })

    it('keeps a space repost of a legacy post out of every public read', async () => {
      const stubPost = await insertLegacy(alice, 'stub')
      await project(repost(bob, 'r', stubPost))
      const { rows } = await db.pool.query(
        'SELECT space_uri FROM repost WHERE subject = $1',
        [stubPost],
      )
      expect(rows).toEqual([{ space_uri: SPACE }])

      await expect(
        reposts.getRepostsBySubject({ subject: { uri: stubPost }, limit: 10 }),
      ).resolves.toMatchObject({ uris: [] })
      await expect(
        reposts.getRepostsByActorAndSubjects({
          actorDid: bob,
          refs: [{ uri: stubPost }],
        }),
      ).resolves.toEqual({ uris: [''] })
      await expect(
        community.getCommunityPostRepostCount({ uri: stubPost }),
      ).resolves.toEqual({ count: 0 })
    })

    it('indexes no feed item for a public repost that collides with a space repost', async () => {
      const stubPost = await insertLegacy(carol, 'stub')
      await project(repost(bob, 'r', stubPost))
      const publicRepost = await sc.repost(bob, new RecordRef(stubPost, CID))
      await network.processAll()

      const uri = publicRepost.uri.toString()
      const { rows } = await db.pool.query(
        `SELECT (SELECT count(*) FROM repost WHERE uri = $1)::int AS reposts,
                (SELECT count(*) FROM feed_item WHERE uri = $1)::int AS items`,
        [uri],
      )
      expect(rows).toEqual([{ reposts: 0, items: 0 }])
    })

    it('ignores reposts of another space or of a public post', async () => {
      await project(
        post(alice, 'other', {}, OTHER),
        repost(bob, 'cross', postUri(alice, 'other', OTHER)),
        repost(bob, 'public', `at://${alice}/app.bsky.feed.post/3kpublic`),
        repost(bob, 'stubelsewhere', legacyUri(alice, 'x'), { space: OTHER }),
        repost(bob, 'malformed', 'at://'),
      )
      const { rows } = await db.pool.query(
        'SELECT 1 FROM repost WHERE space_uri IS NOT NULL',
      )
      expect(rows).toEqual([])
    })
  })

  describe('Following and profile splice', () => {
    const uris = (res: any) =>
      res.items.map((item: any) => `${item.repost ?? ''}|${item.uri}`)

    it('serves Blacksky space posts and reposts to members only', async () => {
      await project(
        post(alice, 'mine'),
        post(alice, 'elsewhere', {}, OTHER),
        post(carol, 'theirs'),
        repost(alice, 'r', postUri(carol, 'theirs')),
      )
      const spliced = [
        `${recordUri(alice, 'app.bsky.feed.repost', 'r')}|${postUri(carol, 'theirs')}`,
        `|${postUri(alice, 'mine')}`,
      ]
      const author = (
        includeCommunityPosts: boolean,
        feedType = FeedType.POSTS_AND_AUTHOR_THREADS,
      ) =>
        feeds.getAuthorFeed({
          actorDid: alice,
          limit: 10,
          feedType,
          includeCommunityPosts,
        })
      const timeline = (includeCommunityPosts: boolean) =>
        feeds.getTimeline({ actorDid: bob, limit: 10, includeCommunityPosts })

      expect(uris(await author(true))).toEqual(expect.arrayContaining(spliced))
      expect(uris(await timeline(true))).toEqual(
        expect.arrayContaining(spliced),
      )
      for (const res of [await author(true), await timeline(true)]) {
        expect(uris(res)).not.toContain(
          `|${postUri(alice, 'elsewhere', OTHER)}`,
        )
        expect(new Set(uris(res)).size).toBe(uris(res).length)
      }
      for (const res of [await author(false), await timeline(false)]) {
        expect(
          uris(res).filter((u: string) => u.includes('at:space/')),
        ).toEqual([])
      }
    })
  })

  describe('XRPC reads', () => {
    const asLegacyMembers = () =>
      vi
        .spyOn(network.bsky.ctx.dataplane, 'checkCommunityMembership')
        .mockResolvedValue({ isMember: true } as any)

    it('never shows a space repost of a legacy post to a viewer outside the space', async () => {
      asLegacyMembers()
      const stubPost = await insertLegacy(carol, 'stub')
      const repostUri = recordUri(alice, 'app.bsky.feed.repost', 'r')
      await project(repost(alice, 'r', stubPost))
      members.add(bob)
      const reasons = async (did: string) =>
        (
          await xrpc(did, 'app.bsky.feed.getAuthorFeed', { actor: alice })
        ).body.feed.flatMap((item: any) =>
          item.reason ? [item.reason.uri] : [],
        )

      await expect(reasons(bob)).resolves.toEqual([repostUri])
      await expect(reasons(carol)).resolves.toEqual([])
    })

    it('delivers space repost notifications to a space member only', async () => {
      const subject = postUri(alice, 'p')
      const repostUri = recordUri(bob, 'app.bsky.feed.repost', 'r')
      await project(
        post(alice, 'p'),
        repost(bob, 'r', subject, { notify: [alice] }),
      )
      members.add(alice)
      const read = async () => ({
        list: await xrpc(
          alice,
          'community.blacksky.notification.listNotifications',
          {},
        ),
        grouped: await xrpc(
          alice,
          'community.blacksky.notification.getGroupedNotifications',
          {},
        ),
        unread: await xrpc(
          alice,
          'community.blacksky.notification.getUnreadCount',
          {},
        ),
      })

      const member = await read()
      expect(member.list.status).toBe(200)
      expect(member.list.body.notifications).toEqual([
        expect.objectContaining({
          uri: repostUri,
          reason: 'repost',
          reasonSubject: subject,
          author: expect.objectContaining({ did: bob }),
          record: expect.objectContaining({ $type: 'app.bsky.feed.repost' }),
        }),
      ])
      expect(member.grouped.status).toBe(200)
      expect(JSON.stringify(member.grouped.body.groups)).toContain(subject)
      expect(member.unread.body).toEqual({ count: 1 })

      members.delete(alice)
      const outsider = await read()
      expect(outsider.list.body.notifications).toEqual([])
      expect(outsider.grouped.body.groups).toEqual([])
      expect(outsider.unread.body).toEqual({ count: 0 })
    })

    it('serves a 100-post community timeline and the next page without aborting', async () => {
      asLegacyMembers()
      members.add(bob)
      for (let i = 0; i < 60; i++) {
        await insertLegacy(alice, `legacy${i}`)
      }
      await project(
        ...Array.from({ length: 60 }, (_, i) => post(carol, `space${i}`)),
      )
      const timeline = (limit: number) =>
        xrpc(bob, 'community.blacksky.feed.getCommunityTimeline', {
          limit: String(limit),
        })

      const full = await timeline(100)
      const next = await timeline(30)
      expect(full.status).toBe(200)
      expect(full.body.feed).toHaveLength(100)
      expect(next.status).toBe(200)
      expect(next.body.feed).toHaveLength(30)
    })

    it('keeps signed media on a space post read through getCommunityPost', async () => {
      const cfgValues = (network.bsky.ctx.cfg as any).cfg
      const saved = { ...cfgValues }
      Object.assign(cfgValues, {
        communityMediaDeliveryEnabled: false,
        communityMediaSigningSecret: 'secret',
        communityMediaBucketEndpoint: 'https://objects.example',
        communityMediaBucketRegion: 'us-east-1',
        communityMediaBucketName: 'blobs',
        communityMediaBucketAccessKeyId: 'access',
        communityMediaBucketSecretAccessKey: 'secret',
      })
      try {
        const subject = postUri(alice, 'video')
        await project(
          post(alice, 'video', {
            embed: {
              $type: 'app.bsky.embed.video',
              video: { ref: { $link: CID }, mimeType: 'video/mp4', size: 10 },
            },
          }),
        )
        members.add(bob)
        const res = await xrpc(
          bob,
          'community.blacksky.feed.getCommunityPost',
          {
            uri: subject,
          },
        )
        expect(res.status).toBe(200)
        expect(
          new URL(res.body.post.embed.playlist).searchParams.get('sig'),
        ).toBeTruthy()
      } finally {
        Object.assign(cfgValues, saved)
      }
    })

    it('hydrates Blacksky space posts and reposts on standard feeds, per viewer', async () => {
      // The feedgen membership list is a separate database the test network
      // does not run; the space gate below is the real one.
      vi.spyOn(
        network.bsky.ctx.dataplane,
        'checkCommunityMembership',
      ).mockResolvedValue({ isMember: true } as any)
      await project(
        post(alice, 'mine'),
        post(carol, 'theirs'),
        repost(alice, 'r', postUri(carol, 'theirs')),
      )
      members.add(bob)
      const feedUris = (res: any) =>
        res.body.feed.map((item: any) => item.post.uri)

      const timeline = await xrpc(bob, 'app.bsky.feed.getTimeline', {})
      const author = await xrpc(bob, 'app.bsky.feed.getAuthorFeed', {
        actor: alice,
      })
      for (const res of [timeline, author]) {
        expect(res.status).toBe(200)
        expect(feedUris(res)).toEqual(
          expect.arrayContaining([
            postUri(alice, 'mine'),
            postUri(carol, 'theirs'),
          ]),
        )
        const reposted = res.body.feed.find(
          (item: any) => item.post.uri === postUri(carol, 'theirs'),
        )
        expect(reposted.reason).toMatchObject({
          by: { did: alice },
          uri: recordUri(alice, 'app.bsky.feed.repost', 'r'),
        })
      }

      const outsider = await xrpc(carol, 'app.bsky.feed.getAuthorFeed', {
        actor: alice,
      })
      expect(outsider.status).toBe(200)
      expect(
        feedUris(outsider).filter((uri: string) => uri.startsWith('at:space/')),
      ).toEqual([])
    })

    it('serves reposters and repost state of a space post to members only', async () => {
      const subject = postUri(alice, 'p')
      const repostUri = recordUri(bob, 'app.bsky.feed.repost', 'r')
      await project(post(alice, 'p'), repost(bob, 'r', subject))
      members.add(bob)

      const reposters = await xrpc(bob, 'app.bsky.feed.getRepostedBy', {
        uri: subject,
      })
      expect(reposters.status).toBe(200)
      expect(reposters.body.repostedBy.map((p: any) => p.did)).toEqual([bob])
      await expect(
        xrpc(carol, 'app.bsky.feed.getRepostedBy', { uri: subject }),
      ).resolves.toMatchObject({ status: 401 })

      const view = await xrpc(bob, 'community.blacksky.feed.getCommunityPost', {
        uri: subject,
      })
      expect(view.body.post).toMatchObject({
        repostCount: 1,
        viewer: { repost: repostUri },
      })
    })

    it('shows a !takedown space post to the space labeler only', async () => {
      const subject = postUri(alice, 'p')
      await project(
        post(alice, 'p'),
        op(dan, 'com.atproto.label.record', 'l', {
          uri: subject,
          val: '!takedown',
          cts: new Date().toISOString(),
        }),
      )
      members.add(bob)
      members.add(dan)
      const read = (did: string) =>
        xrpc(did, 'community.blacksky.feed.getCommunityPost', { uri: subject })

      await expect(read(bob)).resolves.toMatchObject({
        status: 400,
        body: { error: 'PostNotFound' },
      })
      await expect(read(carol)).resolves.toMatchObject({ status: 401 })
      const labeler = await read(dan)
      expect(labeler.status).toBe(200)
      expect(labeler.body.post.uri).toBe(subject)
      expect(labeler.body.post.labels).toEqual(
        expect.arrayContaining([expect.objectContaining({ val: '!takedown' })]),
      )
    })
  })
})
