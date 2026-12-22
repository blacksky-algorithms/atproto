import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  vi,
} from 'vitest'
import { TID, cidForCbor } from '@atproto/common'
import { RecordRef, type SeedClient, TestNetwork } from '@atproto/dev-env'
import type { AtUriString, DidString, HandleString } from '@atproto/syntax'
import { engagementUris } from '../../src/hydration/audience.js'
import { HydrationMap } from '../../src/hydration/util.js'
import { FeedType } from '../../src/proto/bsky_pb.js'

const TYPE = 'community.blacksky.audience'
const POST = 'app.bsky.feed.post'
const LIKE = 'app.bsky.feed.like'
const REPOST = 'app.bsky.feed.repost'
const ENSURE = 'community.blacksky.audience.ensure'
const GET_POSTS = 'app.bsky.feed.getPosts'
const GET_THREAD = 'app.bsky.feed.getPostThread'
const GET_THREAD_V2 = 'app.bsky.unspecced.getPostThreadV2'
const GET_THREAD_OTHER = 'app.bsky.unspecced.getPostThreadOtherV2'
const GET_TIMELINE = 'app.bsky.feed.getTimeline'
const GET_AUTHOR_FEED = 'app.bsky.feed.getAuthorFeed'
const GET_LIKES = 'app.bsky.feed.getLikes'
const GET_REPOSTED_BY = 'app.bsky.feed.getRepostedBy'
const NOTIFS = 'app.bsky.notification.listNotifications'
const GROUPED = 'app.bsky.notification.getGroupedNotifications'
const UNREAD = 'app.bsky.notification.getUnreadCount'
const OUR_NOTIFS = 'community.blacksky.notification.listNotifications'
const OUR_GROUPED = 'community.blacksky.notification.getGroupedNotifications'
const OUR_UNREAD = 'community.blacksky.notification.getUnreadCount'
const BLOB = 'bafkreibjfgx2gprinfvicegelk5kosd6y2frmqpqzwqkg7usac74l3t2v4'

const NAMES = [
  'alice',
  'bob',
  'carol',
  'dan',
  'eve',
  'frank',
  'gina',
  'hal',
] as const
type Name = (typeof NAMES)[number]
type Ref = { uri: string; cid: string }
type Written = Ref & { text: string }
type Body = Record<string, any>

const mutualsSpace = (did: string, skey = 'mutuals') =>
  `at:space/${did}/${TYPE}/${skey}`

describe('reading audience spaces', () => {
  let network: TestNetwork
  let sc: SeedClient
  let did: Record<Name, DidString>
  let aliceSpace: string
  let ginaSpace: string
  let looseSpace: string
  const start = Date.now() - 60 * 60 * 1000
  const at = (minute: number) => new Date(start + minute * 60_000).toISOString()
  const p = {} as Record<
    | 'a1'
    | 'b1'
    | 'e1'
    | 'f1'
    | 'images'
    | 'link'
    | 'quote'
    | 'a5'
    | 'a6'
    | 'a7'
    | 'b2'
    | 'g1'
    | 'loose',
    Written
  >
  const pub = {} as Record<
    'early' | 'middle' | 'late' | 'hal' | 'quoting',
    Written
  >
  let bobRepost: Ref
  let frankRepost: Ref
  let bobLike: Ref

  // Set to read as someone with the operator's password instead of a token.
  let actingAs = false

  // Set to name whose labels the reader takes.
  let labelers: string | undefined

  const call = async (
    who: Name | null,
    nsid: string,
    params: Record<string, string | number | string[]>,
  ): Promise<{ status: number; body: Body }> => {
    const url = new URL(`/xrpc/${nsid}`, network.bsky.url)
    for (const [name, value] of Object.entries(params)) {
      for (const one of [value].flat()) {
        url.searchParams.append(name, String(one))
      }
    }
    const headers: Record<string, string> = !who
      ? {}
      : actingAs
        ? { ...network.bsky.adminAuthHeaders(), 'appview-as-did': did[who] }
        : await network.serviceHeaders(did[who], nsid)
    const res = await fetch(url, {
      headers:
        labelers === undefined
          ? headers
          : { ...headers, 'atproto-accept-labelers': labelers },
    })
    return { status: res.status, body: await res.json() }
  }

  const opted = (optIn: string | null): Record<string, string> =>
    optIn ? { audiences: optIn } : {}

  const getPosts = async (who: Name | null, uris: string[], optIn = '1') => {
    const res = await call(who, GET_POSTS, { uris, ...opted(optIn) })
    expect(res.status).toBe(200)
    return res.body.posts as Body[]
  }

  const getPost = async (who: Name | null, uri: string) =>
    (await getPosts(who, [uri])).at(0)

  const thread = (who: Name | null, uri: string, optIn: string | null = '1') =>
    call(who, GET_THREAD, { uri, ...opted(optIn) })

  const threadV2 = (
    who: Name | null,
    anchor: string,
    optIn: string | null = '1',
  ) => call(who, GET_THREAD_V2, { anchor, ...opted(optIn) })

  const timeline = async (
    who: Name,
    params: Record<string, string | number> = {},
    optIn: string | null = '1',
  ) => {
    const res = await call(who, GET_TIMELINE, {
      limit: 100,
      ...opted(optIn),
      ...params,
    })
    expect(res.status).toBe(200)
    return res.body
  }

  const authorFeed = async (
    who: Name | null,
    actor: Name,
    params: Record<string, string | number> = {},
    optIn: string | null = '1',
  ) => {
    const res = await call(who, GET_AUTHOR_FEED, {
      actor: did[actor],
      limit: 100,
      ...opted(optIn),
      ...params,
    })
    expect(res.status).toBe(200)
    return res.body
  }

  const feedUris = (body: Body) =>
    (body.feed as Body[]).map((item) =>
      item.reason ? `repost:${item.post.uri}` : (item.post.uri as string),
    )

  const inSpaces = (uris: string[]) =>
    uris.filter((uri) => uri.includes('at:space/'))

  // Every route that can return a post, and whether it showed this one.
  const seenOn = async (
    who: Name | null,
    post: Written,
    author: Name,
    optIn: string | null = '1',
  ) => {
    const shows = (res: { body: Body }) =>
      JSON.stringify(res.body).includes(post.text)
    return {
      getPosts: shows(
        await call(who, GET_POSTS, { uris: [post.uri], ...opted(optIn) }),
      ),
      thread: shows(await thread(who, post.uri, optIn)),
      threadV2: shows(await threadV2(who, post.uri, optIn)),
      threadOther: shows(
        await call(who, GET_THREAD_OTHER, {
          anchor: post.uri,
          ...opted(optIn),
        }),
      ),
      timeline: who ? shows({ body: await timeline(who, {}, optIn) }) : false,
      // A profile is refused outright to someone its owner blocks.
      authorFeed: shows(
        await call(who, GET_AUTHOR_FEED, {
          actor: did[author],
          limit: 100,
          ...opted(optIn),
        }),
      ),
    }
  }

  // What the data plane lists, before anything is hydrated or filtered.
  const rows = async (who: Name, author: Name) => {
    const dataplane = network.bsky.ctx.dataplane
    const [timelineRes, authorRes] = await Promise.all([
      dataplane.getTimeline({
        actorDid: did[who],
        limit: 100,
        includeAudiencePosts: true,
      }),
      dataplane.getAuthorFeed({
        actorDid: did[author],
        limit: 100,
        audienceViewerDid: did[who],
      }),
    ])
    return { timeline: timelineRes.items, authorFeed: authorRes.items }
  }

  const inRows = async (who: Name, post: Ref, author: Name) => {
    const listed = await rows(who, author)
    const has = (items: { uri: string }[]) =>
      items.some((item) => item.uri === post.uri)
    return {
      timeline: has(listed.timeline),
      authorFeed: has(listed.authorFeed),
    }
  }

  const threadUris = async (
    who: Name,
    postUri: string,
    above = 10,
    below = 10,
  ) =>
    (
      await network.bsky.ctx.dataplane.getAudienceThread({
        postUri,
        viewerDid: did[who],
        above,
        below,
      })
    ).uris

  // Who the API names, then who the data plane lists, newest first.
  const engaged = async (
    kind: 'likes' | 'reposts',
    who: Name | null,
    uri: string,
    params: Record<string, string | number> = {},
    optIn: string | null = '1',
  ) => {
    const res = await call(
      who,
      kind === 'likes' ? GET_LIKES : GET_REPOSTED_BY,
      { uri, limit: 100, ...opted(optIn), ...params },
    )
    expect(res.status).toBe(200)
    const actors: Body[] =
      kind === 'likes'
        ? res.body.likes.map((like: Body) => like.actor)
        : res.body.repostedBy
    return {
      dids: actors.map((actor) => actor.did as string),
      cursor: res.body.cursor as string | undefined,
    }
  }

  const engagedRows = async (
    kind: 'likes' | 'reposts',
    who: Name,
    subjectUri: string,
  ) => {
    const res = await network.bsky.ctx.dataplane.getAudienceEngagement({
      subjectUri,
      viewerDid: did[who],
      reposts: kind === 'reposts',
      limit: 100,
    })
    return res.uris.map((uri) => uri.split('/')[4])
  }

  const both = async (
    kind: 'likes' | 'reposts',
    who: Name,
    uri: string,
    expected: Name[],
  ) => {
    const dids = expected.map((name) => did[name])
    expect((await engaged(kind, who, uri)).dids, `${kind} for ${who}`).toEqual(
      dids,
    )
    expect(
      await engagedRows(kind, who, uri),
      `${kind} rows for ${who}`,
    ).toEqual(dids)
  }

  const listed = { timeline: true, authorFeed: true }
  const unlisted = { timeline: false, authorFeed: false }

  const everywhere = (timelineToo = true) => ({
    getPosts: true,
    thread: true,
    threadV2: true,
    threadOther: false,
    timeline: timelineToo,
    authorFeed: true,
  })

  const nowhere = {
    getPosts: false,
    thread: false,
    threadV2: false,
    threadOther: false,
    timeline: false,
    authorFeed: false,
  }

  const putRecord = async (
    space: string,
    by: Name,
    collection: string,
    value: Record<string, unknown>,
  ): Promise<Ref> => {
    const rkey = TID.nextStr()
    const record = { $type: collection, ...value }
    const ref = {
      uri: `${space}/${did[by]}/${collection}/${rkey}`,
      cid: (await cidForCbor({ ...record, rkey })).toString(),
    }
    await network.bsky.db.db
      .insertInto('space_record')
      .values({
        ...ref,
        spaceUri: space,
        did: did[by],
        collection,
        rkey,
        rev: TID.nextStr(),
        json: JSON.stringify(record),
        source: 'did:web:syncer.test',
        indexedAt: new Date().toISOString(),
      })
      .execute()
    return ref
  }

  const post = async (
    space: string,
    by: Name,
    minute: number,
    text: string,
    extra: { reply?: { root: Ref; parent: Ref }; embed?: unknown } = {},
  ): Promise<Written> => {
    const createdAt = at(minute)
    const strong = ({ uri, cid }: Ref) => ({ uri, cid })
    const embed = extra.embed as { record?: Partial<Ref> } | undefined
    const ref = await putRecord(space, by, POST, {
      text,
      createdAt,
      ...(extra.embed ? { embed: extra.embed } : {}),
      ...(extra.reply
        ? {
            reply: {
              root: strong(extra.reply.root),
              parent: strong(extra.reply.parent),
            },
          }
        : {}),
    })
    await network.bsky.db.db
      .insertInto('space_post')
      .values({
        ...ref,
        spaceUri: space,
        creator: did[by],
        replyRoot: extra.reply?.root.uri ?? null,
        replyRootCid: extra.reply?.root.cid ?? null,
        replyParent: extra.reply?.parent.uri ?? null,
        replyParentCid: extra.reply?.parent.cid ?? null,
        quoteUri: embed?.record?.uri ?? null,
        quoteCid: embed?.record?.cid ?? null,
        invalidReplyRoot: false,
        violatesThreadGate: false,
        violatesEmbeddingRules: false,
        hasThreadGate: false,
        hasPostGate: false,
        createdAt,
        indexedAt: new Date().toISOString(),
      })
      .execute()
    return { ...ref, text }
  }

  const engage = async (
    table: 'space_like' | 'space_repost',
    space: string,
    by: Name,
    minute: number,
    subject: Ref,
  ): Promise<Ref> => {
    const createdAt = at(minute)
    const ref = await putRecord(
      space,
      by,
      table === 'space_like' ? LIKE : REPOST,
      { subject: { uri: subject.uri, cid: subject.cid }, createdAt },
    )
    await network.bsky.db.db
      .insertInto(table)
      .values({
        ...ref,
        spaceUri: space,
        creator: did[by],
        subject: subject.uri,
        subjectCid: subject.cid,
        createdAt,
        indexedAt: new Date().toISOString(),
      })
      .execute()
    return ref
  }

  const publicPost = async (
    by: Name,
    minute: number,
    text: string,
    embed?: unknown,
  ): Promise<Written> => {
    const res = await sc.post(did[by], text, undefined, undefined, undefined, {
      createdAt: at(minute),
      ...(embed ? { embed } : {}),
    } as never)
    return { uri: res.ref.uriStr, cid: res.ref.cidStr, text }
  }

  const mutual = async (a: Name, b: Name) => {
    await sc.follow(did[a], did[b])
    await sc.follow(did[b], did[a])
  }

  const setActor = (who: Name, values: Record<string, string | null>) =>
    network.bsky.db.db
      .updateTable('actor')
      .set(values)
      .where('did', '=', did[who])
      .execute()

  const takedown = async (uri: string, run: () => Promise<void>) => {
    await network.bsky.db.db
      .insertInto('space_takedown')
      .values({ uri, takedownRef: 'TEST', createdAt: new Date().toISOString() })
      .execute()
    try {
      await run()
    } finally {
      await network.bsky.db.db
        .deleteFrom('space_takedown')
        .where('uri', '=', uri)
        .execute()
    }
  }

  // A label on `subject` while `run` runs, as an indexer would have stored it.
  const labelled = async (
    by: Name | 'moderation',
    subject: Ref,
    val: string,
    run: () => Promise<void>,
    extra: {
      cid?: string | null
      exp?: string
      cts?: string
      space?: string
    } = {},
  ) => {
    const src =
      by === 'moderation' ? network.bsky.ctx.cfg.modServiceDid : did[by]
    const spaceUri = extra.space ?? aliceSpace
    const uri = `${spaceUri}/${src}/com.atproto.label.record/${TID.nextStr()}`
    await network.bsky.db.db
      .insertInto('space_label')
      .values({
        uri,
        spaceUri,
        src,
        subject: subject.uri,
        subjectCid: extra.cid === undefined ? subject.cid : extra.cid,
        val,
        cts: extra.cts ?? at(50),
        exp: extra.exp ?? null,
        indexedAt: new Date().toISOString(),
      })
      .execute()
    try {
      await run()
    } finally {
      await network.bsky.db.db
        .deleteFrom('space_label')
        .where('uri', '=', uri)
        .execute()
    }
  }

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_tests_audience_reads',
    })
    sc = network.getSeedClient()
    did = {} as Record<Name, DidString>
    for (const name of NAMES) {
      const account = await sc.createAccount(name, {
        handle: `${name}.test` as HandleString,
        email: `${name}@test.com`,
        password: `${name}-pass`,
      })
      did[name] = account.did
    }
    aliceSpace = mutualsSpace(did.alice)
    ginaSpace = mutualsSpace(did.gina)
    looseSpace = mutualsSpace(did.hal)

    await mutual('alice', 'bob')
    await sc.follow(did.carol, did.alice)
    await mutual('alice', 'dan')
    await sc.block(did.dan, did.alice)
    await mutual('alice', 'eve')
    await mutual('alice', 'frank')
    await mutual('alice', 'gina')
    await sc.follow(did.bob, did.eve)
    await sc.follow(did.bob, did.hal)
    await sc.follow(did.hal, did.bob)

    pub.hal = await publicPost('hal', 1, 'hal in public')
    pub.early = await publicPost('alice', 2, 'alice public early')
    pub.middle = await publicPost('alice', 12, 'alice public middle')
    pub.late = await publicPost('alice', 40, 'alice public late')
    await network.processAll()

    process.env.BSKY_AUDIENCE_ENABLED = 'true'
    process.env.MOD_SERVICE_DID = network.bsky.ctx.cfg.modServiceDid
    const managingApp = `${network.bsky.serverDid}#blacksky_audience`
    for (const [who, space] of [
      ['alice', aliceSpace],
      ['gina', ginaSpace],
    ] as const) {
      const url = new URL(`/xrpc/${ENSURE}`, network.bsky.url)
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          ...(await network.serviceHeaders(did[who], ENSURE)),
          'content-type': 'application/json',
        },
        body: JSON.stringify({ space, managingApp }),
      })
      expect(res.status).toBe(200)
    }

    const blob = { $type: 'blob', ref: { $link: BLOB }, mimeType: 'image/png' }
    p.a6 = await post(aliceSpace, 'alice', 4, 'alice starts a thread')
    p.a7 = await post(aliceSpace, 'alice', 5, 'alice continues it', {
      reply: { root: p.a6, parent: p.a6 },
    })
    p.a1 = await post(aliceSpace, 'alice', 10, 'alice to her mutuals')
    const onA1 = { root: p.a1, parent: p.a1 }
    p.b1 = await post(aliceSpace, 'bob', 14, 'bob answers alice', {
      reply: onA1,
    })
    p.e1 = await post(aliceSpace, 'eve', 16, 'eve answers bob', {
      reply: { root: p.a1, parent: p.b1 },
    })
    p.f1 = await post(aliceSpace, 'frank', 18, 'frank answers alice', {
      reply: onA1,
    })
    p.b2 = await post(aliceSpace, 'bob', 19, 'bob answers frank', {
      reply: { root: p.a1, parent: p.f1 },
    })
    p.images = await post(aliceSpace, 'alice', 20, 'alice with a picture', {
      embed: {
        $type: 'app.bsky.embed.images',
        images: [{ image: { ...blob, size: 100 }, alt: 'a secret picture' }],
      },
    })
    p.link = await post(aliceSpace, 'alice', 22, 'alice with a link', {
      embed: {
        $type: 'app.bsky.embed.external',
        external: {
          uri: 'https://example.com/story',
          title: 'A story',
          description: 'About something',
          thumb: { ...blob, size: 200 },
        },
      },
    })
    p.quote = await post(aliceSpace, 'alice', 24, 'alice quoting hal', {
      embed: {
        $type: 'app.bsky.embed.record',
        record: { uri: pub.hal.uri, cid: pub.hal.cid },
      },
    })
    p.a5 = await post(aliceSpace, 'alice', 30, 'alice once more')
    p.g1 = await post(ginaSpace, 'gina', 26, 'gina to her mutuals')
    p.loose = await post(looseSpace, 'hal', 28, 'hal in an unknown space')

    bobLike = await engage('space_like', aliceSpace, 'bob', 31, p.a1)
    await engage('space_like', aliceSpace, 'eve', 32, p.a1)
    await engage('space_like', aliceSpace, 'frank', 33, p.a1)
    bobRepost = await engage('space_repost', aliceSpace, 'bob', 34, p.a1)
    frankRepost = await engage('space_repost', aliceSpace, 'frank', 35, p.a1)
    await engage('space_repost', aliceSpace, 'bob', 39, p.f1)
    await engage('space_like', aliceSpace, 'frank', 33.2, p.f1)
    await engage('space_like', aliceSpace, 'bob', 33.4, p.f1)
  })

  afterAll(async () => {
    delete process.env.BSKY_AUDIENCE_ENABLED
    delete process.env.MOD_SERVICE_DID
    await network?.close()
  })

  describe('a mutual', () => {
    it('sees the post on every route.', async () => {
      expect(await seenOn('bob', p.a1, 'alice')).toEqual(everywhere())
      expect(await seenOn('eve', p.a1, 'alice')).toEqual(everywhere())
      expect(await inRows('bob', p.a1, 'alice')).toEqual(listed)
      expect(await inRows('alice', p.a1, 'bob')).toEqual(listed)
    })

    it('still sees a post held here after its author leaves this app out.', async () => {
      // The rule stops new posts from being synced. Only a delete removes what is held.
      const rule = `${aliceSpace}/${did.alice}/${TYPE}.apps/self`
      const record = { $type: `${TYPE}.apps`, onlyAllowed: true }
      await network.bsky.db.db
        .insertInto('space_record')
        .values({
          uri: rule,
          cid: (await cidForCbor(record)).toString(),
          spaceUri: aliceSpace,
          did: did.alice,
          collection: `${TYPE}.apps`,
          rkey: 'self',
          rev: TID.nextStr(),
          json: JSON.stringify(record),
          source: 'did:web:syncer.test',
          indexedAt: new Date().toISOString(),
        })
        .execute()
      try {
        expect(await seenOn('bob', p.a1, 'alice')).toEqual(everywhere())
      } finally {
        await network.bsky.db.db
          .deleteFrom('space_record')
          .where('uri', '=', rule)
          .execute()
      }
    })

    it('gets it as an ordinary post by its writer.', async () => {
      const view = await getPost('bob', p.b1.uri)
      expect(view).toMatchObject({
        uri: p.b1.uri,
        cid: p.b1.cid,
        author: { did: did.bob, handle: 'bob.test' },
        record: {
          $type: POST,
          text: p.b1.text,
          createdAt: at(14),
          reply: { root: { uri: p.a1.uri }, parent: { uri: p.a1.uri } },
        },
        replyCount: 1,
        likeCount: 0,
        repostCount: 0,
        quoteCount: 0,
      })
    })

    it('gets counts and their own like and repost.', async () => {
      expect(await getPost('bob', p.a1.uri)).toMatchObject({
        replyCount: 2,
        likeCount: 3,
        repostCount: 2,
        viewer: { like: bobLike.uri, repost: bobRepost.uri },
      })
      const forEve = await getPost('eve', p.a1.uri)
      expect(forEve?.viewer.like).toMatch(`/${did.eve}/${LIKE}/`)
      expect(forEve?.viewer.repost).toBeUndefined()
      const forAlice = await getPost('alice', p.a1.uri)
      expect(forAlice).toMatchObject({ likeCount: 3, repostCount: 2 })
      expect(forAlice?.viewer.like).toBeUndefined()
    })

    it('gets several at once, in the order asked.', async () => {
      const uris = [p.a5.uri, pub.early.uri, p.e1.uri, p.a1.uri]
      const posts = await getPosts('bob', uris)
      expect(posts.map((view) => view.uri)).toEqual(uris)
    })

    it('reads the thread around a reply.', async () => {
      const res = await thread('bob', p.b1.uri)
      expect(res.status).toBe(200)
      expect(res.body.thread.post.uri).toBe(p.b1.uri)
      expect(res.body.thread.parent.post.uri).toBe(p.a1.uri)
      expect(
        res.body.thread.replies.map((reply: Body) => reply.post.uri),
      ).toEqual([p.e1.uri])
    })

    it('reads the thread below a post.', async () => {
      const res = await thread('eve', p.a1.uri)
      const replies = res.body.thread.replies as Body[]
      expect(replies.map((reply) => reply.post.uri).sort()).toEqual(
        [p.b1.uri, p.f1.uri].sort(),
      )
      const bobs = replies.find((reply) => reply.post.uri === p.b1.uri)
      expect(bobs?.replies.map((reply: Body) => reply.post.uri)).toEqual([
        p.e1.uri,
      ])
    })

    it('reads no further than the depth and height asked.', async () => {
      const shallow = await call('eve', GET_THREAD, {
        uri: p.a1.uri,
        depth: 1,
        audiences: '1',
      })
      const replies = shallow.body.thread.replies as Body[]
      expect(replies).toHaveLength(2)
      expect(replies.flatMap((reply) => reply.replies ?? [])).toEqual([])
      const none = await call('eve', GET_THREAD, {
        uri: p.a1.uri,
        depth: 0,
        audiences: '1',
      })
      expect(none.body.thread.replies ?? []).toEqual([])
      const low = await call('bob', GET_THREAD, {
        uri: p.e1.uri,
        parentHeight: 1,
        audiences: '1',
      })
      expect(low.body.thread.parent.post.uri).toBe(p.b1.uri)
      expect(low.body.thread.parent.parent).toBeUndefined()
      expect(await threadUris('eve', p.a1.uri, 10, 0)).toEqual([p.a1.uri])
      expect((await threadUris('eve', p.a1.uri, 10, 1)).sort()).toEqual(
        [p.a1.uri, p.b1.uri, p.f1.uri].sort(),
      )
      expect(await threadUris('eve', p.a1.uri, 10, 2)).toEqual([
        p.a1.uri,
        p.f1.uri,
        p.b1.uri,
        p.b2.uri,
        p.e1.uri,
      ])
      expect(await threadUris('bob', p.e1.uri, 0)).toEqual([p.e1.uri])
      expect(await threadUris('bob', p.e1.uri, 1)).toEqual([p.e1.uri, p.b1.uri])
      expect(await threadUris('bob', p.e1.uri, 10)).toEqual([
        p.e1.uri,
        p.b1.uri,
        p.a1.uri,
      ])
    })

    it('reads the same thread from the newer thread method.', async () => {
      const res = await threadV2('bob', p.b1.uri)
      expect(res.status).toBe(200)
      const items = res.body.thread as Body[]
      expect(items.map((item) => [item.depth, item.uri])).toEqual([
        [-1, p.a1.uri],
        [0, p.b1.uri],
        [1, p.e1.uri],
      ])
      expect(items[1].value.post.author.did).toBe(did.bob)
    })

    it('finds it in Following, in time order with public posts.', async () => {
      const uris = feedUris(await timeline('bob'))
      expect(uris).toEqual([
        pub.late.uri,
        `repost:${p.f1.uri}`,
        `repost:${p.a1.uri}`,
        p.a5.uri,
        p.quote.uri,
        p.link.uri,
        p.images.uri,
        p.b2.uri,
        p.e1.uri,
        p.b1.uri,
        pub.middle.uri,
        p.a1.uri,
        p.a7.uri,
        p.a6.uri,
        pub.early.uri,
        pub.hal.uri,
      ])
    })

    it('finds a repost in Following with who reposted it.', async () => {
      const body = await timeline('alice')
      const reposts = (body.feed as Body[]).filter((item) => item.reason)
      expect(
        reposts.map((item) => [item.post.uri, item.reason.by.did]).sort(),
      ).toEqual(
        [
          [p.a1.uri, did.bob],
          [p.a1.uri, did.frank],
          [p.f1.uri, did.bob],
        ].sort(),
      )
      expect(reposts[0].reason.$type).toBe('app.bsky.feed.defs#reasonRepost')
      const listed = await rows('alice', 'frank')
      expect(listed.timeline.map((item) => item.repost)).toContain(
        frankRepost.uri,
      )
      expect(listed.authorFeed.map((item) => item.repost)).toContain(
        frankRepost.uri,
      )
    })

    it('pages through Following without a short page.', async () => {
      const whole = feedUris(await timeline('bob'))
      const pages: string[][] = []
      let cursor: string | undefined
      do {
        const body = await timeline('bob', {
          limit: 2,
          ...(cursor ? { cursor } : {}),
        })
        pages.push(feedUris(body))
        cursor = body.cursor
      } while (cursor && pages.length < 20)
      expect(pages.flat()).toEqual(whole)
      expect(pages.map((page) => page.length)).toEqual([2, 2, 2, 2, 2, 2, 2, 2])
    })

    it('finds it on the profile of whoever wrote it.', async () => {
      expect(feedUris(await authorFeed('bob', 'alice'))).toEqual([
        pub.late.uri,
        p.a5.uri,
        p.quote.uri,
        p.link.uri,
        p.images.uri,
        pub.middle.uri,
        p.a1.uri,
        p.a7.uri,
        p.a6.uri,
        pub.early.uri,
      ])
      expect(
        inSpaces(
          feedUris(
            await authorFeed('alice', 'bob', { filter: 'posts_with_replies' }),
          ),
        ),
      ).toEqual([
        `repost:${p.f1.uri}`,
        `repost:${p.a1.uri}`,
        p.b2.uri,
        p.b1.uri,
      ])
    })

    it('pages through a profile without a short page.', async () => {
      const whole = feedUris(await authorFeed('bob', 'alice'))
      const pages: string[][] = []
      let cursor: string | undefined
      do {
        const body = await authorFeed('bob', 'alice', {
          limit: 3,
          ...(cursor ? { cursor } : {}),
        })
        pages.push(feedUris(body))
        cursor = body.cursor
      } while (cursor && pages.length < 20)
      expect(pages.flat()).toEqual(whole)
      expect(pages.map((page) => page.length)).toEqual([3, 3, 3, 1])
    })

    it('gets each kind of profile tab.', async () => {
      const tab = async (filter: string, actor: Name = 'bob') =>
        inSpaces(feedUris(await authorFeed('alice', actor, { filter })))
      const bobsReposts = [`repost:${p.f1.uri}`, `repost:${p.a1.uri}`]
      expect(await tab('posts_no_replies')).toEqual(bobsReposts)
      expect(await tab('posts_and_author_threads')).toEqual(bobsReposts)
      expect(await tab('posts_with_media')).toEqual([])
      expect(await tab('posts_with_media', 'alice')).toEqual([p.images.uri])
      expect(await tab('posts_with_video', 'alice')).toEqual([])
      expect(await tab('posts_no_replies', 'alice')).toEqual([
        p.a5.uri,
        p.quote.uri,
        p.link.uri,
        p.images.uri,
        p.a1.uri,
        p.a6.uri,
      ])
      const threadRows = async (actor: Name) => {
        const res = await network.bsky.ctx.dataplane.getAuthorFeed({
          actorDid: did[actor],
          limit: 100,
          feedType: FeedType.POSTS_AND_AUTHOR_THREADS,
          audienceViewerDid: did.alice,
        })
        return res.items
          .filter((item) => item.uri.startsWith('at:space/'))
          .map((item) => (item.repost ? `repost:${item.uri}` : item.uri))
      }
      expect(await threadRows('bob')).toEqual(bobsReposts)
      expect(await threadRows('alice')).toEqual([
        p.a5.uri,
        p.quote.uri,
        p.link.uri,
        p.images.uri,
        p.a1.uri,
        p.a7.uri,
        p.a6.uri,
      ])
      expect(await tab('posts_and_author_threads', 'alice')).toEqual([
        p.a5.uri,
        p.quote.uri,
        p.link.uri,
        p.images.uri,
        p.a1.uri,
        p.a7.uri,
        p.a6.uri,
      ])
    })
  })

  describe('who liked and reposted a post', () => {
    it('is listed for a mutual, newest first.', async () => {
      for (const who of ['bob', 'eve', 'alice'] as const) {
        await both('likes', who, p.a1.uri, ['frank', 'eve', 'bob'])
        await both('reposts', who, p.a1.uri, ['frank', 'bob'])
      }
      await both('likes', 'eve', p.f1.uri, ['bob', 'frank'])
      await both('likes', 'bob', p.a5.uri, [])
    })

    it('is listed in pages.', async () => {
      const first = await engaged('likes', 'bob', p.a1.uri, { limit: 2 })
      expect(first.dids).toEqual([did.frank, did.eve])
      const second = await engaged('likes', 'bob', p.a1.uri, {
        limit: 2,
        cursor: first.cursor!,
      })
      expect(second.dids).toEqual([did.bob])
      expect(second.cursor).toBeUndefined()
      const dataplane = network.bsky.ctx.dataplane
      const page = await dataplane.getAudienceEngagement({
        subjectUri: p.a1.uri,
        viewerDid: did.bob,
        limit: 1,
      })
      const next = await dataplane.getAudienceEngagement({
        subjectUri: p.a1.uri,
        viewerDid: did.bob,
        limit: 5,
        cursor: page.cursor,
      })
      expect(page.uris).toHaveLength(1)
      expect(
        [...page.uris, ...next.uris].map((uri) => uri.split('/')[4]),
      ).toEqual([did.frank, did.eve, did.bob])
      expect(next.cursor).toBe('')
    })

    it('lists likes that are alike in all but their writer.', async () => {
      const db = network.bsky.db.db
      const before = await db
        .selectFrom('space_like')
        .where('subject', '=', p.a1.uri)
        .select(['uri', 'cid', 'createdAt'])
        .execute()
      const uris = before.map((like) => like.uri)
      const { cid, createdAt } = before[0]
      const odd = `${aliceSpace}/${did.alice}/${LIKE}/a__b`
      const subject = { uri: p.a1.uri, cid: p.a1.cid }
      const indexedAt = new Date().toISOString()
      await db
        .updateTable('space_like')
        .set({ cid, createdAt })
        .where('uri', 'in', uris)
        .execute()
      await db
        .updateTable('space_record')
        .set({ cid })
        .where('uri', 'in', uris)
        .execute()
      await db
        .insertInto('space_record')
        .values({
          uri: odd,
          cid,
          spaceUri: aliceSpace,
          did: did.alice,
          collection: LIKE,
          rkey: 'a__b',
          rev: TID.nextStr(),
          json: JSON.stringify({ $type: LIKE, subject, createdAt }),
          source: 'did:web:syncer.test',
          indexedAt,
        })
        .execute()
      await db
        .insertInto('space_like')
        .values({
          uri: odd,
          cid,
          spaceUri: aliceSpace,
          creator: did.alice,
          subject: p.a1.uri,
          subjectCid: p.a1.cid,
          createdAt,
          indexedAt,
        })
        .execute()
      try {
        const seen: string[] = []
        let cursor: string | undefined
        do {
          const page = await engaged('likes', 'bob', p.a1.uri, {
            limit: 1,
            ...(cursor ? { cursor } : {}),
          })
          seen.push(...page.dids)
          cursor = page.cursor
        } while (cursor && seen.length < 10)
        expect(seen.sort()).toEqual(
          [did.alice, did.bob, did.eve, did.frank].sort(),
        )
        const rows = await network.bsky.ctx.dataplane.getAudienceEngagement({
          subjectUri: p.a1.uri,
          viewerDid: did.bob,
          limit: 10,
        })
        expect(rows.uris).toEqual([...uris, odd].sort().reverse())
      } finally {
        for (const table of ['space_like', 'space_record'] as const) {
          await db.deleteFrom(table).where('uri', '=', odd).execute()
        }
        for (const like of before) {
          await db
            .updateTable('space_like')
            .set({ cid: like.cid, createdAt: like.createdAt })
            .where('uri', '=', like.uri)
            .execute()
          await db
            .updateTable('space_record')
            .set({ cid: like.cid })
            .where('uri', '=', like.uri)
            .execute()
        }
      }
    })

    it('is listed for nobody else.', async () => {
      for (const who of ['carol', 'dan', 'hal'] as const) {
        await both('likes', who, p.a1.uri, [])
        await both('reposts', who, p.a1.uri, [])
      }
      expect((await engaged('likes', null, p.a1.uri)).dids).toEqual([])
      expect((await engaged('reposts', null, p.a1.uri)).dids).toEqual([])
      const missing = `${aliceSpace}/${did.alice}/${POST}/${TID.nextStr()}`
      const answer = async (uri: string) => {
        const res = await call('carol', GET_LIKES, { uri, audiences: '1' })
        return JSON.stringify(res).replaceAll(uri, 'URI')
      }
      expect(await answer(p.a1.uri)).toBe(await answer(missing))
    })

    it('is listed only when audiences were asked for.', async () => {
      for (const optIn of [null, 'true']) {
        expect(
          (await engaged('likes', 'bob', p.a1.uri, {}, optIn)).dids,
        ).toEqual([])
        expect(
          (await engaged('reposts', 'bob', p.a1.uri, {}, optIn)).dids,
        ).toEqual([])
      }
      actingAs = true
      try {
        expect((await engaged('likes', 'bob', p.a1.uri)).dids).toEqual([])
        expect((await engaged('reposts', 'bob', p.a1.uri)).dids).toEqual([])
      } finally {
        actingAs = false
      }
      const hydrator = network.bsky.ctx.hydrator
      const labelers = { dids: [], redact: new Set<DidString>() }
      const subject = { subject: { uri: p.a1.uri }, limit: 10 }
      for (const audiences of [false, true]) {
        const ctx = await hydrator.createContext({
          viewer: did.bob,
          labelers,
          audiences,
        })
        for (const kind of ['likes', 'reposts'] as const) {
          const found = await engagementUris(
            hydrator.dataplane,
            kind,
            subject,
            ctx.audience,
          )
          expect(found.uris.length > 0).toBe(audiences)
        }
      }
    })

    it('leaves the lists of a public post as they were.', async () => {
      await sc.like(did.dan, sc.posts[did.hal][0].ref)
      await sc.repost(did.dan, sc.posts[did.hal][0].ref)
      await network.processAll()
      const uri = sc.posts[did.hal][0].ref.uriStr
      for (const optIn of [null, '1']) {
        expect((await engaged('likes', 'hal', uri, {}, optIn)).dids).toEqual([
          did.dan,
        ])
        expect((await engaged('reposts', 'hal', uri, {}, optIn)).dids).toEqual([
          did.dan,
        ])
      }
    })
  })

  describe('what a post carries', () => {
    it('never gets a public link to its picture.', async () => {
      const res = await call('bob', GET_POSTS, {
        uris: [p.images.uri, p.link.uri],
        audiences: '1',
      })
      const [images, link] = res.body.posts as Body[]
      expect(images.embed).toBeUndefined()
      expect(images.record.embed.images).toHaveLength(1)
      expect(link.embed).toMatchObject({
        $type: 'app.bsky.embed.external#view',
        external: { uri: 'https://example.com/story', title: 'A story' },
      })
      expect(link.embed.external.thumb).toBeUndefined()
      const served = JSON.stringify(res.body).replaceAll(
        JSON.stringify(images.record.embed),
        '',
      )
      expect(served).not.toContain('/img/')
    })

    it('shows the public post it quotes.', async () => {
      const view = await getPost('bob', p.quote.uri)
      expect(view?.embed).toMatchObject({
        $type: 'app.bsky.embed.record#view',
        record: {
          $type: 'app.bsky.embed.record#viewRecord',
          uri: pub.hal.uri,
          author: { did: did.hal },
          value: { text: pub.hal.text },
        },
      })
    })

    it('is never shown inside another post.', async () => {
      pub.quoting = await publicPost('bob', 45, 'bob quoting in public', {
        $type: 'app.bsky.embed.record',
        record: { uri: p.a1.uri, cid: p.a1.cid },
      })
      await network.processAll()
      for (const who of ['bob', 'alice', 'carol'] as const) {
        const res = await call(who, GET_POSTS, {
          uris: [pub.quoting.uri],
          audiences: '1',
        })
        expect(res.body.posts[0].embed).toEqual({
          $type: 'app.bsky.embed.record#view',
          record: {
            $type: 'app.bsky.embed.record#viewNotFound',
            uri: p.a1.uri,
            notFound: true,
          },
        })
        expect(JSON.stringify(res.body)).not.toContain(p.a1.text)
      }
    })

    it('shows a quote as detached once the quoted author detached it.', async () => {
      const detached = {
        postUri: p.quote.uri,
        quoteUri: pub.hal.uri,
        did: did.hal,
        createdAt: new Date().toISOString(),
      }
      await network.bsky.db.db
        .insertInto('detached_quote')
        .values(detached)
        .execute()
      try {
        const view = await getPost('bob', p.quote.uri)
        expect(view?.embed.record).toEqual({
          $type: 'app.bsky.embed.record#viewDetached',
          uri: pub.hal.uri,
          detached: true,
        })
      } finally {
        await network.bsky.db.db
          .deleteFrom('detached_quote')
          .where('postUri', '=', p.quote.uri)
          .execute()
      }
    })

    it('is a post, not whatever record sits at an address.', async () => {
      expect(await getPosts('bob', [bobLike.uri, bobRepost.uri])).toEqual([])
      const bare = await putRecord(aliceSpace, 'alice', POST, {
        text: 'alice, never indexed as a post',
        createdAt: at(3),
      })
      const rule = await putRecord(aliceSpace, 'alice', `${TYPE}.apps`, {
        onlyAllowed: false,
      })
      expect(await getPosts('bob', [bare.uri, rule.uri])).toEqual([])
      const res = await network.bsky.ctx.dataplane.getAudienceRecords({
        uris: [rule.uri, bare.uri, p.a1.uri, bobLike.uri],
        viewerDid: did.bob,
      })
      expect(res.records.map((found) => found.record?.cid ?? '')).toEqual([
        '',
        '',
        p.a1.cid,
        bobLike.cid,
      ])
    })

    it('is given to nobody when no reader is named.', async () => {
      const dataplane = network.bsky.ctx.dataplane
      const res = await dataplane.getAudienceRecords({ uris: [p.a1.uri] })
      expect(res.records.map((found) => found.record?.cid ?? '')).toEqual([''])
      const none = await dataplane.getAudienceThread({ postUri: p.a1.uri })
      expect(none.uris).toEqual([])
    })

    it('is hydrated only for the reader the request was made for.', async () => {
      const hydrator = network.bsky.ctx.hydrator
      const labelers = { dids: [], redact: new Set<DidString>() }
      const ctx = await hydrator.createContext({
        viewer: did.bob,
        labelers,
        audiences: true,
      })
      expect(ctx.audience?.viewer).toBe(did.bob)
      expect(ctx.copy({ viewer: did.bob }).audience).toBe(ctx.audience)
      expect(ctx.copy({ viewer: did.carol }).audience).toBeUndefined()
      expect(ctx.copy({ viewer: null }).audience).toBeUndefined()
      const plain = await hydrator.createContext({ viewer: did.bob, labelers })
      expect(plain.audience).toBeUndefined()
      const nobody = await hydrator.createContext({
        viewer: null,
        labelers,
        audiences: true,
      })
      expect(nobody.audience).toBeUndefined()
    })

    it('is not handed on from what another reader had loaded.', async () => {
      const hydrator = network.bsky.ctx.hydrator
      const labelers = { dids: [], redact: new Set<DidString>() }
      const forBob = await hydrator.createContext({
        viewer: did.bob,
        labelers,
        audiences: true,
      })
      const uri = p.a1.uri as AtUriString
      const loaded = await hydrator.hydratePosts([{ uri }], forBob)
      expect(loaded.posts?.get(uri)?.record.text).toBe(p.a1.text)
      const kept = await hydrator.hydratePosts([{ uri }], forBob, {
        posts: loaded.posts,
      })
      expect(kept.posts?.get(uri)?.record.text).toBe(p.a1.text)
      for (const viewer of [did.carol, null]) {
        const again = await hydrator.hydratePosts(
          [{ uri }],
          forBob.copy({ viewer }),
          { posts: loaded.posts },
        )
        expect(again.posts?.get(uri)).toBeNull()
      }
    })

    it('is shown only with the reader it was loaded for.', async () => {
      const hydrator = network.bsky.ctx.hydrator
      const labelers = { dids: [], redact: new Set<DidString>() }
      const forBob = await hydrator.createContext({
        viewer: did.bob,
        labelers,
        audiences: true,
      })
      const uri = p.a1.uri as AtUriString
      const loaded = await hydrator.hydratePosts([{ uri }], forBob)
      const views = network.bsky.ctx.views
      expect(views.post(uri, loaded)?.record).toMatchObject({
        text: p.a1.text,
      })
      const plain = await hydrator.createContext({ viewer: did.bob, labelers })
      for (const ctx of [
        plain,
        forBob.copy({ viewer: did.carol }),
        undefined,
      ]) {
        expect(views.post(uri, { ...loaded, ctx })).toBeUndefined()
      }
      const repostUri = bobRepost.uri as AtUriString
      const item = { post: { uri }, repost: { uri: repostUri } }
      const feed = await hydrator.hydrateFeedItems([item], forBob)
      expect(views.feedViewPost(item, feed)?.reason).toMatchObject({
        by: { did: did.bob },
      })
      expect(feed.reposts?.get(repostUri)?.record.subject.uri).toBe(uri)
      const reason = (ctx: typeof plain) =>
        views.reasonRepost(repostUri, feed.reposts!.get(repostUri)!, {
          ...feed,
          ctx,
        })
      expect(reason(forBob)?.by.did).toBe(did.bob)
      expect(reason(plain)).toBeUndefined()
    })
  })

  describe('someone whose public post it quotes', () => {
    let answer: Written
    let aside: Written
    const made: Ref[] = []
    const kept = <T extends Ref>(ref: T) => {
      made.push(ref)
      return ref
    }
    const quoting = (uri: string) => ({
      $type: 'app.bsky.embed.record',
      record: { uri, cid: pub.hal.cid },
    })
    const shown = async (who: Name, post: Ref) =>
      (await getPosts(who, [post.uri])).length

    beforeAll(async () => {
      kept(await engage('space_like', aliceSpace, 'bob', 50, p.quote))
      kept(await engage('space_repost', aliceSpace, 'bob', 50, p.quote))
      answer = kept(
        await post(aliceSpace, 'bob', 51, 'bob answers the quote', {
          reply: { root: p.quote, parent: p.quote },
        }),
      )
      aside = kept(
        await post(aliceSpace, 'bob', 52, 'bob quoting hal in reply', {
          reply: { root: p.a1, parent: p.a1 },
          embed: quoting(pub.hal.uri),
        }),
      )
      // Only a host that does not ask who may write would take these.
      kept(await engage('space_like', aliceSpace, 'hal', 52, p.quote))
      kept(await engage('space_repost', aliceSpace, 'hal', 52, p.quote))
    })

    afterAll(async () => {
      const uris = made.map((ref) => ref.uri)
      for (const table of [
        'space_like',
        'space_repost',
        'space_post',
        'space_record',
      ] as const) {
        await network.bsky.db.db
          .deleteFrom(table)
          .where('uri', 'in', uris)
          .execute()
      }
    })

    it('is shown to them, alone and without its counts.', async () => {
      const [whole] = await getPosts('bob', [p.quote.uri])
      expect(whole).toMatchObject({
        likeCount: 1,
        repostCount: 1,
        replyCount: 1,
      })
      expect(whole.viewer.limitedView).toBeUndefined()
      expect(whole.viewer.replyDisabled).toBeFalsy()

      const [view] = await getPosts('hal', [p.quote.uri])
      expect(view).toMatchObject({
        uri: p.quote.uri,
        author: { did: did.alice },
        record: { text: p.quote.text },
        likeCount: 0,
        repostCount: 0,
        replyCount: 0,
        viewer: { limitedView: true, replyDisabled: true },
        embed: { record: { uri: pub.hal.uri } },
      })
      expect([view.viewer.like, view.viewer.repost]).toEqual([
        undefined,
        undefined,
      ])
      const [inReply] = await getPosts('hal', [aside.uri])
      expect(inReply).toMatchObject({
        author: { did: did.bob },
        viewer: { limitedView: true },
      })
      expect(inReply.record.reply).toBeUndefined()
      const [asWritten] = await getPosts('bob', [aside.uri])
      expect(asWritten.record.reply.parent.uri).toBe(p.a1.uri)
      const alone = await thread('hal', aside.uri)
      expect(alone.status).toBe(200)
      expect(alone.body.thread.parent).toBeUndefined()
      for (const body of [
        JSON.stringify(alone.body),
        JSON.stringify((await threadV2('hal', aside.uri)).body),
      ]) {
        expect(body).toContain(aside.text)
        expect(body).not.toContain(p.a1.uri)
        expect(body).not.toContain(p.a1.text)
      }

      const one = await thread('hal', p.quote.uri)
      expect(one.status).toBe(200)
      expect(one.body.thread.post.uri).toBe(p.quote.uri)
      expect(one.body.thread.replies ?? []).toEqual([])
      const flat = JSON.stringify((await threadV2('hal', p.quote.uri)).body)
      expect(flat).toContain(p.quote.text)
      for (const body of [JSON.stringify(one.body), flat]) {
        expect(body).not.toContain(answer.text)
      }
      expect(await threadUris('hal', p.quote.uri)).toEqual([p.quote.uri])
      expect(await threadUris('bob', p.quote.uri)).toEqual([
        p.quote.uri,
        answer.uri,
      ])
    })

    it('is all they are shown.', async () => {
      expect(await getPosts('hal', [answer.uri, p.a1.uri])).toEqual([])
      expect(await threadUris('hal', answer.uri)).toEqual([])
      expect(await inRows('hal', p.quote, 'alice')).toEqual(unlisted)
      const seen = await seenOn('hal', p.quote, 'alice')
      expect([seen.timeline, seen.authorFeed]).toEqual([false, false])
      await both('likes', 'hal', p.quote.uri, [])
      await both('reposts', 'hal', p.quote.uri, [])
      expect(await getPosts('hal', [p.quote.uri], '0')).toEqual([])
      expect(await shown('carol', p.quote)).toBe(0)
    })

    it('is opened for them only where it is asked for by its address.', async () => {
      const { dataplane, hydrator } = network.bsky.ctx
      const found = async (includeQuoting: boolean) =>
        (
          await dataplane.getAudienceRecords({
            uris: [p.quote.uri],
            viewerDid: did.hal,
            includeQuoting,
          })
        ).records[0]
      expect((await found(false)).record?.cid).toBeFalsy()
      expect(await found(true)).toMatchObject({ limited: true })
      const answering = async (viewerDid: string) =>
        (
          await dataplane.getAudienceRecords({
            uris: [aside.uri],
            viewerDid,
            includeQuoting: true,
          })
        ).records[0].meta?.isReply
      expect([await answering(did.bob), await answering(did.hal)]).toEqual([
        true,
        false,
      ])

      const reads = async (audienceQuotes: boolean) => {
        const ctx = await hydrator.createContext({
          labelers: { dids: [], redact: new Set() },
          viewer: did.hal,
          audiences: true,
          audienceQuotes,
        })
        await ctx.audience?.load([p.quote.uri])
        return !!ctx.audience?.get(p.quote.uri)
      }
      expect([await reads(false), await reads(true)]).toEqual([false, true])
    })

    it('is not passed on by a repost made in public.', async () => {
      const db = network.bsky.db.db
      const passedOn = async (who: Name, post: Ref) =>
        feedUris(await timeline(who)).filter(
          (uri) => uri === `repost:${post.uri}`,
        ).length
      const before = [
        await passedOn('alice', p.a5),
        await passedOn('hal', p.quote),
      ]
      const uris: string[] = []
      for (const subject of [p.a5, p.quote]) {
        const uri = `at://${did.bob}/${REPOST}/${TID.nextStr()}`
        uris.push(uri)
        await db
          .insertInto('repost')
          .values({
            uri,
            cid: subject.cid,
            creator: did.bob,
            subject: subject.uri,
            subjectCid: subject.cid,
            via: null,
            viaCid: null,
            createdAt: at(56),
            indexedAt: at(56),
            takedownRef: null,
          })
          .execute()
        await db
          .insertInto('feed_item')
          .values({
            uri,
            cid: subject.cid,
            type: 'repost',
            postUri: subject.uri,
            originatorDid: did.bob,
            sortAt: at(56),
          })
          .execute()
      }
      try {
        const listed = await network.bsky.ctx.dataplane.getTimeline({
          actorDid: did.alice,
          limit: 100,
          includeAudiencePosts: true,
        })
        expect(listed.items.map((item) => item.repost)).toContain(uris[0])
        expect([
          await passedOn('alice', p.a5),
          await passedOn('hal', p.quote),
        ]).toEqual(before)
        expect(inSpaces(feedUris(await timeline('hal')))).toEqual([])
      } finally {
        await db.deleteFrom('feed_item').where('uri', 'in', uris).execute()
        await db.deleteFrom('repost').where('uri', 'in', uris).execute()
      }
    })

    it('does not bring what it answers along with a public reply.', () => {
      const { views } = network.bsky.ctx
      const answered = (root: string, parent: string) =>
        views.replyRef(
          pub.hal.uri as AtUriString,
          {
            posts: new HydrationMap([
              [
                pub.hal.uri as AtUriString,
                {
                  record: {
                    reply: { root: { uri: root }, parent: { uri: parent } },
                  },
                },
              ],
            ]),
          } as never,
        )
      expect(answered(pub.early.uri, pub.early.uri)).toBeDefined()
      expect(answered(p.a1.uri, pub.early.uri)).toBeUndefined()
      expect(answered(pub.early.uri, p.a1.uri)).toBeUndefined()

      const reply = pub.hal.uri as AtUriString
      const under = (parent: string) => {
        const answering = { root: { uri: parent }, parent: { uri: parent } }
        const state = {
          posts: new HydrationMap([[reply, { record: { reply: answering } }]]),
        } as never
        const above = (
          views as unknown as Record<string, (...args: unknown[]) => unknown>
        ).threadV2Parent.call(
          views,
          {
            childUri: reply,
            opDid: did.hal,
            rootUri: parent,
            above: 5,
            depth: -1,
          },
          state,
        )
        return [views.threadParent(reply, parent, state, 5), above]
      }
      expect(under(pub.early.uri)).toMatchObject([
        { notFound: true },
        { tree: { type: 'notFound' } },
      ])
      expect(under(p.a1.uri)).toEqual([undefined, undefined])
    })

    it('shows nothing that was counted of it in public.', async () => {
      const db = network.bsky.db.db
      const like = `at://${did.bob}/${LIKE}/${TID.nextStr()}`
      const ownLike = `at://${did.alice}/${LIKE}/${TID.nextStr()}`
      await db
        .insertInto('post_agg')
        .values({
          uri: p.quote.uri,
          likeCount: 7,
          replyCount: 7,
          repostCount: 7,
          quoteCount: 7,
          bookmarkCount: 7,
        })
        .execute()
      await db
        .insertInto('like')
        .values({
          uri: like,
          cid: p.quote.cid,
          creator: did.bob,
          subject: p.quote.uri,
          subjectCid: p.quote.cid,
          via: null,
          viaCid: null,
          createdAt: at(57),
          indexedAt: at(57),
          takedownRef: null,
          space_uri: null,
        })
        .execute()
      await db
        .insertInto('like')
        .values({
          uri: ownLike,
          cid: p.quote.cid,
          creator: did.alice,
          subject: p.quote.uri,
          subjectCid: p.quote.cid,
          via: null,
          viaCid: null,
          createdAt: at(57),
          indexedAt: at(57),
          takedownRef: null,
          space_uri: null,
        })
        .execute()
      try {
        const counts = (view: Body) => [
          view.likeCount,
          view.repostCount,
          view.replyCount,
          view.quoteCount,
          view.bookmarkCount,
        ]
        expect(counts((await getPosts('hal', [p.quote.uri]))[0])).toEqual([
          0, 0, 0, 0, 0,
        ])
        expect(counts((await getPosts('bob', [p.quote.uri]))[0])).toEqual([
          1, 1, 1, 0, 0,
        ])
        const asked = vi.spyOn(network.bsky.ctx.dataplane, 'getKnownLikers')
        try {
          for (const who of ['hal', 'eve'] as const) {
            const res = await threadV2(who, p.quote.uri)
            expect(res.status).toBe(200)
            expect(JSON.stringify(res.body)).not.toContain('knownLikers')
          }
          expect(
            asked.mock.calls.flatMap(([req]) => req.subjectUris ?? []),
          ).toEqual([])
          await threadV2('hal', pub.hal.uri)
          expect(
            asked.mock.calls.flatMap(([req]) => req.subjectUris ?? []),
          ).toContain(pub.hal.uri)
        } finally {
          asked.mockRestore()
        }
        for (const who of ['hal', 'bob'] as const) {
          const res = await thread(who, p.quote.uri)
          expect(res.body.thread.post.uri).toBe(p.quote.uri)
          expect(JSON.stringify(res.body)).not.toContain(ownLike)
        }
      } finally {
        await db.deleteFrom('post_agg').where('uri', '=', p.quote.uri).execute()
        await db
          .deleteFrom('like')
          .where('uri', 'in', [like, ownLike])
          .execute()
      }
    })

    it('is not shown as what they liked, reposted or kept in public.', async () => {
      const db = network.bsky.db.db
      const done = {
        cid: p.quote.cid,
        creator: did.hal,
        subject: p.quote.uri,
        subjectCid: p.quote.cid,
        via: null,
        viaCid: null,
        createdAt: at(57),
        indexedAt: at(57),
        takedownRef: null,
      }
      const like = `at://${did.hal}/${LIKE}/${TID.nextStr()}`
      const repost = `at://${did.hal}/${REPOST}/${TID.nextStr()}`
      const kept = { creator: did.hal, key: TID.nextStr() }
      await db
        .insertInto('like')
        .values({ ...done, uri: like, space_uri: null })
        .execute()
      await db
        .insertInto('repost')
        .values({ ...done, uri: repost })
        .execute()
      await db
        .insertInto('bookmark')
        .values({
          ...kept,
          subjectUri: p.quote.uri,
          subjectCid: p.quote.cid,
          indexedAt: at(57),
        })
        .execute()
      try {
        const [view] = await getPosts('hal', [p.quote.uri])
        expect(view.viewer).toMatchObject({ limitedView: true })
        expect([
          view.viewer.like,
          view.viewer.repost,
          view.viewer.bookmarked,
        ]).toEqual([undefined, undefined, false])
      } finally {
        await db.deleteFrom('like').where('uri', '=', like).execute()
        await db.deleteFrom('repost').where('uri', '=', repost).execute()
        await db.deleteFrom('bookmark').where('key', '=', kept.key).execute()
      }
    })

    it('is shown without what they once wrote under it themselves.', async () => {
      const own = kept(
        await post(aliceSpace, 'hal', 58, 'hal answered while a mutual', {
          reply: { root: p.quote, parent: p.quote },
        }),
      )
      expect((await getPosts('hal', [own.uri])).length).toBe(1)
      expect(await threadUris('hal', p.quote.uri)).toEqual([p.quote.uri])
      expect(await threadUris('bob', p.quote.uri)).toEqual([
        p.quote.uri,
        answer.uri,
      ])
    })

    it('stays open to them once they have taken their post out of it.', async () => {
      const db = network.bsky.db.db
      await db
        .insertInto('detached_quote')
        .values({
          postUri: p.quote.uri,
          quoteUri: pub.hal.uri,
          did: did.hal,
          createdAt: new Date().toISOString(),
        })
        .execute()
      try {
        const [view] = await getPosts('hal', [p.quote.uri])
        expect(view.viewer.limitedView).toBe(true)
        expect(view.embed.record).toMatchObject({ detached: true })
      } finally {
        await db
          .deleteFrom('detached_quote')
          .where('postUri', '=', p.quote.uri)
          .execute()
      }
    })

    it('is kept from them by a block either way.', async () => {
      const db = network.bsky.db.db
      for (const [by, whom, quote] of [
        ['hal', 'alice', p.quote],
        ['alice', 'hal', p.quote],
        ['hal', 'bob', aside],
        ['bob', 'hal', aside],
        ['hal', 'alice', aside],
        ['alice', 'hal', aside],
      ] as const) {
        const uri = `at://${did[by]}/app.bsky.graph.block/${TID.nextStr()}`
        await db
          .insertInto('actor_block')
          .values({
            uri,
            cid: p.quote.cid,
            creator: did[by],
            subjectDid: did[whom],
            createdAt: at(52),
            indexedAt: at(52),
            takedownRef: null,
          })
          .execute()
        try {
          expect(await shown('hal', quote), `${by} blocks ${whom}`).toBe(0)
          expect(await threadUris('hal', quote.uri), by).toEqual([])
        } finally {
          await db.deleteFrom('actor_block').where('uri', '=', uri).execute()
        }
      }
      expect(await shown('hal', p.quote)).toBe(1)
      expect(await shown('hal', aside)).toBe(1)
    })

    it('is kept from them while it is taken down or an account is not active.', async () => {
      for (const uri of [p.quote.uri, aliceSpace]) {
        await takedown(uri, async () => {
          expect(await shown('hal', p.quote), uri).toBe(0)
          expect(await threadUris('hal', p.quote.uri), uri).toEqual([])
        })
      }
      for (const [who, values] of [
        ['hal', { upstreamStatus: 'deactivated' }],
        ['alice', { upstreamStatus: 'suspended' }],
        ['alice', { takedownRef: 'TEST' }],
      ] as const) {
        await setActor(who, values)
        try {
          expect(await shown('hal', p.quote), who).toBe(0)
        } finally {
          await setActor(who, { upstreamStatus: null, takedownRef: null })
        }
      }
      expect(await shown('hal', p.quote)).toBe(1)
    })

    it('is not shown to them when its writer may not write there.', async () => {
      const stray = kept(
        await post(aliceSpace, 'carol', 53, 'carol quoting hal', {
          embed: quoting(pub.hal.uri),
        }),
      )
      expect(await shown('hal', stray)).toBe(0)
      expect(await threadUris('hal', stray.uri)).toEqual([])
      const [own] = await getPosts('carol', [stray.uri])
      expect(own.viewer.limitedView).toBeUndefined()
    })

    it('is not shown to one whose address only begins the same.', async () => {
      const other = pub.hal.uri.replace(did.hal, `${did.hal}x`)
      const near = kept(
        await post(aliceSpace, 'alice', 54, 'alice quoting x', {
          embed: quoting(other),
        }),
      )
      expect(await shown('hal', near)).toBe(0)
      expect(await threadUris('hal', near.uri)).toEqual([])
      expect(await shown('bob', near)).toBe(1)
    })

    it('is not shown to one whose list or feed it shows.', async () => {
      const list = pub.hal.uri.replace(POST, 'app.bsky.graph.list')
      const showing = kept(
        await post(aliceSpace, 'alice', 54, 'alice showing a list', {
          embed: quoting(list),
        }),
      )
      expect(await shown('hal', showing)).toBe(0)
      expect(await threadUris('hal', showing.uri)).toEqual([])
    })

    it('is not a like or a repost of the one who quotes.', async () => {
      const like = kept(
        await putRecord(aliceSpace, 'alice', LIKE, {
          subject: { uri: pub.hal.uri, cid: pub.hal.cid },
          createdAt: at(55),
        }),
      )
      expect(
        await network.bsky.ctx.dataplane.getAudienceRecords({
          uris: [like.uri, p.quote.uri],
          viewerDid: did.hal,
          includeQuoting: true,
        }),
      ).toMatchObject({
        records: [{ limited: false }, { limited: true, likes: 0, replies: 0 }],
      })
    })
  })

  describe('what someone is told of', () => {
    const made: Ref[] = []
    const sent: number[] = []
    let via: Ref
    let strayLike: Ref
    let crossing: Ref
    let unlisted: Ref
    let setting: Ref
    const kept = <T extends Ref>(ref: T) => {
      made.push(ref)
      return ref
    }
    const tell = async (
      who: Name,
      by: Name,
      reason: string,
      record: Ref,
      subject?: string,
    ) => {
      const { id } = await network.bsky.db.db
        .insertInto('notification')
        .values({
          did: did[who],
          author: did[by],
          recordUri: record.uri,
          recordCid: record.cid,
          reason: reason as never,
          reasonSubject: subject ?? null,
          sortAt: at(53 + sent.length / 10),
        })
        .returning('id')
        .executeTakeFirstOrThrow()
      sent.push(id)
    }
    const list = async (
      who: Name,
      optIn: string | null = '1',
      nsid = NOTIFS,
    ) => {
      const res = await call(who, nsid, { limit: 100, ...opted(optIn) })
      expect(res.status).toBe(200)
      return res.body.notifications as Body[]
    }
    const heard = async (
      who: Name,
      optIn: string | null = '1',
      nsid = NOTIFS,
    ) => inSpaces((await list(who, optIn, nsid)).map((one) => one.uri)).sort()
    const grouped = async (
      who: Name,
      optIn: string | null = '1',
      nsid = GROUPED,
    ) => {
      const res = await call(who, nsid, { limit: 50, ...opted(optIn) })
      expect(res.status).toBe(200)
      return JSON.stringify(res.body)
    }
    const unread = async (who: Name, optIn: string | null, nsid = UNREAD) => {
      const res = await call(who, nsid, opted(optIn))
      expect(res.status).toBe(200)
      return res.body.count as number
    }
    // How many more are unread for asking.
    const counted = async (who: Name, nsid = UNREAD) =>
      (await unread(who, '1', nsid)) - (await unread(who, null, nsid))
    const forAlice = () => [p.b1.uri, bobLike.uri, bobRepost.uri].sort()

    beforeAll(async () => {
      via = kept(await engage('space_like', aliceSpace, 'gina', 52.2, p.a1))
      const stray = kept(
        await engage('space_repost', aliceSpace, 'bob', 52.4, p.g1),
      )
      strayLike = kept(
        await engage('space_like', aliceSpace, 'eve', 52.6, p.g1),
      )
      crossing = {
        uri: `at://${did.bob}/${LIKE}/${TID.nextStr()}`,
        cid: bobLike.cid,
      }
      await tell('alice', 'bob', 'reply', p.b1, p.a1.uri)
      await tell('alice', 'bob', 'like', bobLike, p.a1.uri)
      await tell('alice', 'bob', 'repost', bobRepost, p.a1.uri)
      await tell('alice', 'bob', 'like', crossing, p.a1.uri)
      await tell('bob', 'eve', 'reply', p.e1, p.b1.uri)
      await tell('bob', 'gina', 'like-via-repost', via, bobRepost.uri)
      await tell('bob', 'eve', 'like-via-repost', strayLike, stray.uri)
      await tell('hal', 'alice', 'quote', p.quote, pub.hal.uri)
      await tell('hal', 'alice', 'mention', p.quote)
      await tell('carol', 'alice', 'mention', p.a1)
      await tell('dan', 'alice', 'mention', p.a1)
      // What an indexer stored of a post it did not take as one.
      unlisted = kept(
        await putRecord(aliceSpace, 'bob', POST, {
          text: 'bob outside any thread',
          createdAt: at(52.8),
        }),
      )
      setting = kept(await putRecord(aliceSpace, 'bob', `${TYPE}.apps`, {}))
      await tell('alice', 'bob', 'mention', unlisted)
      await tell('alice', 'bob', 'mention', setting)
    })

    afterAll(async () => {
      const db = network.bsky.db.db
      await db.deleteFrom('notification').where('id', 'in', sent).execute()
      const uris = made.map((ref) => ref.uri)
      for (const table of ['space_like', 'space_repost', 'space_record']) {
        await db
          .deleteFrom(table as 'space_record')
          .where('uri', 'in', uris)
          .execute()
      }
    })

    it('is what was written under their post and done with it.', async () => {
      for (const nsid of [NOTIFS, OUR_NOTIFS]) {
        expect(await heard('alice', '1', nsid)).toEqual(forAlice())
      }
      const told = await list('alice')
      expect(told.find((one) => one.uri === p.b1.uri)).toMatchObject({
        reason: 'reply',
        reasonSubject: p.a1.uri,
        author: { did: did.bob },
        record: { text: p.b1.text },
      })
      expect(told.find((one) => one.uri === bobLike.uri)).toMatchObject({
        reason: 'like',
        author: { did: did.bob },
        record: { subject: { uri: p.a1.uri } },
      })
    })

    it('is found when asked for by its reason.', async () => {
      const asked = async (who: Name, optIn: string | null) => {
        const res = await call(who, NOTIFS, {
          limit: 100,
          reasons: ['reply'],
          ...opted(optIn),
        })
        expect(res.status).toBe(200)
        return inSpaces(
          (res.body.notifications as Body[]).map((one) => one.uri),
        )
      }
      expect(await asked('alice', '1')).toEqual([p.b1.uri])
      expect(await asked('alice', null)).toEqual([])
      expect(await asked('bob', '1')).toEqual([p.e1.uri])
      expect(await asked('carol', '1')).toEqual([])
    })

    it('names the one who wrote it, not the one whose space it is.', async () => {
      const told = await list('bob')
      expect(told.find((one) => one.uri === p.e1.uri)?.author.did).toBe(did.eve)
    })

    it('reaches someone whose public post it quotes.', async () => {
      for (const nsid of [NOTIFS, OUR_NOTIFS]) {
        expect(await heard('hal', '1', nsid)).toEqual([p.quote.uri])
      }
      expect(
        (await list('hal')).find((one) => one.uri === p.quote.uri),
      ).toMatchObject({
        reason: 'quote',
        reasonSubject: pub.hal.uri,
        author: { did: did.alice },
        record: { text: p.quote.text },
      })
      expect(await counted('hal')).toBe(1)
      for (const nsid of [GROUPED, OUR_GROUPED]) {
        const body = await grouped('hal', '1', nsid)
        expect(body).toContain(p.quote.uri)
        expect(body).toContain(p.quote.text)
      }
    })

    it('reaches them as a quote and as nothing else.', async () => {
      const told = (await list('hal')).filter((one) => one.uri === p.quote.uri)
      expect(told.map((one) => one.reason)).toEqual(['quote'])
    })

    it('is nothing of what they may not open.', async () => {
      const { dataplane } = network.bsky.ctx
      for (const who of ['carol', 'dan'] as const) {
        for (const nsid of [NOTIFS, OUR_NOTIFS]) {
          expect(await heard(who, '1', nsid)).toEqual([])
        }
        for (const nsid of [GROUPED, OUR_GROUPED]) {
          expect(await grouped(who, '1', nsid)).not.toContain('at:space/')
        }
        for (const nsid of [UNREAD, OUR_UNREAD]) {
          expect(await counted(who, nsid)).toBe(0)
        }
        const asked = {
          actorDid: did[who],
          limit: 100,
          includeAudienceNotifications: true,
        }
        expect(
          JSON.stringify([
            await dataplane.getNotifications(asked),
            await dataplane.getNotificationsV2(asked),
          ]),
        ).not.toContain('at:space/')
      }
    })

    it('includes a like that came by a repost only when what was reposted may be opened.', async () => {
      expect(await heard('bob')).toEqual([p.e1.uri, via.uri].sort())
      expect(await heard('bob')).not.toContain(strayLike.uri)
      expect(await counted('bob')).toBe(2)
    })

    it('never has what is public be about a post in a space.', async () => {
      const { dataplane } = network.bsky.ctx
      const stored = await network.bsky.db.db
        .selectFrom('notification')
        .select('id')
        .where('recordUri', '=', crossing.uri)
        .execute()
      expect(stored).toHaveLength(1)
      const asked = {
        actorDid: did.alice,
        limit: 100,
        includeAudienceNotifications: true,
      }
      for (const found of [
        await dataplane.getNotifications(asked),
        await dataplane.getNotificationsV2(asked),
      ]) {
        const uris = found.notifications.map((one) => one.uri)
        expect(uris).toContain(p.b1.uri)
        expect(uris).not.toContain(crossing.uri)
      }
      expect((await list('alice')).map((one) => one.uri)).not.toContain(
        crossing.uri,
      )
    })

    it('is only of a post, a like or a repost that was taken as one.', async () => {
      const { dataplane } = network.bsky.ctx
      const asked = {
        actorDid: did.alice,
        limit: 100,
        includeAudienceNotifications: true,
      }
      const found = [
        ...(await dataplane.getNotifications(asked)).notifications,
        ...(await dataplane.getNotificationsV2(asked)).notifications,
      ].map((one) => one.uri)
      expect(found).toContain(bobLike.uri)
      expect(found).not.toContain(unlisted.uri)
      expect(found).not.toContain(setting.uri)
    })

    it('leaves out what is taken down, and what is about it.', async () => {
      await takedown(p.b1.uri, async () => {
        expect(await heard('alice')).toEqual(
          [bobLike.uri, bobRepost.uri].sort(),
        )
        expect(await counted('alice')).toBe(2)
      })
      await takedown(p.a1.uri, async () => {
        expect(await heard('alice')).toEqual([])
        expect(await heard('bob')).toEqual([p.e1.uri])
        expect(await counted('alice')).toBe(0)
      })
      await takedown(aliceSpace, async () => {
        for (const who of ['alice', 'bob', 'hal'] as const) {
          expect(await heard(who)).toEqual([])
          expect(await counted(who)).toBe(0)
        }
      })
    })

    it('leaves out what a label takes down, and shows a label on the rest.', async () => {
      await labelled('moderation', p.b1, '!takedown', async () => {
        expect(await heard('alice')).toEqual(
          [bobLike.uri, bobRepost.uri].sort(),
        )
        expect(await counted('alice')).toBe(2)
      })
      expect(await heard('bob')).toContain(p.e1.uri)
      await labelled('alice', p.e1, '!takedown', async () => {
        expect(await heard('bob')).not.toContain(p.e1.uri)
        expect(await heard('alice')).toEqual(forAlice())
      })
      await labelled('alice', p.b1, 'off-topic', async () => {
        const told = await list('alice')
        expect(told.find((one) => one.uri === p.b1.uri)?.labels).toEqual([
          {
            src: did.alice,
            uri: p.b1.uri,
            cid: p.b1.cid,
            val: 'off-topic',
            cts: at(50),
          },
        ])
      })
    })

    it('counts toward what is unread.', async () => {
      for (const nsid of [UNREAD, OUR_UNREAD]) {
        expect(await counted('alice', nsid)).toBe(3)
      }
      const { dataplane } = network.bsky.ctx
      const count = async (includeAudienceNotifications: boolean) =>
        (
          await dataplane.getUnreadNotificationCount({
            actorDid: did.alice,
            includeAudienceNotifications,
          })
        ).count
      expect((await count(true)) - (await count(false))).toBe(3)
    })

    it('is grouped with the rest.', async () => {
      for (const nsid of [GROUPED, OUR_GROUPED]) {
        const body = await grouped('alice', '1', nsid)
        expect(body).toContain(p.b1.uri)
        expect(body).toContain(p.b1.text)
        const kinds = (JSON.parse(body).groups as Body[]).map(
          (group) => group.kind,
        )
        for (const type of ['#likeGroup', '#repostGroup']) {
          expect(kinds).toContainEqual(
            expect.objectContaining({
              $type: expect.stringContaining(type),
              post: p.a1.uri,
              items: [expect.objectContaining({ actor: did.bob })],
            }),
          )
        }
        expect(body).not.toContain(crossing.uri)
        expect(await grouped('alice', null, nsid)).not.toContain('at:space/')
        expect(await grouped('alice', 'true', nsid)).not.toContain('at:space/')
      }
    })

    it('is left out for whoever does not ask.', async () => {
      const { dataplane } = network.bsky.ctx
      const outside = (told: Body[]) =>
        told.map((one) => one.uri).filter((uri) => !uri.includes('at:space/'))
      for (const nsid of [NOTIFS, OUR_NOTIFS]) {
        const unasked = await list('alice', null, nsid)
        expect(unasked.length).toBeGreaterThan(0)
        expect(inSpaces(unasked.map((one) => one.uri))).toEqual([])
        expect(outside(await list('alice', '1', nsid))).toEqual(
          unasked.map((one) => one.uri),
        )
        expect(await heard('alice', 'true', nsid)).toEqual([])
      }
      const asked = { actorDid: did.alice, limit: 100 }
      expect(
        JSON.stringify([
          await dataplane.getNotifications(asked),
          await dataplane.getNotificationsV2(asked),
        ]),
      ).not.toContain('at:space/')
    })

    it('is left out for the operator password and while audiences are off.', async () => {
      actingAs = true
      try {
        expect(await heard('alice')).toEqual([])
        expect(await grouped('alice')).not.toContain('at:space/')
        expect(await counted('alice')).toBe(0)
      } finally {
        actingAs = false
      }
      delete process.env.BSKY_AUDIENCE_ENABLED
      try {
        for (const nsid of [NOTIFS, OUR_NOTIFS]) {
          expect(await heard('alice', '1', nsid)).toEqual([])
        }
        for (const nsid of [GROUPED, OUR_GROUPED]) {
          expect(await grouped('alice', '1', nsid)).not.toContain('at:space/')
        }
        for (const nsid of [UNREAD, OUR_UNREAD]) {
          expect(await counted('alice', nsid)).toBe(0)
        }
      } finally {
        process.env.BSKY_AUDIENCE_ENABLED = 'true'
      }
    })
  })

  describe('someone who is not a mutual', () => {
    it('gets it on no route.', async () => {
      for (const who of ['carol', 'dan', 'hal', null] as const) {
        expect(await seenOn(who, p.a1, 'alice'), String(who)).toEqual(nowhere)
        expect(await seenOn(who, p.b1, 'bob'), String(who)).toEqual(nowhere)
      }
      for (const who of ['carol', 'dan', 'hal'] as const) {
        expect(await inRows(who, p.a1, 'alice'), who).toEqual(unlisted)
        expect(await inRows(who, p.a1, 'bob'), who).toEqual(unlisted)
        expect(await inRows(who, p.b1, 'bob'), who).toEqual(unlisted)
        expect(await threadUris(who, p.a1.uri), who).toEqual([])
        expect(await threadUris(who, p.b1.uri), who).toEqual([])
      }
    })

    it('gets the answer a missing post gets.', async () => {
      const missing = `${aliceSpace}/${did.alice}/${POST}/${TID.nextStr()}`
      const same = (res: { status: number; body: Body }, uri: string) => ({
        status: res.status,
        body: JSON.stringify(res.body).replaceAll(uri, 'URI'),
      })
      for (const who of ['carol', 'dan', null] as const) {
        expect(await getPosts(who, [p.a1.uri])).toEqual([])
        expect(same(await thread(who, p.a1.uri), p.a1.uri)).toEqual(
          same(await thread(who, missing), missing),
        )
        expect(same(await threadV2(who, p.a1.uri), p.a1.uri)).toEqual(
          same(await threadV2(who, missing), missing),
        )
      }
      expect((await thread('carol', p.a1.uri)).status).toBe(400)
      expect((await thread('carol', p.a1.uri)).body.error).toBe('NotFound')
    })

    it('gets no reposts of it either.', async () => {
      const feed = feedUris(
        await authorFeed('carol', 'bob', { filter: 'posts_with_replies' }),
      )
      expect(inSpaces(feed)).toEqual([])
      expect(inSpaces(feedUris(await timeline('carol')))).toEqual([])
      expect(feedUris(await timeline('carol'))).toEqual([
        pub.late.uri,
        pub.middle.uri,
        pub.early.uri,
      ])
    })

    it('is not counted.', async () => {
      await engage('space_like', aliceSpace, 'carol', 36, p.a5)
      await engage('space_repost', aliceSpace, 'dan', 37, p.a5)
      await post(aliceSpace, 'hal', 38, 'hal answers uninvited', {
        reply: { root: p.a5, parent: p.a5 },
      })
      await engage('space_like', ginaSpace, 'gina', 38.2, p.a5)
      await engage('space_repost', ginaSpace, 'gina', 38.4, p.a5)
      await post(ginaSpace, 'gina', 38.6, 'gina answers from her own space', {
        reply: { root: p.a5, parent: p.a5 },
      })
      expect(await getPost('bob', p.a5.uri)).toMatchObject({
        replyCount: 0,
        likeCount: 0,
        repostCount: 0,
      })
      expect((await getPost('gina', p.a5.uri))?.viewer).not.toHaveProperty(
        'like',
      )
      expect((await getPost('gina', p.a5.uri))?.viewer).not.toHaveProperty(
        'repost',
      )
      expect((await thread('bob', p.a5.uri)).body.thread.replies).toEqual([])
      for (const who of ['bob', 'alice', 'gina'] as const) {
        await both('likes', who, p.a5.uri, [])
        await both('reposts', who, p.a5.uri, [])
      }
      expect(inSpaces(feedUris(await timeline('alice')))).not.toContain(
        `repost:${p.a5.uri}`,
      )
    })
  })

  describe('a repost of a post in another space', () => {
    it('is not listed.', async () => {
      await engage('space_repost', aliceSpace, 'eve', 38.8, p.g1)
      const reposted = (items: { uri: string; repost: string }[]) =>
        items.filter((item) => item.repost).map((item) => item.uri)
      const forAlice = await rows('alice', 'eve')
      expect(reposted(forAlice.timeline)).not.toContain(p.g1.uri)
      expect(reposted(forAlice.authorFeed)).not.toContain(p.g1.uri)
      expect(reposted(forAlice.timeline)).toContain(p.a1.uri)
    })
  })

  describe('without asking for audiences', () => {
    it('a mutual gets it on no route.', async () => {
      expect(await seenOn('bob', p.a1, 'alice', null)).toEqual(nowhere)
      expect(await seenOn('bob', p.a1, 'alice', 'true')).toEqual(nowhere)
      expect(await seenOn('alice', p.a1, 'alice', null)).toEqual(nowhere)
    })

    it('the data plane lists none.', async () => {
      const dataplane = network.bsky.ctx.dataplane
      const timelineRes = await dataplane.getTimeline({
        actorDid: did.bob,
        limit: 100,
      })
      const authorRes = await dataplane.getAuthorFeed({
        actorDid: did.alice,
        limit: 100,
      })
      const uris = [...timelineRes.items, ...authorRes.items].flatMap(
        (item) => [item.uri, item.repost],
      )
      expect(inSpaces(uris)).toEqual([])
      expect(uris).toContain(pub.late.uri)
    })

    it('Following is what it was.', async () => {
      expect(feedUris(await timeline('bob', {}, null))).toEqual([
        pub.quoting.uri,
        pub.late.uri,
        pub.middle.uri,
        pub.early.uri,
        pub.hal.uri,
      ])
    })

    it('nobody gets it by naming a mutual with the operator password.', async () => {
      actingAs = true
      try {
        expect(feedUris(await timeline('bob'))).toEqual([
          pub.quoting.uri,
          pub.late.uri,
          pub.middle.uri,
          pub.early.uri,
          pub.hal.uri,
        ])
        expect(await seenOn('bob', p.a1, 'alice')).toEqual(nowhere)
        expect(await seenOn('alice', p.a1, 'alice')).toEqual(nowhere)
      } finally {
        actingAs = false
      }
    })

    it('nobody gets it while audiences are switched off.', async () => {
      delete process.env.BSKY_AUDIENCE_ENABLED
      try {
        expect(await seenOn('bob', p.a1, 'alice')).toEqual(nowhere)
        expect(await seenOn('alice', p.a1, 'alice')).toEqual(nowhere)
      } finally {
        process.env.BSKY_AUDIENCE_ENABLED = 'true'
      }
    })
  })

  describe('the author', () => {
    it('sees their own posts and the replies to them.', async () => {
      expect(await seenOn('alice', p.a1, 'alice')).toEqual(everywhere())
      expect(await seenOn('alice', p.b1, 'bob')).toEqual(everywhere())
    })

    it('sees a space they are a mutual of, and no other.', async () => {
      expect(await seenOn('alice', p.g1, 'gina')).toEqual(everywhere())
      expect(await seenOn('gina', p.g1, 'gina')).toEqual(everywhere())
      expect(await seenOn('bob', p.g1, 'gina')).toEqual(nowhere)
    })
  })

  describe('a space this service was never told about', () => {
    it('is read by nobody but the writer of each record.', async () => {
      expect(await getPosts('bob', [p.loose.uri])).toEqual([])
      expect(await seenOn('bob', p.loose, 'hal')).toEqual(nowhere)
      expect(await seenOn('hal', p.loose, 'hal')).toEqual(nowhere)
      expect(await inRows('bob', p.loose, 'hal')).toEqual(unlisted)
      expect(await inRows('hal', p.loose, 'hal')).toEqual(unlisted)
      expect(await threadUris('hal', p.loose.uri)).toEqual([])
      await engage('space_like', looseSpace, 'hal', 29, p.loose)
      await both('likes', 'hal', p.loose.uri, [])
    })
  })

  describe('what this service refuses to show', () => {
    it('hides a post taken down, from its author too.', async () => {
      await takedown(p.a5.uri, async () => {
        for (const who of ['bob', 'alice'] as const) {
          expect(await seenOn(who, p.a5, 'alice')).toEqual(nowhere)
          expect(await seenOn(who, p.a1, 'alice')).toEqual(everywhere())
          expect(await inRows(who, p.a5, 'alice')).toEqual(unlisted)
          expect(await threadUris(who, p.a5.uri)).toEqual([])
        }
      })
      expect(await seenOn('bob', p.a5, 'alice')).toEqual(everywhere())
    })

    it('hides a reply taken down, and stops counting it.', async () => {
      await takedown(p.b1.uri, async () => {
        const res = await thread('eve', p.a1.uri)
        expect(
          res.body.thread.replies.map((reply: Body) => reply.post.uri),
        ).toEqual([p.f1.uri])
        expect(res.body.thread.post.replyCount).toBe(1)
        expect(await seenOn('bob', p.b1, 'bob')).toEqual(nowhere)
        expect(await inRows('alice', p.b1, 'bob')).toEqual(unlisted)
        expect((await threadUris('eve', p.a1.uri)).sort()).toEqual(
          [p.a1.uri, p.f1.uri, p.b2.uri].sort(),
        )
        expect(await threadUris('eve', p.e1.uri)).toEqual([p.e1.uri])
      })
    })

    it('stops counting a like taken down.', async () => {
      await takedown(bobLike.uri, async () => {
        expect((await getPost('eve', p.a1.uri))?.likeCount).toBe(2)
        const forBob = await getPost('bob', p.a1.uri)
        expect(forBob?.likeCount).toBe(2)
        expect(forBob?.viewer).not.toHaveProperty('like')
        expect(forBob?.viewer.repost).toBe(bobRepost.uri)
        await both('likes', 'eve', p.a1.uri, ['frank', 'eve'])
        await both('likes', 'bob', p.a1.uri, ['frank', 'eve'])
      })
      await both('likes', 'eve', p.a1.uri, ['frank', 'eve', 'bob'])
      expect((await getPost('bob', p.a1.uri))?.viewer.like).toBe(bobLike.uri)
    })

    it('hides a repost taken down, and stops counting it.', async () => {
      const reposts = async () => {
        const listed = await rows('alice', 'bob')
        return [...listed.timeline, ...listed.authorFeed].map(
          (item) => item.repost,
        )
      }
      expect(await reposts()).toContain(bobRepost.uri)
      await takedown(bobRepost.uri, async () => {
        expect(await reposts()).not.toContain(bobRepost.uri)
        const forBob = await getPost('bob', p.a1.uri)
        expect(forBob?.repostCount).toBe(1)
        expect(forBob?.viewer).not.toHaveProperty('repost')
        await both('reposts', 'eve', p.a1.uri, ['frank'])
        const feed = await timeline('alice')
        expect(
          (feed.feed as Body[])
            .filter((item) => item.reason && item.post.uri === p.a1.uri)
            .map((item) => item.reason.by.did),
        ).toEqual([did.frank])
      })
    })

    it('hides a reposted post taken down, repost included.', async () => {
      await takedown(p.a1.uri, async () => {
        expect(inSpaces(feedUris(await timeline('alice')))).not.toContain(
          `repost:${p.a1.uri}`,
        )
        expect(
          inSpaces(
            feedUris(
              await authorFeed('alice', 'bob', {
                filter: 'posts_with_replies',
              }),
            ),
          ),
        ).toEqual([`repost:${p.f1.uri}`, p.b2.uri, p.b1.uri])
        expect(await inRows('alice', p.a1, 'bob')).toEqual(unlisted)
        expect(await inRows('bob', p.a1, 'bob')).toEqual(unlisted)
        await both('likes', 'bob', p.a1.uri, [])
        await both('reposts', 'alice', p.a1.uri, [])
      })
      expect(await inRows('alice', p.a1, 'bob')).toEqual(listed)
    })

    it('hides a whole space taken down.', async () => {
      await engage('space_like', ginaSpace, 'alice', 41, p.g1)
      await both('likes', 'gina', p.g1.uri, ['alice'])
      await takedown(ginaSpace, async () => {
        await both('likes', 'gina', p.g1.uri, [])
        await both('likes', 'alice', p.g1.uri, [])
        expect(await seenOn('alice', p.g1, 'gina')).toEqual(nowhere)
        expect(await seenOn('gina', p.g1, 'gina')).toEqual(nowhere)
        expect(await seenOn('bob', p.a1, 'alice')).toEqual(everywhere())
        expect(await inRows('alice', p.g1, 'gina')).toEqual(unlisted)
        expect(await inRows('gina', p.g1, 'gina')).toEqual(unlisted)
        expect(await threadUris('gina', p.g1.uri)).toEqual([])
        await both('reposts', 'alice', p.g1.uri, [])
      })
      // A repost made in another space is not a repost of it.
      await both('reposts', 'alice', p.g1.uri, [])
      expect(await seenOn('alice', p.g1, 'gina')).toEqual(everywhere())
    })
  })

  describe('a label', () => {
    const labelsOn = async (who: Name, post: Ref, chosen?: Name) => {
      labelers = did[chosen ?? 'hal']
      try {
        const found = await getPost(who, post.uri)
        return (found?.labels as Body[]).map((one) => `${one.src} ${one.val}`)
      } finally {
        labelers = undefined
      }
    }
    const moderationOpens = async (uri: string) => {
      const url = new URL(`/xrpc/${GET_POSTS}`, network.bsky.url)
      url.searchParams.append('uris', uri)
      const { headers } = await network.ozone.ctx.appviewAuth(GET_POSTS)
      const res = await fetch(url, { headers })
      return ((await res.json()).posts as Body[]).map((one) => one.uri)
    }

    it('is shown to a reader who takes its labeler, and to all when the owner wrote it.', async () => {
      await labelled('eve', p.b1, 'rude', async () => {
        expect(await labelsOn('bob', p.b1)).toEqual([])
        expect(await labelsOn('bob', p.b1, 'eve')).toEqual([`${did.eve} rude`])
        expect(await labelsOn('bob', p.a1, 'eve')).toEqual([])
      })
      await labelled('alice', p.b1, 'off-topic', async () => {
        expect(await labelsOn('bob', p.b1)).toEqual([`${did.alice} off-topic`])
        expect((await getPost('eve', p.b1.uri))?.labels).toEqual([
          {
            src: did.alice,
            uri: p.b1.uri,
            cid: p.b1.cid,
            val: 'off-topic',
            cts: at(50),
          },
        ])
        const res = await thread('eve', p.a1.uri)
        const reply = (res.body.thread.replies as Body[]).find(
          (one) => one.post.uri === p.b1.uri,
        )
        expect(reply?.post.labels).toMatchObject([{ val: 'off-topic' }])
      })
      // Who owns another space is nobody here.
      await labelled('gina', p.b1, 'mine', async () => {
        expect(await labelsOn('bob', p.b1)).toEqual([])
      })
    })

    it('is not shown once it has run out, or on another version of the post.', async () => {
      const ofAlice = (val: string) => [`${did.alice} ${val}`]
      await labelled(
        'alice',
        p.b1,
        'old',
        async () => expect(await labelsOn('bob', p.b1)).toEqual([]),
        { exp: at(59) },
      )
      await labelled(
        'alice',
        p.b1,
        'soon',
        async () => {
          expect((await getPost('bob', p.b1.uri))?.labels).toEqual([
            {
              src: did.alice,
              uri: p.b1.uri,
              cid: p.b1.cid,
              val: 'soon',
              cts: at(50),
              exp: at(120),
            },
          ])
        },
        { exp: at(120) },
      )
      await labelled(
        'alice',
        p.b1,
        'other',
        async () => expect(await labelsOn('bob', p.b1)).toEqual([]),
        { cid: p.a5.cid },
      )
      await labelled(
        'alice',
        p.b1,
        'any',
        async () => {
          expect(await labelsOn('bob', p.b1)).toEqual(ofAlice('any'))
          expect(
            (await getPost('bob', p.b1.uri))?.labels[0],
          ).not.toHaveProperty('cid')
        },
        { cid: null },
      )
      await labelled(
        'alice',
        p.b1,
        'elsewhere',
        async () => expect(await labelsOn('bob', p.b1)).toEqual([]),
        { space: ginaSpace },
      )
    })

    it('is not shown when it is not written as a label is.', async () => {
      const unshown = async () =>
        expect(await labelsOn('bob', p.b1)).toEqual([])
      await labelled('alice', p.b1, 'x'.repeat(129), async () => {
        await unshown()
        // Nor is it carried as far as where it would be read.
        const held = await network.bsky.ctx.dataplane.getAudienceRecords({
          uris: [p.b1.uri],
          viewerDid: did.bob,
        })
        expect(held.records[0].record?.cid).toBe(p.b1.cid)
        expect(held.records[0].labels).toEqual([])
      })
      await labelled('alice', p.b1, 'when', unshown, { cts: 'zzzz' })
      await labelled('alice', p.b1, 'when', unshown, {
        cts: '2026-12-16T12:00:00+01:00',
      })
      await labelled('alice', p.b1, 'until', unshown, { exp: 'zzzz' })
      await labelled('alice', p.b1, 'until', unshown, {
        exp: '2099-01-01T00:00:00+01:00',
      })
      await labelled('alice', p.b1, 'x'.repeat(128), async () =>
        expect(await labelsOn('bob', p.b1)).toHaveLength(1),
      )
      // Nor does one that is not stand in for one that is.
      await labelled(
        'alice',
        p.b1,
        'twice',
        () =>
          labelled(
            'alice',
            p.b1,
            'twice',
            async () =>
              expect((await getPost('bob', p.b1.uri))?.labels).toMatchObject([
                { val: 'twice', cts: at(50) },
              ]),
            { cts: 'zzzz' },
          ),
        { cts: at(50) },
      )
    })

    it('is read by nobody while no moderation account is named.', async () => {
      const named = process.env.MOD_SERVICE_DID
      delete process.env.MOD_SERVICE_DID
      try {
        for (const who of ['bob', 'alice'] as const) {
          expect(await seenOn(who, p.a1, 'alice')).toEqual(nowhere)
        }
        // What is public is still read, by one who asks for spaces too.
        const withSpaces = feedUris(await timeline('bob'))
        expect(withSpaces).toEqual(feedUris(await timeline('bob', {}, null)))
        expect(withSpaces.length).toBeGreaterThan(0)
      } finally {
        process.env.MOD_SERVICE_DID = named
      }
      expect(await getPost('bob', p.a1.uri)).toMatchObject({ uri: p.a1.uri })
    })

    it('is shown once when written twice, the newest of them.', async () => {
      const times = async () =>
        ((await getPost('bob', p.b1.uri))?.labels as Body[]).map(
          (one) => one.cts,
        )
      const twice = (first: number, second: number, run: () => Promise<void>) =>
        labelled(
          'alice',
          p.b1,
          'twice',
          () => labelled('alice', p.b1, 'twice', run, { cts: at(second) }),
          { cts: at(first) },
        )
      await twice(50, 51, async () => expect(await times()).toEqual([at(51)]))
      await twice(51, 50, async () => expect(await times()).toEqual([at(51)]))
      await labelled(
        'alice',
        p.b1,
        'twice',
        async () => expect(await times()).toEqual([at(50)]),
        { cts: at(50) },
      )
    })

    it('is one of no more than twenty shown from one source.', async () => {
      const db = network.bsky.db.db
      const vals = Array.from({ length: 21 }, (_, i) => `l${i + 10}`)
      const made = vals.map((val) => ({
        uri: `${aliceSpace}/${did.alice}/com.atproto.label.record/${TID.nextStr()}`,
        spaceUri: aliceSpace,
        src: did.alice,
        subject: p.a5.uri,
        subjectCid: p.a5.cid,
        val,
        cts: at(50),
        exp: null,
        indexedAt: at(50),
      }))
      await db.insertInto('space_label').values(made).execute()
      try {
        const ofAlice = vals.slice(0, 20).map((val) => `${did.alice} ${val}`)
        expect(await labelsOn('bob', p.a5)).toEqual(ofAlice)
        // Whichever of the two sorts first, neither writes the other out.
        for (const chosen of ['eve', 'hal'] as const) {
          await labelled(chosen, p.a5, 'porn', async () => {
            const shown = await labelsOn('bob', p.a5, chosen)
            expect(shown).toHaveLength(21)
            expect(shown).toEqual(
              expect.arrayContaining([...ofAlice, `${did[chosen]} porn`]),
            )
          })
        }
      } finally {
        await db
          .deleteFrom('space_label')
          .where('subject', '=', p.a5.uri)
          .execute()
      }
    })

    it('is not among public labels.', async () => {
      await labelled('alice', p.b1, 'off-topic', async () => {
        const res = await call(null, 'com.atproto.label.queryLabels', {
          uriPatterns: [p.b1.uri],
          sources: [did.alice],
        })
        expect(JSON.stringify(res.body)).not.toContain('off-topic')
        expect(res.body.labels ?? []).toEqual([])
      })
    })

    it('takes a post down for everyone, its author too, when the moderation account wrote it.', async () => {
      await labelled('moderation', p.a5, '!takedown', async () => {
        for (const who of ['bob', 'alice'] as const) {
          expect(await seenOn(who, p.a5, 'alice')).toEqual(nowhere)
          expect(await seenOn(who, p.a1, 'alice')).toEqual(everywhere())
          expect(await inRows(who, p.a5, 'alice')).toEqual(unlisted)
          expect(await threadUris(who, p.a5.uri)).toEqual([])
        }
        expect(await moderationOpens(p.a5.uri)).toEqual([p.a5.uri])
      })
      expect(await seenOn('bob', p.a5, 'alice')).toEqual(everywhere())
    })

    it('takes a reply down for all but who wrote it, when the owner wrote it.', async () => {
      const before = await seenOn('bob', p.b1, 'bob')
      const listedBefore = await inRows('bob', p.b1, 'bob')
      expect(before.getPosts).toBe(true)
      expect(listedBefore.authorFeed).toBe(true)
      await labelled('alice', p.b1, '!takedown', async () => {
        const res = await thread('eve', p.a1.uri)
        expect(
          res.body.thread.replies.map((reply: Body) => reply.post.uri),
        ).toEqual([p.f1.uri])
        expect(res.body.thread.post.replyCount).toBe(1)
        for (const who of ['eve', 'alice'] as const) {
          expect(await seenOn(who, p.b1, 'bob')).toEqual(nowhere)
          expect(await inRows(who, p.b1, 'bob')).toEqual(unlisted)
          expect(await threadUris(who, p.b1.uri)).toEqual([])
        }
        expect((await threadUris('eve', p.a1.uri)).sort()).toEqual(
          [p.a1.uri, p.f1.uri, p.b2.uri].sort(),
        )
        expect(await seenOn('bob', p.b1, 'bob')).toEqual(before)
        expect(await inRows('bob', p.b1, 'bob')).toEqual(listedBefore)
        expect((await getPost('bob', p.a1.uri))?.replyCount).toBe(2)
        expect(await threadUris('bob', p.a1.uri)).toContain(p.b1.uri)
        expect(await threadUris('bob', p.b1.uri)).toContain(p.b1.uri)
        expect((await getPost('bob', p.b1.uri))?.labels).toMatchObject([
          { src: did.alice, val: '!takedown' },
        ])
      })
    })

    it('takes a like or a repost down, and stops counting it.', async () => {
      const reposts = async (who: Name) => {
        const listed = await rows(who, 'bob')
        return {
          timeline: listed.timeline.map((item) => item.repost),
          authorFeed: listed.authorFeed.map((item) => item.repost),
        }
      }
      await labelled('moderation', bobLike, '!takedown', async () => {
        expect((await getPost('eve', p.a1.uri))?.likeCount).toBe(2)
        const forBob = await getPost('bob', p.a1.uri)
        expect(forBob?.likeCount).toBe(2)
        expect(forBob?.viewer).not.toHaveProperty('like')
        expect(forBob?.viewer.repost).toBe(bobRepost.uri)
        await both('likes', 'eve', p.a1.uri, ['frank', 'eve'])
        await both('likes', 'bob', p.a1.uri, ['frank', 'eve'])
      })
      await labelled('alice', bobLike, '!takedown', async () => {
        expect((await getPost('eve', p.a1.uri))?.likeCount).toBe(2)
        const forBob = await getPost('bob', p.a1.uri)
        expect(forBob?.likeCount).toBe(3)
        expect(forBob?.viewer.like).toBe(bobLike.uri)
        await both('likes', 'eve', p.a1.uri, ['frank', 'eve'])
        await both('likes', 'bob', p.a1.uri, ['frank', 'eve', 'bob'])
      })
      expect((await reposts('alice')).timeline).toContain(bobRepost.uri)
      expect((await reposts('alice')).authorFeed).toContain(bobRepost.uri)
      await labelled('moderation', bobRepost, '!takedown', async () => {
        for (const who of ['alice', 'bob'] as const) {
          const listed = await reposts(who)
          expect(listed.timeline).not.toContain(bobRepost.uri)
          expect(listed.authorFeed).not.toContain(bobRepost.uri)
        }
        const forBob = await getPost('bob', p.a1.uri)
        expect(forBob?.repostCount).toBe(1)
        expect(forBob?.viewer).not.toHaveProperty('repost')
        await both('reposts', 'eve', p.a1.uri, ['frank'])
      })
      await labelled('alice', bobRepost, '!takedown', async () => {
        const forAlice = await reposts('alice')
        expect(forAlice.timeline).not.toContain(bobRepost.uri)
        expect(forAlice.authorFeed).not.toContain(bobRepost.uri)
        expect((await reposts('bob')).authorFeed).toContain(bobRepost.uri)
        expect((await getPost('eve', p.a1.uri))?.repostCount).toBe(1)
        const forBob = await getPost('bob', p.a1.uri)
        expect(forBob?.repostCount).toBe(2)
        expect(forBob?.viewer.repost).toBe(bobRepost.uri)
        await both('reposts', 'eve', p.a1.uri, ['frank'])
        await both('reposts', 'bob', p.a1.uri, ['frank', 'bob'])
      })
    })

    it('takes a reposted post down, repost included.', async () => {
      await labelled('moderation', p.a1, '!takedown', async () => {
        expect(inSpaces(feedUris(await timeline('alice')))).not.toContain(
          `repost:${p.a1.uri}`,
        )
        expect(
          inSpaces(
            feedUris(
              await authorFeed('alice', 'bob', {
                filter: 'posts_with_replies',
              }),
            ),
          ),
        ).toEqual([`repost:${p.f1.uri}`, p.b2.uri, p.b1.uri])
        expect(await inRows('alice', p.a1, 'bob')).toEqual(unlisted)
        expect(await inRows('bob', p.a1, 'bob')).toEqual(unlisted)
        await both('likes', 'bob', p.a1.uri, [])
        await both('reposts', 'alice', p.a1.uri, [])
      })
      expect(await inRows('alice', p.a1, 'bob')).toEqual(listed)
    })

    it('takes nothing down when it is not one that counts.', async () => {
      const before = await seenOn('frank', p.b1, 'bob')
      expect(before.getPosts).toBe(true)
      const stays = async () => {
        expect(await seenOn('frank', p.b1, 'bob')).toEqual(before)
        expect((await getPost('frank', p.a1.uri))?.replyCount).toBe(2)
      }
      // By a mutual, and by who owns another space.
      await labelled('eve', p.b1, '!takedown', stays)
      await labelled('eve', p.b1, '!takedown', async () =>
        expect(await labelsOn('frank', p.b1, 'eve')).toEqual([
          `${did.eve} !takedown`,
        ]),
      )
      await labelled('gina', p.b1, '!takedown', stays)
      // Run out, for another version, kept for another space, another label.
      await labelled('moderation', p.b1, '!takedown', stays, { exp: at(59) })
      await labelled('moderation', p.b1, '!takedown', stays, {
        cid: p.a5.cid,
      })
      await labelled('moderation', p.b1, '!takedown', stays, {
        space: ginaSpace,
      })
      await labelled('moderation', p.b1, '!hide', stays)
      const gone = async () =>
        expect(await seenOn('frank', p.b1, 'bob')).toEqual(nowhere)
      await labelled('moderation', p.b1, '!takedown', gone, { exp: at(120) })
      await labelled('moderation', p.b1, '!takedown', gone, { cid: null })
      // An end that cannot be told from now is not taken to have come.
      await labelled('moderation', p.b1, '!takedown', gone, {
        exp: '2020-01-01T00:00:00+01:00',
      })
      await labelled('moderation', p.b1, '!takedown', gone, { exp: 'zzzz' })
    })
  })

  describe('an account that is not active', () => {
    it('has its space hidden while deactivated.', async () => {
      await setActor('gina', { upstreamStatus: 'deactivated' })
      try {
        expect(await getPosts('alice', [p.g1.uri])).toEqual([])
        expect(inSpaces(feedUris(await timeline('alice')))).not.toContain(
          p.g1.uri,
        )
        expect(await inRows('alice', p.g1, 'gina')).toEqual(unlisted)
        expect(await threadUris('alice', p.g1.uri)).toEqual([])
      } finally {
        await setActor('gina', { upstreamStatus: null })
      }
      expect(await getPosts('alice', [p.g1.uri])).toHaveLength(1)
    })

    it('has its replies hidden while taken down.', async () => {
      await setActor('bob', { takedownRef: 'TEST' })
      try {
        const res = await thread('eve', p.a1.uri)
        expect(
          res.body.thread.replies.map((reply: Body) => reply.post.uri),
        ).toEqual([p.f1.uri])
        expect(await getPost('eve', p.a1.uri)).toMatchObject({
          replyCount: 1,
          likeCount: 2,
          repostCount: 1,
        })
        expect(await inRows('alice', p.b1, 'bob')).toEqual(unlisted)
        expect(await inRows('alice', p.a1, 'bob')).toEqual({
          timeline: true,
          authorFeed: false,
        })
      } finally {
        await setActor('bob', { takedownRef: null })
      }
    })
  })

  describe('what a moderator takes down', () => {
    const UPDATE = 'com.atproto.admin.updateSubjectStatus'
    const STATUS = 'com.atproto.admin.getSubjectStatus'
    type Headers = Record<string, string>
    const record = ({ uri, cid }: Ref) => ({
      $type: 'com.atproto.repo.strongRef',
      uri,
      cid,
    })
    const whole = (space?: string) => ({
      $type: 'community.blacksky.audience.defs#spaceRef',
      space,
    })
    const decide = async (
      subject: Body,
      applied: boolean,
      headers: Headers = network.bsky.adminAuthHeaders(),
      ref: string | undefined = 'MOD',
    ) => {
      const res = await fetch(new URL(`/xrpc/${UPDATE}`, network.bsky.url), {
        method: 'POST',
        headers: { ...headers, 'content-type': 'application/json' },
        body: JSON.stringify({
          subject,
          takedown: { applied, ref: applied ? ref : undefined },
        }),
      })
      return res.status
    }
    const status = async (uri: string) => {
      const url = new URL(`/xrpc/${STATUS}`, network.bsky.url)
      url.searchParams.set('uri', uri)
      const res = await fetch(url, {
        headers: network.bsky.adminAuthHeaders(),
      })
      return { status: res.status, ...(await res.json()) }
    }
    const refused = () =>
      network.bsky.db.db
        .selectFrom('space_takedown')
        .select(['uri', 'takedownRef'])
        .orderBy('uri')
        .execute()
    const forBoth = async (ref: Written, by: Name, seen: unknown) => {
      for (const who of ['bob', 'alice'] as const) {
        expect(await seenOn(who, ref, by)).toEqual(seen)
      }
    }

    afterEach(async () => {
      await network.bsky.db.db.deleteFrom('space_takedown').execute()
    })

    it('hides a post from everyone, its author too, until that is lifted.', async () => {
      expect(await decide(record(p.a5), true)).toBe(200)
      await forBoth(p.a5, 'alice', nowhere)
      await forBoth(p.a1, 'alice', everywhere())
      expect(await refused()).toEqual([{ uri: p.a5.uri, takedownRef: 'MOD' }])
      expect(await status(p.a5.uri)).toMatchObject({
        status: 200,
        subject: { uri: p.a5.uri, cid: p.a5.cid },
        takedown: { applied: true, ref: 'MOD' },
      })

      expect(await decide(record(p.a5), false)).toBe(200)
      await forBoth(p.a5, 'alice', everywhere())
      expect(await refused()).toEqual([])
      expect((await status(p.a5.uri)).takedown).toEqual({ applied: false })
    })

    it('keeps one decision for each, the last one made.', async () => {
      const admin = network.bsky.adminAuthHeaders()
      expect(await decide(record(p.a5), true)).toBe(200)
      expect(await decide(record(p.a5), true, admin, 'AGAIN')).toBe(200)
      expect(await decide(record(p.a5), true, admin, '')).toBe(200)
      expect(await refused()).toEqual([
        { uri: p.a5.uri, takedownRef: 'TAKEDOWN' },
      ])
      expect(await decide(record(p.a1), false)).toBe(200)
      expect(await refused()).toHaveLength(1)
    })

    it('hides a whole space.', async () => {
      expect(await decide(whole(aliceSpace), true)).toBe(200)
      await forBoth(p.a1, 'alice', nowhere)
      await forBoth(p.b1, 'bob', nowhere)
      expect(await refused()).toEqual([{ uri: aliceSpace, takedownRef: 'MOD' }])
      expect(await getPosts('alice', [pub.hal.uri])).toHaveLength(1)
      expect(await status(aliceSpace)).toMatchObject({
        status: 200,
        subject: {
          $type: 'community.blacksky.audience.defs#spaceRef',
          space: aliceSpace,
        },
        takedown: { applied: true, ref: 'MOD' },
      })
      expect(await decide(record(p.a5), true)).toBe(200)
      expect(await decide(record(p.a5), false)).toBe(200)
      await forBoth(p.a5, 'alice', nowhere)

      expect(await decide(whole(aliceSpace), false)).toBe(200)
      await forBoth(p.a1, 'alice', everywhere())
      expect(await refused()).toEqual([])
      expect((await status(aliceSpace)).takedown).toEqual({ applied: false })
    })

    it('takes only an audience space as a whole space.', async () => {
      const elsewhere = `at:space/${did.alice}/community.blacksky.other/main`
      for (const space of [elsewhere, `${aliceSpace}/more`, p.a1.uri, '']) {
        expect(await decide(whole(space), true)).toBe(400)
      }
      expect(await decide(whole(), true)).toBe(400)
      for (const uri of [
        aliceSpace,
        elsewhere,
        `${elsewhere}/${did.bob}/app.bsky.feed.post/3kabc2defgh2a`,
        `${p.a1.uri}#part`,
        `${p.a1.uri}#/text`,
      ]) {
        for (const applied of [true, false]) {
          expect(await decide(record({ uri, cid: p.a1.cid }), applied)).toBe(
            400,
          )
        }
      }
      expect((await status(elsewhere)).status).toBe(400)
      expect(
        await decide({ $type: 'community.blacksky.other#ref' }, true),
      ).toBe(400)
      expect(await refused()).toEqual([])
    })

    it('holds for a post that has not come yet.', async () => {
      const db = network.bsky.db.db
      const late = await post(aliceSpace, 'alice', 58, 'alice, later')
      const held = (table: 'space_record' | 'space_post') =>
        db.selectFrom(table).selectAll().where('uri', '=', late.uri)
      const rows = {
        record: await held('space_record').executeTakeFirstOrThrow(),
        post: await held('space_post').executeTakeFirstOrThrow(),
      }
      const { sortAt, ...written } = rows.post
      expect(sortAt).toBeTruthy()
      try {
        await forBoth(late, 'alice', everywhere())
        await db.deleteFrom('space_post').where('uri', '=', late.uri).execute()
        await db
          .deleteFrom('space_record')
          .where('uri', '=', late.uri)
          .execute()
        expect(await decide(record(late), true)).toBe(200)
        expect(await status(late.uri)).toMatchObject({
          status: 400,
          error: 'NotFound',
        })
        expect(await refused()).toEqual([{ uri: late.uri, takedownRef: 'MOD' }])

        await db.insertInto('space_record').values(rows.record).execute()
        await db.insertInto('space_post').values(written).execute()
        await forBoth(late, 'alice', nowhere)
        expect((await status(late.uri)).takedown).toEqual({
          applied: true,
          ref: 'MOD',
        })
        expect(await decide(record(late), false)).toBe(200)
        await forBoth(late, 'alice', everywhere())
      } finally {
        await db.deleteFrom('space_post').where('uri', '=', late.uri).execute()
        await db
          .deleteFrom('space_record')
          .where('uri', '=', late.uri)
          .execute()
      }
    })

    it('is done by the moderation service, and by no one else.', async () => {
      const service = await network.ozone.ctx.appviewAuth(UPDATE)
      expect(await decide(record(p.a5), true, service.headers)).toBe(200)
      await forBoth(p.a5, 'alice', nowhere)
      expect(await decide(record(p.a5), false, service.headers)).toBe(200)

      const user = await network.serviceHeaders(did.alice, UPDATE)
      for (const headers of [user, {}]) {
        expect(await decide(record(p.a1), true, headers)).toBe(401)
        expect(await decide(whole(aliceSpace), true, headers)).toBe(401)
      }
      expect(await refused()).toEqual([])
    })

    it('leaves what is public where it was.', async () => {
      const db = network.bsky.db.db
      const marked = async () =>
        (
          await db
            .selectFrom('record')
            .select('takedownRef')
            .where('uri', '=', pub.hal.uri)
            .executeTakeFirstOrThrow()
        ).takedownRef
      try {
        expect(await decide(record(pub.hal), true)).toBe(200)
        expect(await marked()).toBe('MOD')
        expect(await refused()).toEqual([])
        expect(await status(pub.hal.uri)).toMatchObject({
          status: 200,
          takedown: { applied: true, ref: 'MOD' },
        })
      } finally {
        expect(await decide(record(pub.hal), false)).toBe(200)
      }
      expect(await marked()).toBeNull()
    })
  })

  describe('what the moderation service opens', () => {
    type Sent = Record<string, string>
    const asked = async (
      nsid: string,
      params: Record<string, string | string[]>,
      headers?: Sent,
    ) => {
      const url = new URL(`/xrpc/${nsid}`, network.bsky.url)
      for (const [name, value] of Object.entries(params)) {
        for (const one of [value].flat()) url.searchParams.append(name, one)
      }
      const sent =
        headers ?? (await network.ozone.ctx.appviewAuth(nsid)).headers
      const res = await fetch(url, { headers: sent })
      return { status: res.status, body: (await res.json()) as Body }
    }
    const opened = async (uris: string[], headers?: Sent) => {
      const res = await asked(GET_POSTS, { uris }, headers)
      expect(res.status).toBe(200)
      return (res.body.posts as Body[]).map((one) => one.uri)
    }

    it('is a post by its address, without asking as a reader would.', async () => {
      const res = await asked(GET_POSTS, { uris: [p.a1.uri, p.b1.uri] })
      expect(res.status).toBe(200)
      expect(res.body.posts).toMatchObject([
        {
          uri: p.a1.uri,
          author: { did: did.alice },
          record: { text: p.a1.text },
        },
        {
          uri: p.b1.uri,
          author: { did: did.bob },
          record: { text: p.b1.text },
        },
      ])
      expect(res.body.posts[0].viewer?.limitedView).toBeUndefined()
      expect(res.body.posts[1].record.reply.parent.uri).toBe(p.a1.uri)
    })

    it('is what is taken down, in a space taken down, by a writer taken down.', async () => {
      for (const uri of [p.a5.uri, aliceSpace]) {
        await takedown(uri, async () => {
          expect(await getPosts('bob', [p.a5.uri])).toEqual([])
          expect(await opened([p.a5.uri])).toEqual([p.a5.uri])
        })
      }
      await setActor('bob', { takedownRef: 'TEST' })
      try {
        expect(await getPosts('alice', [p.b1.uri])).toEqual([])
        expect(await opened([p.b1.uri])).toEqual([p.b1.uri])
      } finally {
        await setActor('bob', { takedownRef: null })
      }
    })

    it('is its thread, with a reply that is taken down.', async () => {
      await takedown(p.b1.uri, async () => {
        const res = await asked(GET_THREAD, { uri: p.a1.uri })
        expect(res.status).toBe(200)
        expect(res.body.thread.post.uri).toBe(p.a1.uri)
        expect(
          (res.body.thread.replies as Body[]).map((reply) => reply.post.uri),
        ).toEqual(expect.arrayContaining([p.b1.uri, p.f1.uri]))
        const under = await asked(GET_THREAD, { uri: p.b1.uri })
        expect(under.body.thread.post.uri).toBe(p.b1.uri)
        expect(under.body.thread.parent.post.uri).toBe(p.a1.uri)
      })
    })

    it('is a public post that is taken down, as in a thread.', async () => {
      const db = network.bsky.db.db
      const mark = (takedownRef: string | null) =>
        db
          .updateTable('record')
          .set({ takedownRef })
          .where('uri', '=', pub.hal.uri)
          .execute()
      await mark('TEST')
      try {
        expect(await getPosts('alice', [pub.hal.uri])).toEqual([])
        expect(await opened([pub.hal.uri])).toEqual([pub.hal.uri])
      } finally {
        await mark(null)
      }
    })

    it('is a post whose author blocks the moderation account.', async () => {
      const db = network.bsky.db.db
      const block = {
        uri: `at://${did.alice}/app.bsky.graph.block/${TID.nextStr()}`,
        cid: p.a1.cid,
        creator: did.alice,
        subjectDid: network.bsky.ctx.cfg.modServiceDid,
        createdAt: at(59),
        indexedAt: at(59),
        takedownRef: null,
      }
      await db.insertInto('actor_block').values(block).execute()
      try {
        expect(await opened([p.a1.uri])).toEqual([p.a1.uri])
        const res = await asked(GET_THREAD, { uri: p.a1.uri })
        expect(res.body.thread.post?.uri).toBe(p.a1.uri)
      } finally {
        await db
          .deleteFrom('actor_block')
          .where('uri', '=', block.uri)
          .execute()
      }
    })

    it('is a post in a space its owner replaced.', async () => {
      const setActive = (active: boolean) =>
        network.bsky.db.db
          .updateTable('audience_space')
          .set({ active })
          .where('uri', '=', ginaSpace)
          .execute()
      await setActive(false)
      try {
        expect(await getPosts('gina', [p.g1.uri])).toEqual([])
        expect(await opened([p.g1.uri])).toEqual([p.g1.uri])
      } finally {
        await setActive(true)
      }
    })

    it('is no feed and no list.', async () => {
      const feed = await asked(GET_AUTHOR_FEED, {
        actor: did.alice,
        audiences: '1',
      })
      expect(feed.status).toBe(200)
      expect(JSON.stringify(feed.body)).not.toContain('at:space/')
      const likes = await asked(GET_LIKES, { uri: p.a1.uri, audiences: '1' })
      expect(likes.body.likes).toEqual([])
      const other = await asked('app.bsky.unspecced.getPostThreadV2', {
        anchor: p.a1.uri,
        audiences: '1',
      })
      expect(JSON.stringify(other.body)).not.toContain(p.a1.text)
    })

    it('is opened for no one else, and not by a password in its name.', async () => {
      const carol = await network.serviceHeaders(did.carol, GET_POSTS)
      expect(await opened([p.a1.uri], carol)).toEqual([])
      const named = {
        ...network.bsky.adminAuthHeaders(),
        'appview-as-did': network.bsky.ctx.cfg.modServiceDid,
      }
      expect(await opened([p.a1.uri], named)).toEqual([])
      const thread = await asked(GET_THREAD, { uri: p.a1.uri }, named)
      expect(thread).toMatchObject({ status: 400, body: { error: 'NotFound' } })
    })

    it('is nothing while audiences are switched off.', async () => {
      delete process.env.BSKY_AUDIENCE_ENABLED
      try {
        expect(await opened([p.a1.uri])).toEqual([])
        const thread = await asked(GET_THREAD, { uri: p.a1.uri })
        expect(thread.status).toBe(400)
      } finally {
        process.env.BSKY_AUDIENCE_ENABLED = 'true'
      }
      expect(await opened([p.a1.uri])).toEqual([p.a1.uri])
    })
  })

  describe('a former mutual', () => {
    beforeAll(async () => {
      await sc.unfollow(did.frank, did.alice)
      await network.processAll()
    })

    it('loses the post.', async () => {
      expect(await seenOn('frank', p.a1, 'alice')).toEqual(nowhere)
      expect(await seenOn('frank', p.b1, 'bob')).toEqual(nowhere)
      expect(await inRows('frank', p.a1, 'alice')).toEqual(unlisted)
      expect(await inRows('frank', p.a1, 'frank')).toEqual(unlisted)
      expect(await threadUris('frank', p.a1.uri)).toEqual([])
      await both('likes', 'frank', p.a1.uri, [])
      await both('reposts', 'frank', p.a1.uri, [])
      await both('likes', 'frank', p.f1.uri, ['frank'])
    })

    it('still sees their own reply, on their own profile.', async () => {
      // Following draws on the spaces someone may read, and this is not one.
      expect(await seenOn('frank', p.f1, 'frank')).toEqual(everywhere(false))
      const res = await thread('frank', p.f1.uri)
      expect(res.body.thread.post.uri).toBe(p.f1.uri)
      expect(res.body.thread.parent).toEqual({
        $type: 'app.bsky.feed.defs#notFoundPost',
        uri: p.a1.uri,
        notFound: true,
      })
      expect(res.body.thread.replies ?? []).toEqual([])
      expect(await threadUris('frank', p.f1.uri, 0)).toEqual([p.f1.uri])
      expect(await threadUris('frank', p.f1.uri)).toEqual([p.f1.uri])
      expect(await threadUris('eve', p.b2.uri)).toEqual([p.b2.uri])
      expect(await inRows('frank', p.f1, 'frank')).toEqual({
        timeline: false,
        authorFeed: true,
      })
      expect(
        inSpaces(
          feedUris(
            await authorFeed('frank', 'frank', {
              filter: 'posts_with_replies',
            }),
          ),
        ),
      ).toEqual([p.f1.uri])
    })

    it('has their reply, like and repost gone for everyone else.', async () => {
      for (const who of ['alice', 'bob', 'eve'] as const) {
        expect(await seenOn(who, p.f1, 'frank'), who).toEqual(nowhere)
        expect(await inRows(who, p.f1, 'frank'), who).toEqual(unlisted)
        expect(await inRows(who, p.f1, 'bob'), who).toEqual(unlisted)
      }
      expect((await threadUris('eve', p.a1.uri)).sort()).toEqual(
        [p.a1.uri, p.b1.uri, p.e1.uri].sort(),
      )
      expect((await getPost('eve', p.b2.uri))?.record.text).toBe(p.b2.text)
      await both('likes', 'bob', p.a1.uri, ['eve', 'bob'])
      await both('reposts', 'alice', p.a1.uri, ['bob'])
      await both('likes', 'eve', p.f1.uri, [])
      expect(await getPost('bob', p.a1.uri)).toMatchObject({
        replyCount: 1,
        likeCount: 2,
        repostCount: 1,
      })
      const res = await thread('eve', p.a1.uri)
      expect(
        res.body.thread.replies.map((reply: Body) => reply.post.uri),
      ).toEqual([p.b1.uri])
      const reposts = (await timeline('alice')).feed.filter(
        (item: Body) => item.reason,
      )
      expect(reposts.map((item: Body) => item.reason.by.did)).toEqual([did.bob])
      const listed = await rows('alice', 'frank')
      expect(
        [...listed.timeline, ...listed.authorFeed].map((item) => item.repost),
      ).not.toContain(frankRepost.uri)
    })
  })

  describe('a space that was replaced', () => {
    it('is read by nobody.', async () => {
      await engage('space_repost', ginaSpace, 'alice', 50, p.g1)
      expect(await inRows('gina', p.g1, 'alice')).toEqual(listed)
      await both('reposts', 'gina', p.g1.uri, ['alice'])
      await network.bsky.db.db
        .updateTable('audience_space')
        .set({ active: false })
        .where('uri', '=', ginaSpace)
        .execute()
      expect(await seenOn('alice', p.g1, 'gina')).toEqual(nowhere)
      expect(await seenOn('gina', p.g1, 'gina')).toEqual(nowhere)
      expect(await inRows('gina', p.g1, 'alice')).toEqual(unlisted)
      expect(await inRows('alice', p.g1, 'gina')).toEqual(unlisted)
      expect(await threadUris('gina', p.g1.uri)).toEqual([])
      await both('reposts', 'gina', p.g1.uri, [])
    })
  })

  describe('a method that only knows public records', () => {
    const send = async (
      nsid: string,
      headers: Record<string, string>,
      body: unknown,
    ) => {
      const res = await fetch(new URL(`/xrpc/${nsid}`, network.bsky.url), {
        method: 'POST',
        headers: { ...headers, 'content-type': 'application/json' },
        body: JSON.stringify(body),
      })
      return res.status
    }

    it('refuses to bookmark a post in a space.', async () => {
      const nsid = 'app.bsky.bookmark.createBookmark'
      const status = await send(
        nsid,
        await network.serviceHeaders(did.bob, nsid),
        { uri: p.a1.uri, cid: p.a1.cid },
      )
      expect(status).toBe(400)
    })
  })

  describe('a public record that points at a post in a space', () => {
    it('tells nobody, and counts as no like or repost.', async () => {
      const ref = new RecordRef(p.b1.uri, p.b1.cid)
      await sc.like(did.carol, ref)
      await sc.repost(did.carol, ref)
      await sc.post(did.carol, 'carol quotes it', undefined, undefined, ref)
      await sc.reply(did.carol, ref, ref, 'carol answers it')
      await network.processAll()

      const db = network.bsky.db.db
      const told = await db
        .selectFrom('notification')
        .select(['did', 'reason'])
        .where('author', '=', did.carol)
        .where('reasonSubject', '=', p.b1.uri)
        .execute()
      expect(told).toEqual([])
      for (const table of ['like', 'repost'] as const) {
        const rows = await db
          .selectFrom(table)
          .select('uri')
          .where('subject', '=', p.b1.uri)
          .execute()
        expect(rows).toEqual([])
      }
    })
  })
})
