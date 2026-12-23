import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'
import { TID, cidForCbor } from '@atproto/common'
import { type SeedClient, TestNetwork } from '@atproto/dev-env'
import type { DidString, HandleString } from '@atproto/syntax'

const TYPE = 'community.blacksky.audience'
const POST = 'app.bsky.feed.post'
const LIKE = 'app.bsky.feed.like'
const REPOST = 'app.bsky.feed.repost'
const CLOSE_FRIEND = 'community.blacksky.audience.closeFriend'
const APPS = 'community.blacksky.audience.apps'
const ENSURE = 'community.blacksky.audience.ensure'
const GET_SPACE = 'community.blacksky.audience.getSpace'
const CHECK_ACCESS = 'com.atproto.managedspace.checkAccess'
const GET_CLOSE_FRIENDS = 'community.blacksky.audience.getCloseFriends'
const LEAVE = 'community.blacksky.audience.leaveCloseFriends'
const LIST_LEFT = 'community.blacksky.audience.listCloseFriendsLeft'
const GET_POSTS = 'app.bsky.feed.getPosts'
const GET_THREAD = 'app.bsky.feed.getPostThread'
const GET_TIMELINE = 'app.bsky.feed.getTimeline'
const GET_AUTHOR_FEED = 'app.bsky.feed.getAuthorFeed'
const GET_LIKES = 'app.bsky.feed.getLikes'
const GET_REPOSTED_BY = 'app.bsky.feed.getRepostedBy'
const NOTIFS = 'app.bsky.notification.listNotifications'
const UNREAD = 'app.bsky.notification.getUnreadCount'
const GROUPED = 'app.bsky.notification.getGroupedNotifications'
const OUR_GROUPED = 'community.blacksky.notification.getGroupedNotifications'
const ADDED = 'close-friend-added'
const THEIRS = 'https://theirs.example/client-metadata.json'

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

const spaceOf = (did: string, skey: string) => `at:space/${did}/${TYPE}/${skey}`

// Alice shares with her close friends. Bob and Dan are chosen. Carol is a
// mutual who is not. Eve was chosen, then unfollowed and followed again. Frank
// was chosen and only follows. Gina is chosen and blocked. Hal is a stranger.
describe('close friends', () => {
  let network: TestNetwork
  let sc: SeedClient
  let did: Record<Name, DidString>
  let mutuals: string
  let closeFriends: string
  let lists: string
  const start = Date.now() - 60 * 60 * 1000
  const at = (minute: number) => new Date(start + minute * 60_000).toISOString()
  const p = {} as Record<
    | 'forFriends'
    | 'forMutuals'
    | 'bobReply'
    | 'carolReply'
    | 'inLists'
    | 'quotesHal'
    | 'mutualsQuoteHal',
    Written
  >
  let halPublic: Ref
  const entry = {} as Record<Name, string>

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
    const headers = who ? await network.serviceHeaders(did[who], nsid) : {}
    const res = await fetch(url, { headers })
    return { status: res.status, body: await res.json() }
  }

  const send = async (who: Name, nsid: string, body: Body) => {
    const res = await fetch(new URL(`/xrpc/${nsid}`, network.bsky.url), {
      method: 'POST',
      headers: {
        ...(await network.serviceHeaders(did[who], nsid)),
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    })
    return { status: res.status, body: (await res.json()) as Body }
  }

  // Every route that can return a post, and whether it showed this one.
  const seenOn = async (who: Name | null, post: Written, optIn = true) => {
    const opted: Record<string, string> = optIn ? { audiences: '1' } : {}
    const shows = (res: { body: Body }) =>
      JSON.stringify(res.body).includes(post.text)
    return {
      getPosts: shows(
        await call(who, GET_POSTS, { uris: [post.uri], ...opted }),
      ),
      thread: shows(await call(who, GET_THREAD, { uri: post.uri, ...opted })),
      timeline: who
        ? shows(await call(who, GET_TIMELINE, { limit: 100, ...opted }))
        : false,
      authorFeed: shows(
        await call(who, GET_AUTHOR_FEED, {
          actor: did.alice,
          limit: 100,
          ...opted,
        }),
      ),
    }
  }
  const everywhere = {
    getPosts: true,
    thread: true,
    timeline: true,
    authorFeed: true,
  }
  const nowhere = {
    getPosts: false,
    thread: false,
    timeline: false,
    authorFeed: false,
  }

  const putRecord = async (
    space: string,
    by: Name,
    collection: string,
    value: Record<string, unknown>,
    rkey: string = TID.nextStr(),
  ): Promise<Ref> => {
    const record = { $type: collection, ...value }
    const ref = {
      uri: `${space}/${did[by]}/${collection}/${rkey}`,
      cid: (await cidForCbor({ ...record, rkey })).toString(),
    }
    const stored = { cid: ref.cid, json: JSON.stringify(record) }
    await network.bsky.db.db
      .insertInto('space_record')
      .values({
        ...ref,
        ...stored,
        spaceUri: space,
        did: did[by],
        collection,
        rkey,
        rev: TID.nextStr(),
        source: 'did:web:syncer.test',
        indexedAt: new Date().toISOString(),
      })
      .onConflict((oc) => oc.column('uri').doUpdateSet(stored))
      .execute()
    return ref
  }

  const post = async (
    space: string,
    by: Name,
    minute: number,
    text: string,
    reply?: { root: Ref; parent: Ref },
    quoted?: Ref,
  ): Promise<Written> => {
    const createdAt = at(minute)
    const ref = await putRecord(space, by, POST, {
      text,
      createdAt,
      ...(reply ? { reply } : {}),
      ...(quoted
        ? { embed: { $type: 'app.bsky.embed.record', record: quoted } }
        : {}),
    })
    await network.bsky.db.db
      .insertInto('space_post')
      .values({
        ...ref,
        spaceUri: space,
        creator: did[by],
        replyRoot: reply?.root.uri ?? null,
        replyRootCid: reply?.root.cid ?? null,
        replyParent: reply?.parent.uri ?? null,
        replyParentCid: reply?.parent.cid ?? null,
        quoteUri: quoted?.uri ?? null,
        quoteCid: quoted?.cid ?? null,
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
    by: Name,
    minute: number,
    subject: Ref,
  ): Promise<Ref> => {
    const createdAt = at(minute)
    const ref = await putRecord(
      closeFriends,
      by,
      table === 'space_like' ? LIKE : REPOST,
      { subject: { uri: subject.uri, cid: subject.cid }, createdAt },
    )
    await network.bsky.db.db
      .insertInto(table)
      .values({
        ...ref,
        spaceUri: closeFriends,
        creator: did[by],
        subject: subject.uri,
        subjectCid: subject.cid,
        createdAt,
        indexedAt: new Date().toISOString(),
      })
      .execute()
    return ref
  }

  const followOf = (from: Name, to: Name) =>
    sc.follows[did[from]][did[to]].uriStr

  // Alice's choice of `who`, as an indexer stores it: by the follows that stand now.
  const choose = async (who: Name, space = lists) => {
    const uri = `${space}/${did.alice}/${CLOSE_FRIEND}/${did[who]}`
    const row = {
      uri,
      spaceUri: space,
      creator: did.alice,
      subjectDid: did[who],
      followUri: followOf('alice', who),
      followedByUri: followOf(who, 'alice'),
      createdAt: at(1),
      indexedAt: new Date().toISOString(),
    }
    await network.bsky.db.db
      .insertInto('space_close_friend')
      .values(row)
      .onConflict((oc) => oc.column('uri').doUpdateSet(row))
      .execute()
    entry[who] = uri
  }

  const unchoose = (who: Name) =>
    network.bsky.db.db
      .deleteFrom('space_close_friend')
      .where('uri', '=', entry[who])
      .execute()

  const mutual = async (a: Name, b: Name) => {
    await sc.follow(did[a], did[b])
    await sc.follow(did[b], did[a])
  }

  const ensure = async (who: Name, space: string) => {
    const managingApp = `${network.bsky.serverDid}#blacksky_audience`
    return send(who, ENSURE, { space, managingApp })
  }

  const offered = async (params: Record<string, string | number> = {}) => {
    const res = await call('alice', GET_CLOSE_FRIENDS, params)
    expect(res.status).toBe(200)
    return res.body
  }

  const facts = (spaceUri: string, repo: Name) =>
    network.bsky.ctx.dataplane.getAudienceAccessFacts({
      spaceUri,
      repo: did[repo],
      modDid: network.bsky.ctx.cfg.modServiceDid,
    })

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_tests_audience_close_friends',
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
    mutuals = spaceOf(did.alice, 'mutuals')
    closeFriends = spaceOf(did.alice, 'close-friends')
    lists = spaceOf(did.alice, 'lists')

    for (const who of ['bob', 'carol', 'dan', 'eve', 'gina'] as const) {
      await mutual('alice', who)
    }
    await sc.follow(did.frank, did.alice)
    const said = await sc.post(did.hal, 'hal in public')
    halPublic = { uri: said.ref.uriStr, cid: said.ref.cidStr }
    await network.processAll()

    process.env.BSKY_AUDIENCE_ENABLED = 'true'
    process.env.MOD_SERVICE_DID = network.bsky.ctx.cfg.modServiceDid
    for (const space of [mutuals, closeFriends, lists]) {
      expect((await ensure('alice', space)).status).toBe(200)
    }

    for (const who of ['bob', 'dan', 'eve', 'gina'] as const) {
      await choose(who)
    }
    // Frank never followed back, so the entry names a follow that is not there.
    entry.frank = `${lists}/${did.alice}/${CLOSE_FRIEND}/${did.frank}`
    await network.bsky.db.db
      .insertInto('space_close_friend')
      .values({
        uri: entry.frank,
        spaceUri: lists,
        creator: did.alice,
        subjectDid: did.frank,
        followUri: `at://${did.alice}/app.bsky.graph.follow/3kabc2defgh2a`,
        followedByUri: followOf('frank', 'alice'),
        createdAt: at(1),
        indexedAt: new Date().toISOString(),
      })
      .execute()

    await sc.unfollow(did.eve, did.alice)
    await sc.follow(did.eve, did.alice)
    await sc.block(did.alice, did.gina)
    await network.processAll()

    p.forFriends = await post(closeFriends, 'alice', 10, 'alice to her friends')
    p.forMutuals = await post(mutuals, 'alice', 11, 'alice to her mutuals')
    const onIt = { root: p.forFriends, parent: p.forFriends }
    p.bobReply = await post(closeFriends, 'bob', 12, 'bob answers', onIt)
    p.carolReply = await post(closeFriends, 'carol', 13, 'carol answers', onIt)
    p.inLists = await post(lists, 'alice', 14, 'alice among her lists')
    p.quotesHal = await post(
      closeFriends,
      'bob',
      17,
      'bob quotes hal to friends',
      onIt,
      halPublic,
    )
    p.mutualsQuoteHal = await post(
      mutuals,
      'alice',
      18,
      'alice quotes hal to mutuals',
      undefined,
      halPublic,
    )
    await engage('space_like', 'bob', 15, p.forFriends)
    await engage('space_repost', 'bob', 16, p.forFriends)
  })

  afterAll(async () => {
    delete process.env.BSKY_AUDIENCE_ENABLED
    delete process.env.MOD_SERVICE_DID
    await network?.close()
  })

  describe('a post for close friends', () => {
    it('is seen by its author and by those chosen, on every route.', async () => {
      for (const who of ['alice', 'bob', 'dan'] as const) {
        expect(await seenOn(who, p.forFriends), who).toEqual(everywhere)
      }
    })

    it('is seen by no one else, whatever ties them to its author.', async () => {
      for (const who of ['carol', 'eve', 'frank', 'gina', 'hal'] as const) {
        expect(await seenOn(who, p.forFriends), who).toEqual(nowhere)
      }
      expect(await seenOn(null, p.forFriends)).toEqual(nowhere)
    })

    it('is not seen by a close friend who does not ask for audiences.', async () => {
      expect(await seenOn('bob', p.forFriends, false)).toEqual(nowhere)
    })

    it('leaves a post for mutuals to every mutual.', async () => {
      for (const who of ['bob', 'carol', 'eve'] as const) {
        expect(await seenOn(who, p.forMutuals), who).toEqual(everywhere)
      }
      expect(await seenOn('frank', p.forMutuals)).toEqual(nowhere)
    })

    it('counts and names only close friends who answer or like it.', async () => {
      const [seen] = (
        await call('dan', GET_POSTS, {
          uris: [p.forFriends.uri],
          audiences: '1',
        })
      ).body.posts
      expect(seen).toMatchObject({ replyCount: 2, likeCount: 1 })
      const likes = await call('dan', GET_LIKES, {
        uri: p.forFriends.uri,
        audiences: '1',
      })
      expect(likes.body.likes.map((like: Body) => like.actor.did)).toEqual([
        did.bob,
      ])
    })

    it('shows an answer by one who was not chosen to them alone.', async () => {
      expect((await seenOn('carol', p.carolReply)).getPosts).toBe(true)
      expect((await seenOn('bob', p.carolReply)).getPosts).toBe(false)
      expect((await seenOn('alice', p.carolReply)).getPosts).toBe(false)
    })

    it('is not shown to the author of a public post it quotes.', async () => {
      expect(await seenOn('hal', p.quotesHal)).toEqual(nowhere)
      expect((await seenOn('dan', p.quotesHal)).getPosts).toBe(true)
      // In a space shared with mutuals, the one quoted sees that post alone.
      expect((await seenOn('hal', p.mutualsQuoteHal)).getPosts).toBe(true)
      const detach = (postUri: string) =>
        network.bsky.ctx.dataplane.setAudienceQuoteDetached({
          did: did.hal,
          postUri,
          detached: false,
        })
      expect((await detach(p.quotesHal.uri)).found).toBe(false)
      expect((await detach(p.mutualsQuoteHal.uri)).found).toBe(true)
    })

    it('is not reposted to anyone.', async () => {
      const [seen] = (
        await call('dan', GET_POSTS, {
          uris: [p.forFriends.uri],
          audiences: '1',
        })
      ).body.posts
      expect(seen.repostCount).toBe(0)
      const [own] = (
        await call('bob', GET_POSTS, {
          uris: [p.forFriends.uri],
          audiences: '1',
        })
      ).body.posts
      expect(own.uri).toBe(p.forFriends.uri)
      expect(own.viewer.repost).toBeUndefined()
      const by = await call('dan', GET_REPOSTED_BY, {
        uri: p.forFriends.uri,
        audiences: '1',
      })
      expect(by.body.repostedBy).toEqual([])
      for (const feed of [
        await call('dan', GET_TIMELINE, { limit: 100, audiences: '1' }),
        await call('dan', GET_AUTHOR_FEED, {
          actor: did.bob,
          limit: 100,
          audiences: '1',
        }),
      ]) {
        expect(feed.body.feed.filter((item: Body) => item.reason)).toEqual([])
      }
    })
  })

  describe('the space', () => {
    it('is named to its owner and to those chosen.', async () => {
      for (const who of ['alice', 'bob'] as const) {
        const res = await call(who, GET_SPACE, {
          actor: did.alice,
          audience: 'close-friends',
        })
        expect(res.body).toMatchObject({
          space: closeFriends,
          audience: 'close-friends',
        })
      }
    })

    it('is not named to a mutual who was not chosen.', async () => {
      const res = await call('carol', GET_SPACE, {
        actor: did.alice,
        audience: 'close-friends',
      })
      expect(res.body.error).toBe('NotFound')
    })

    it('lets those chosen read and write, and a mutual do neither.', async () => {
      expect(await facts(closeFriends, 'bob')).toMatchObject({
        audience: 'close-friends',
        mayAccess: true,
      })
      for (const who of ['carol', 'eve', 'frank', 'gina'] as const) {
        expect((await facts(closeFriends, who)).mayAccess, who).toBe(false)
      }
    })

    it('answers a PDS that asks who may read and write.', async () => {
      const ask = async (space: string, repo: Name) => {
        const url = new URL(`/xrpc/${CHECK_ACCESS}`, network.bsky.url)
        url.searchParams.set('space', space)
        url.searchParams.set('repo', did[repo])
        url.searchParams.set('clientId', THEIRS)
        const res = await fetch(url, {
          headers: await network.serviceHeaders(
            did.alice,
            CHECK_ACCESS,
            `${network.bsky.serverDid}#blacksky_audience`,
          ),
        })
        expect(res.status).toBe(200)
        return res.json()
      }
      const all = { read: true, write: true }
      const none = { read: false, write: false }
      expect(await ask(closeFriends, 'alice')).toEqual(all)
      expect(await ask(closeFriends, 'bob')).toEqual(all)
      expect(await ask(closeFriends, 'carol')).toEqual(none)
      expect(await ask(closeFriends, 'hal')).toEqual(none)
      expect(await ask(lists, 'alice')).toEqual(all)
      expect(await ask(lists, 'bob')).toEqual(none)
      expect(await ask(mutuals, 'carol')).toEqual(all)
    })

    it('gives a PDS no answer when the data plane does not say what a space is for.', async () => {
      const dataplane = network.bsky.ctx.dataplane
      const known = dataplane.getAudienceAccessFacts.bind(dataplane)
      using _earlier = vi
        .spyOn(dataplane, 'getAudienceAccessFacts')
        .mockImplementation(async (req) =>
          Object.assign(await known(req), { audience: '' }),
        )
      const ask = async (space: string) => {
        const url = new URL(`/xrpc/${CHECK_ACCESS}`, network.bsky.url)
        url.searchParams.set('space', space)
        url.searchParams.set('repo', did.carol)
        url.searchParams.set('clientId', THEIRS)
        const res = await fetch(url, {
          headers: await network.serviceHeaders(
            did.alice,
            CHECK_ACCESS,
            `${network.bsky.serverDid}#blacksky_audience`,
          ),
        })
        return { status: res.status, body: await res.json() }
      }
      // Such a data plane knows mutuals alone, so its word stands for them.
      expect(await ask(mutuals)).toEqual({
        status: 200,
        body: { read: true, write: true },
      })
      for (const space of [closeFriends, lists]) {
        const { status, body } = await ask(space)
        expect(status).toBe(500)
        expect(body).not.toHaveProperty('read')
      }
    })

    it('gets a key of its own after one was replaced.', async () => {
      const later = `${spaceOf(did.hal, 'close-friends')}-${TID.nextStr()}`
      expect((await ensure('hal', later)).body.audience).toBe('close-friends')
    })
  })

  describe('the lists', () => {
    it('are named to their owner alone.', async () => {
      const own = await call('alice', GET_SPACE, {
        actor: did.alice,
        audience: 'lists',
      })
      expect(own.body.space).toBe(lists)
      for (const who of ['bob', 'carol'] as const) {
        const res = await call(who, GET_SPACE, {
          actor: did.alice,
          audience: 'lists',
        })
        expect(res.body.error, who).toBe('NotFound')
      }
    })

    it('show what is written there to no one else.', async () => {
      expect((await seenOn('alice', p.inLists)).getPosts).toBe(true)
      for (const who of ['bob', 'carol', 'hal'] as const) {
        expect(await seenOn(who, p.inLists), who).toEqual(nowhere)
      }
      expect(await facts(lists, 'bob')).toMatchObject({
        audience: 'lists',
        mayAccess: false,
      })
    })

    it('count only while their owner keeps them.', async () => {
      const kept = () =>
        network.bsky.db.db
          .updateTable('audience_space')
          .where('uri', '=', lists)
      await kept().set({ active: false }).execute()
      try {
        expect(await seenOn('bob', p.forFriends)).toEqual(nowhere)
      } finally {
        await kept().set({ active: true }).execute()
      }
      expect(await seenOn('bob', p.forFriends)).toEqual(everywhere)
    })

    it('are not kept for the owner by a choice written in another space.', async () => {
      await network.bsky.db.db
        .updateTable('space_close_friend')
        .set({ spaceUri: closeFriends })
        .where('uri', '=', entry.bob)
        .execute()
      try {
        expect(await seenOn('bob', p.forFriends)).toEqual(nowhere)
      } finally {
        await network.bsky.db.db
          .updateTable('space_close_friend')
          .set({ spaceUri: lists })
          .where('uri', '=', entry.bob)
          .execute()
      }
    })
  })

  describe('one who followed again', () => {
    it('is a close friend once chosen again by the follows that stand.', async () => {
      expect(await seenOn('eve', p.forFriends)).toEqual(nowhere)
      await choose('eve')
      expect(await seenOn('eve', p.forFriends)).toEqual(everywhere)
    })
  })

  describe('one who is no longer chosen', () => {
    it('loses the post, keeps their own answer, and is not counted.', async () => {
      await unchoose('bob')
      try {
        expect(await seenOn('bob', p.forFriends)).toEqual(nowhere)
        expect((await seenOn('bob', p.bobReply)).getPosts).toBe(true)
        expect((await seenOn('dan', p.bobReply)).getPosts).toBe(false)
        const [seen] = (
          await call('dan', GET_POSTS, {
            uris: [p.forFriends.uri],
            audiences: '1',
          })
        ).body.posts
        expect(seen).toMatchObject({ replyCount: 0, likeCount: 0 })
      } finally {
        await choose('bob')
      }
      expect(await seenOn('bob', p.forFriends)).toEqual(everywhere)
    })
  })

  describe('one who leaves', () => {
    it('gets the same answer whether or not they were chosen.', async () => {
      for (const who of ['carol', 'hal'] as const) {
        const res = await send(who, LEAVE, { actor: did.alice })
        expect(res).toEqual({ status: 200, body: {} })
        const back = await send(who, LEAVE, { actor: did.alice, left: false })
        expect(back).toEqual({ status: 200, body: {} })
      }
    })

    it('stays out, whatever the owner chooses, until they undo it.', async () => {
      expect((await send('dan', LEAVE, { actor: did.alice })).status).toBe(200)
      expect(await seenOn('dan', p.forFriends)).toEqual(nowhere)
      expect((await facts(closeFriends, 'dan')).mayAccess).toBe(false)
      await choose('dan')
      expect(await seenOn('dan', p.forFriends)).toEqual(nowhere)

      const left = await call('dan', LIST_LEFT, {})
      expect(left.body.actors.map((actor: Body) => actor.did)).toEqual([
        did.alice,
      ])
      expect((await call('bob', LIST_LEFT, {})).body.actors).toEqual([])
      const names = (await offered()).mutuals.map(
        (one: Body) => one.actor.did as string,
      )
      expect(names).not.toContain(did.dan)

      const undo = await send('dan', LEAVE, { actor: did.alice, left: false })
      expect(undo.status).toBe(200)
      expect(await seenOn('dan', p.forFriends)).toEqual(everywhere)
      expect((await call('dan', LIST_LEFT, {})).body.actors).toEqual([])
    })

    it('still sees what the owner shares with mutuals.', async () => {
      await send('dan', LEAVE, { actor: did.alice })
      try {
        expect(await seenOn('dan', p.forMutuals)).toEqual(everywhere)
      } finally {
        await send('dan', LEAVE, { actor: did.alice, left: false })
      }
    })

    it('keeps nothing about leaving an account that does not exist.', async () => {
      const nobody = 'did:plc:nobodynobodynobodynobody'
      const res = await send('hal', LEAVE, { actor: nobody })
      expect(res).toEqual({ status: 200, body: {} })
      const kept = await network.bsky.db.db
        .selectFrom('audience_left')
        .where('ownerDid', '=', nobody)
        .selectAll()
        .execute()
      expect(kept).toEqual([])
    })

    it('cannot leave their own.', async () => {
      await send('alice', LEAVE, { actor: did.alice })
      expect(await seenOn('alice', p.forFriends)).toEqual(everywhere)
      expect((await call('alice', LIST_LEFT, {})).body.actors).toEqual([])
    })

    it('pages through those they left.', async () => {
      for (const who of ['bob', 'carol', 'eve'] as const) {
        await send('hal', LEAVE, { actor: did[who] })
      }
      const first = await call('hal', LIST_LEFT, { limit: 2 })
      expect(first.body.actors).toHaveLength(2)
      const rest = await call('hal', LIST_LEFT, {
        limit: 2,
        cursor: first.body.cursor,
      })
      expect(rest.body.cursor).toBeUndefined()
      const all = [...first.body.actors, ...rest.body.actors].map(
        (actor: Body) => actor.did as string,
      )
      expect(all.sort()).toEqual([did.bob, did.carol, did.eve].sort())
    })
  })

  describe('choosing', () => {
    it('offers the mutuals who can be chosen and says which are.', async () => {
      const body = await offered()
      const shown = Object.fromEntries(
        body.mutuals.map((one: Body) => [
          one.actor.did,
          { closeFriend: one.closeFriend, record: one.record },
        ]),
      )
      expect(shown).toEqual({
        [did.bob]: { closeFriend: true, record: entry.bob },
        [did.carol]: { closeFriend: false },
        [did.dan]: { closeFriend: true, record: entry.dan },
        [did.eve]: { closeFriend: true, record: entry.eve },
      })
      // Frank and Gina are not offered, and their records still count.
      expect(body.count).toBe(5)
    })

    it('finds one by name, and pages.', async () => {
      const found = await offered({ q: 'caro' })
      expect(found.mutuals.map((one: Body) => one.actor.did)).toEqual([
        did.carol,
      ])
      expect(found.count).toBeUndefined()
      const first = await offered({ limit: 3 })
      const rest = await offered({ limit: 3, cursor: first.cursor })
      expect(first.mutuals).toHaveLength(3)
      expect(rest.mutuals).toHaveLength(1)
      expect(rest.cursor).toBeUndefined()
    })

    it('says nothing of the choices of another.', async () => {
      const res = await call('bob', GET_CLOSE_FRIENDS, {})
      expect(res.body.count).toBe(0)
      expect(
        res.body.mutuals.every((one: Body) => !one.closeFriend && !one.record),
      ).toBe(true)
    })
  })

  describe('being told of being chosen', () => {
    const sent: number[] = []
    const tell = async (who: Name, recordUri: string) => {
      const { id } = await network.bsky.db.db
        .insertInto('notification')
        .values({
          did: did[who],
          author: did.alice,
          recordUri,
          recordCid:
            'bafyreiclp443lavogvhj3d2ob2cxbfuscni2k5jk7bebjzg7khl3esabwq',
          reason: ADDED as never,
          reasonSubject: null,
          sortAt: at(50),
        })
        .returning('id')
        .executeTakeFirstOrThrow()
      sent.push(id)
    }
    const told = async (who: Name, optIn = true, reason = ADDED) => {
      const opted: Record<string, string> = optIn ? { audiences: '1' } : {}
      const res = await call(who, NOTIFS, { limit: 100, ...opted })
      expect(res.status).toBe(200)
      return (res.body.notifications as Body[]).filter(
        (one) => one.reason === reason,
      )
    }
    const grouped = async (who: Name, nsid: string, optIn = true) => {
      const opted: Record<string, string> = optIn ? { audiences: '1' } : {}
      const res = await call(who, nsid, { limit: 50, ...opted })
      expect(res.status).toBe(200)
      return (res.body.groups as Body[])
        .map((group) => group.kind as Body)
        .filter(
          (kind) =>
            kind.$type === `${OUR_GROUPED}#closeFriendAddedNotification`,
        )
    }
    const tellOfQuote = async (quote: Written, by: Name) => {
      const { id } = await network.bsky.db.db
        .insertInto('notification')
        .values({
          did: did.hal,
          author: did[by],
          recordUri: quote.uri,
          recordCid: quote.cid,
          reason: 'quote',
          reasonSubject: halPublic.uri,
          sortAt: at(51),
        })
        .returning('id')
        .executeTakeFirstOrThrow()
      sent.push(id)
    }
    const unread = async (who: Name, optIn: boolean) =>
      (await call(who, UNREAD, optIn ? { audiences: '1' } : {})).body
        .count as number

    beforeAll(async () => {
      for (const who of ['bob', 'dan', 'frank', 'gina'] as const) {
        await tell(who, entry[who])
      }
      // A row for a choice of someone else, and one for no choice at all.
      await tell('carol', entry.bob)
      await tell('hal', `${lists}/${did.alice}/${CLOSE_FRIEND}/${did.hal}`)
      await tellOfQuote(p.quotesHal, 'bob')
      await tellOfQuote(p.mutualsQuoteHal, 'alice')
    })

    afterAll(async () => {
      await network.bsky.db.db
        .deleteFrom('notification')
        .where('id', 'in', sent)
        .execute()
    })

    it('reaches a close friend, from the one who chose them.', async () => {
      const [one, ...more] = await told('bob')
      expect(more).toEqual([])
      expect(one).toMatchObject({
        uri: entry.bob,
        reason: ADDED,
        author: { did: did.alice },
      })
      expect(one.record).toEqual({
        $type: 'app.bsky.notification.defs#recordDeleted',
      })
      expect(await unread('bob', true)).toBe((await unread('bob', false)) + 1)
    })

    it('is grouped alone, with the one who chose them.', async () => {
      for (const nsid of [GROUPED, OUR_GROUPED]) {
        const [one, ...more] = await grouped('bob', nsid)
        expect(more, nsid).toEqual([])
        expect(one.actor, nsid).toBe(did.alice)
        expect(await grouped('bob', nsid, false), nsid).toEqual([])
        for (const who of ['carol', 'frank', 'gina', 'hal'] as const) {
          expect(await grouped(who, nsid), `${nsid} ${who}`).toEqual([])
        }
      }
    })

    it('reaches no one who is not that close friend now.', async () => {
      for (const who of ['carol', 'frank', 'gina', 'hal'] as const) {
        expect(await told(who), who).toEqual([])
      }
      for (const who of ['carol', 'frank', 'gina'] as const) {
        expect(await unread(who, true), who).toBe(await unread(who, false))
      }
      // Hal is told of the one quote written for mutuals, and of nothing else.
      expect(await unread('hal', true)).toBe((await unread('hal', false)) + 1)
      expect(await told('bob', false)).toEqual([])
    })

    it('does not tell one quoted from a post for close friends.', async () => {
      const quotes = await told('hal', true, 'quote')
      expect(quotes.map((one) => one.uri)).toEqual([p.mutualsQuoteHal.uri])
    })

    it('is gone for one who left, and back when they undo it.', async () => {
      await send('dan', LEAVE, { actor: did.alice })
      expect(await told('dan')).toEqual([])
      expect(await grouped('dan', OUR_GROUPED)).toEqual([])
      await send('dan', LEAVE, { actor: did.alice, left: false })
      expect(await told('dan')).toHaveLength(1)
      expect(await grouped('dan', OUR_GROUPED)).toHaveLength(1)
    })
  })

  describe('the rule for apps', () => {
    it('is the one written last, in every space of its owner.', async () => {
      const rule = (block: string[]) => ({
        block,
        createdAt: new Date().toISOString(),
      })
      await putRecord(mutuals, 'alice', APPS, rule([THEIRS]), 'self')
      for (const space of [mutuals, closeFriends, lists]) {
        const { appsJson } = await facts(space, 'bob')
        expect(JSON.parse(appsJson).block, space).toEqual([THEIRS])
      }
      await new Promise((resolve) => setTimeout(resolve, 5))
      await putRecord(closeFriends, 'alice', APPS, rule([]), 'self')
      for (const space of [mutuals, closeFriends, lists]) {
        const { appsJson } = await facts(space, 'bob')
        expect(JSON.parse(appsJson).block, space).toEqual([])
      }
    })

    it('is dated by the time it names, however that is written.', async () => {
      const dated = (createdAt: string, block: string[]) => ({
        block,
        createdAt,
      })
      const blocked = async () =>
        JSON.parse((await facts(closeFriends, 'bob')).appsJson).block
      const put = (space: string, createdAt: string, block: string[]) =>
        putRecord(space, 'alice', APPS, dated(createdAt, block), 'self')

      await put(closeFriends, '2030-01-01T00:00:00Z', [])
      await put(mutuals, '2030-01-01T00:00:00.500Z', [THEIRS])
      expect(await blocked()).toEqual([THEIRS])

      await put(closeFriends, '2030-01-01T02:00:00+01:00', [])
      await put(mutuals, '2030-01-01T01:30:00Z', [THEIRS])
      expect(await blocked()).toEqual([THEIRS])

      await put(lists, 'never', [])
      expect(await blocked()).toEqual([THEIRS])
    })
  })
})
