import { sql } from 'kysely'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { TID } from '@atproto/common'
import { type SeedClient, TestNetwork } from '@atproto/dev-env'
import type { DidString, HandleString } from '@atproto/syntax'
import { countWithin } from '../../src/data-plane/server/routes/audience.js'

const TYPE = 'community.blacksky.audience'
const CHECK_ACCESS = 'com.atproto.managedspace.checkAccess'
const LIST_SPACES = 'community.blacksky.audience.listSpaces'
const ENSURE = 'community.blacksky.audience.ensure'
const GET_SPACE = 'community.blacksky.audience.getSpace'
const GET_MUTUALS = 'community.blacksky.audience.getMutuals'
const LIST_APPS = 'community.blacksky.audience.listApps'
const DETACH_QUOTE = 'community.blacksky.audience.detachQuote'
const CID = 'bafyreiacsg6vsw7ppwbnowzsdgstulhrwftirtcnvkcbnfgvhwjrnzfmsu'

const OUR_APP = 'https://ours.example/client-metadata.json'
const THEIR_APP = 'https://theirs.example/client-metadata.json'
const BAD_APP = 'https://bad.example/client-metadata.json'
const OTHER_APP = 'https://other.example/client-metadata.json'

const NAMES = [
  'alice',
  'bob',
  'carol',
  'dan',
  'eve',
  'frank',
  'gina',
  'hal',
  'syncer',
] as const
type Name = (typeof NAMES)[number]

const mutualsSpace = (did: string, skey = 'mutuals') =>
  `at:space/${did}/${TYPE}/${skey}`

describe('audience spaces', () => {
  let network: TestNetwork
  let sc: SeedClient
  let did: Record<Name, DidString>
  let modDid: DidString
  let managingApp: string
  let aliceSpace: string

  const settings = {
    BSKY_AUDIENCE_ENABLED: 'true',
    BSKY_AUDIENCE_SYNCER_CLIENT_IDS: OUR_APP,
    BSKY_AUDIENCE_BLOCKED_APPS: BAD_APP,
  }

  const xrpc = async (
    nsid: string,
    headers: Record<string, string>,
    opts: { params?: Record<string, unknown>; body?: unknown } = {},
  ) => {
    const url = new URL(`/xrpc/${nsid}`, network.bsky.url)
    for (const [name, value] of Object.entries(opts.params ?? {})) {
      url.searchParams.set(name, String(value))
    }
    const res = await fetch(url, {
      method: opts.body ? 'POST' : 'GET',
      headers: opts.body
        ? { ...headers, 'content-type': 'application/json' }
        : headers,
      body: opts.body ? JSON.stringify(opts.body) : undefined,
    })
    return { status: res.status, body: await res.json() }
  }

  const as = (who: Name, nsid: string) => network.serviceHeaders(did[who], nsid)

  const ensure = async (who: Name, space: string, app = managingApp) =>
    xrpc(ENSURE, await as(who, ENSURE), {
      body: { space, managingApp: app },
    })

  const getSpace = async (who: Name, actor: string) =>
    xrpc(GET_SPACE, await as(who, GET_SPACE), { params: { actor } })

  const checkAccess = async (
    space: string,
    params: { repo?: string; clientId?: string } = {},
    token: { iss?: string; aud?: string; lxm?: string } = {},
  ) => {
    const owner = space.split('/')[1]
    const headers = await network.serviceHeaders(
      token.iss ?? owner,
      token.lxm ?? CHECK_ACCESS,
      token.aud ?? managingApp,
    )
    return xrpc(CHECK_ACCESS, headers, { params: { space, ...params } })
  }

  const access = async (
    space: string,
    params: { repo?: string; clientId?: string } = {},
  ) => {
    const res = await checkAccess(space, params)
    expect(res.status).toBe(200)
    return res.body
  }

  const rows = (table: 'audience_writer' | 'audience_app_request') =>
    network.bsky.db.db
      .selectFrom(table)
      .selectAll()
      .orderBy('spaceUri')
      .execute()

  const setApps = async (
    space: string,
    rule: Record<string, unknown> | null,
  ) => {
    const owner = space.split('/')[1]
    const uri = `${space}/${owner}/${TYPE}.apps/self`
    await network.bsky.db.db
      .deleteFrom('space_record')
      .where('uri', '=', uri)
      .execute()
    if (!rule) return
    await network.bsky.db.db
      .insertInto('space_record')
      .values({
        uri,
        cid: CID,
        spaceUri: space,
        did: owner,
        collection: `${TYPE}.apps`,
        rkey: 'self',
        rev: TID.nextStr(),
        json: JSON.stringify({ $type: `${TYPE}.apps`, ...rule }),
        source: 'did:web:syncer.test',
        indexedAt: new Date().toISOString(),
      })
      .execute()
  }

  const mutual = async (a: Name, b: Name) => {
    await sc.follow(did[a], did[b])
    await sc.follow(did[b], did[a])
  }

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_tests_audience',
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
    await sc.createProfile(did.frank, 'Franklin', 'frank')
    modDid = network.bsky.ctx.cfg.modServiceDid
    managingApp = `${network.bsky.serverDid}#blacksky_audience`
    aliceSpace = mutualsSpace(did.alice)

    await mutual('alice', 'bob')
    await sc.follow(did.carol, did.alice)
    await mutual('alice', 'dan')
    await sc.block(did.dan, did.alice)
    await mutual('alice', 'eve')
    const blocked = await sc.createList(did.alice, 'blocked', 'mod')
    await sc.addToList(did.alice, did.eve, blocked)
    await sc.agent.app.bsky.graph.listblock.create(
      { repo: did.alice },
      { subject: blocked.uriStr, createdAt: new Date().toISOString() },
      sc.getHeaders(did.alice),
    )
    await mutual('alice', 'frank')
    await mutual('alice', 'gina')
    await network.processAll()

    // An entry in Alice's list that she did not write blocks nobody.
    await network.bsky.db.db
      .insertInto('list_item')
      .values({
        uri: `at://${did.carol}/app.bsky.graph.listitem/forged`,
        cid: CID,
        creator: did.carol,
        subjectDid: did.bob,
        listUri: blocked.uriStr,
        createdAt: new Date().toISOString(),
        indexedAt: new Date().toISOString(),
      })
      .execute()

    Object.assign(process.env, settings, {
      BSKY_AUDIENCE_SYNCER_DIDS: did.syncer,
    })
  })

  afterAll(async () => {
    for (const name of [
      ...Object.keys(settings),
      'BSKY_AUDIENCE_SYNCER_DIDS',
    ]) {
      delete process.env[name]
    }
    await network?.close()
  })

  describe('when audiences are switched off', () => {
    beforeAll(() => {
      delete process.env.BSKY_AUDIENCE_ENABLED
    })
    afterAll(() => {
      process.env.BSKY_AUDIENCE_ENABLED = 'true'
    })

    it('offers people nothing.', async () => {
      const answers = [
        await ensure('alice', aliceSpace),
        await getSpace('alice', did.alice),
        await xrpc(GET_MUTUALS, await as('alice', GET_MUTUALS)),
        await xrpc(LIST_APPS, await as('alice', LIST_APPS)),
        await xrpc(DETACH_QUOTE, await as('alice', DETACH_QUOTE), {
          body: { post: `${aliceSpace}/${did.alice}/app.bsky.feed.post/a` },
        }),
      ]
      expect(answers.map((answer) => answer.status)).toEqual([
        501, 501, 501, 501, 501,
      ])
      expect(
        await network.bsky.db.db.selectFrom('audience_space').execute(),
      ).toEqual([])
    })

    it('still answers a server that hosts a space.', async () => {
      expect(await access(aliceSpace, { repo: did.alice })).toEqual({
        read: true,
        write: true,
      })
      expect(await access(aliceSpace, { repo: did.bob })).toEqual({
        read: false,
        write: false,
      })
    })
  })

  describe('registering a space', () => {
    it('makes it the current one, and can be repeated.', async () => {
      const first = await ensure('alice', aliceSpace)
      expect(first).toEqual({
        status: 200,
        body: {
          space: aliceSpace,
          did: did.alice,
          audience: 'mutuals',
          managingApp,
          createdAt: expect.stringMatching(/^\d{4}-\d\d-\d\dT.*\.\d{3}Z$/),
        },
      })
      const again = await ensure('alice', aliceSpace)
      expect(again).toEqual(first)
    })

    it('records the service the space now names.', async () => {
      const other = 'did:web:other.example#audience'
      expect((await ensure('alice', aliceSpace, other)).body.managingApp).toBe(
        other,
      )
      expect((await ensure('alice', aliceSpace)).body.managingApp).toBe(
        managingApp,
      )
    })

    it.each([
      ['of another account', () => mutualsSpace(did.bob)],
      [
        'of another type',
        () => `at:space/${did.alice}/community.blacksky.feed/mutuals`,
      ],
      ['with another key', () => mutualsSpace(did.alice, 'friends')],
      [
        'with a key that ends in no timestamp',
        () => mutualsSpace(did.alice, 'mutuals-next'),
      ],
      [
        'with more after the timestamp',
        () => mutualsSpace(did.alice, `mutuals-${TID.nextStr()}-x`),
      ],
      [
        'in the old style of address',
        () => `at://${did.alice}/space/${TYPE}/mutuals`,
      ],
      [
        'that is a record',
        () => `${mutualsSpace(did.alice)}/${did.alice}/app.bsky.feed.post/a`,
      ],
      ['that is not an address', () => 'mutuals'],
    ])('refuses a space %s.', async (_name, space) => {
      expect(await ensure('alice', space())).toMatchObject({
        status: 400,
        body: { error: 'InvalidSpace' },
      })
    })

    it.each(['', 'did:web:other.example', 'https://other.example#audience'])(
      'refuses the managing service "%s".',
      async (app) => {
        expect(await ensure('alice', aliceSpace, app)).toMatchObject({
          status: 400,
          body: { error: 'InvalidSpace' },
        })
      },
    )

    it('replaces the current space with one under a new key, for good.', async () => {
      const first = mutualsSpace(did.hal)
      const second = mutualsSpace(did.hal, `mutuals-${TID.nextStr()}`)
      expect((await ensure('hal', first)).status).toBe(200)
      expect((await ensure('hal', second)).body.space).toBe(second)
      expect((await getSpace('hal', did.hal)).body.space).toBe(second)
      expect(await ensure('hal', first)).toMatchObject({
        status: 400,
        body: { error: 'RetiredSpace' },
      })
      expect((await getSpace('hal', did.hal)).body.space).toBe(second)
      expect(
        await network.bsky.db.db
          .selectFrom('audience_space')
          .select(['uri', 'active'])
          .where('did', '=', did.hal)
          .orderBy('createdAt')
          .execute(),
      ).toEqual([
        { uri: first, active: false },
        { uri: second, active: true },
      ])
    })

    it('does not replace a space that is taken down.', async () => {
      const current = (await getSpace('hal', did.hal)).body.space
      const next = mutualsSpace(did.hal, `mutuals-${TID.nextStr()}`)
      const takedowns = network.bsky.db.db
      await takedowns
        .insertInto('space_takedown')
        .values({
          uri: current,
          takedownRef: 'TEST',
          createdAt: new Date().toISOString(),
        })
        .execute()
      try {
        expect(await ensure('hal', next)).toMatchObject({
          status: 400,
          body: { error: 'InvalidRequest' },
        })
        expect((await ensure('hal', current)).body.space).toBe(current)
        expect((await getSpace('hal', did.hal)).body.space).toBe(current)
        expect(
          await takedowns
            .selectFrom('audience_space')
            .select('uri')
            .where('uri', '=', next)
            .execute(),
        ).toEqual([])
      } finally {
        await takedowns
          .deleteFrom('space_takedown')
          .where('uri', '=', current)
          .execute()
      }
    })

    it('ends with one current space when two arrive at once.', async () => {
      const spaces = [1, 2, 3, 4].map(() =>
        mutualsSpace(did.syncer, `mutuals-${TID.nextStr()}`),
      )
      const answers = await Promise.all(
        spaces.map((space) => ensure('syncer', space)),
      )
      expect(answers.map((answer) => answer.status)).toEqual([
        200, 200, 200, 200,
      ])
      const current = await network.bsky.db.db
        .selectFrom('audience_space')
        .select('uri')
        .where('did', '=', did.syncer)
        .where('active', '=', true)
        .execute()
      expect(current).toHaveLength(1)
      expect((await getSpace('syncer', did.syncer)).body.space).toBe(
        current[0].uri,
      )
    })
  })

  describe('finding the space of someone', () => {
    it.each(['alice', 'bob', 'frank'] as const)(
      'tells %s, who may read it.',
      async (who) => {
        expect(await getSpace(who, did.alice)).toMatchObject({
          status: 200,
          body: { space: aliceSpace, did: did.alice },
        })
      },
    )

    it.each([
      ['carol', 'only follows her'],
      ['dan', 'blocks her'],
      ['eve', 'is on a list she blocks'],
      ['hal', 'is a stranger'],
    ] as const)('tells %s nothing, who %s.', async (who, _why) => {
      expect(await getSpace(who, did.alice)).toEqual({
        status: 400,
        body: { error: 'NotFound', message: 'Space not found' },
      })
    })

    it('says the same of someone with no space.', async () => {
      expect(await getSpace('alice', did.bob)).toEqual({
        status: 400,
        body: { error: 'NotFound', message: 'Space not found' },
      })
    })
  })

  describe('the rule, asked about many at once', () => {
    const allowed = async (pairs: [string, string][]) =>
      (
        await network.bsky.ctx.dataplane.getAudienceAccess({
          pairs: pairs.map(([spaceUri, did]) => ({ spaceUri, did })),
        })
      ).allowed

    it('answers each pair in the order asked.', async () => {
      const halFirst = mutualsSpace(did.hal)
      expect(
        await allowed([
          [aliceSpace, did.bob],
          [aliceSpace, did.carol],
          [aliceSpace, did.alice],
          [aliceSpace, did.dan],
          [aliceSpace, did.eve],
          [aliceSpace, did.frank],
          [aliceSpace, 'did:plc:nobody'],
          [aliceSpace, ''],
          [mutualsSpace(did.bob), did.alice],
          [halFirst, did.hal],
          [aliceSpace, did.gina],
        ]),
      ).toEqual([
        true,
        false,
        true,
        false,
        false,
        true,
        false,
        false,
        false,
        false,
        true,
      ])
      expect(await allowed([])).toEqual([])
    })

    it.each([
      ['is deactivated', { upstreamStatus: 'deactivated' }],
      ['is taken down', { takedownRef: 'TEST' }],
    ])(
      'hides a space from everyone while its owner %s.',
      async (_name, state) => {
        const set = (to: Record<string, string | null>) =>
          network.bsky.db.db
            .updateTable('actor')
            .set(to)
            .where('did', '=', did.alice)
            .execute()
        await set(state)
        expect(
          await allowed([
            [aliceSpace, did.bob],
            [aliceSpace, did.alice],
          ]),
        ).toEqual([false, false])
        await set({ upstreamStatus: null, takedownRef: null })
        expect(await allowed([[aliceSpace, did.bob]])).toEqual([true])
      },
    )

    it('hides it from a reader who is not active, and counts "active".', async () => {
      const set = (upstreamStatus: string | null) =>
        network.bsky.db.db
          .updateTable('actor')
          .set({ upstreamStatus })
          .where('did', '=', did.bob)
          .execute()
      await set('suspended')
      expect(await allowed([[aliceSpace, did.bob]])).toEqual([false])
      await set('active')
      expect(await allowed([[aliceSpace, did.bob]])).toEqual([true])
      await set('')
      expect(await allowed([[aliceSpace, did.bob]])).toEqual([true])
      await set(null)
    })
  })

  describe('listing spaces for a syncer', () => {
    const list = async (who: Name, params: Record<string, unknown> = {}) =>
      xrpc(LIST_SPACES, await as(who, LIST_SPACES), { params })

    const current = async () =>
      (
        await network.bsky.db.db
          .selectFrom('audience_space')
          .select('uri')
          .where('active', '=', true)
          .orderBy('uri')
          .execute()
      ).map((row) => ({ space: row.uri }))

    it('lists every current space, and none that was replaced.', async () => {
      const spaces = await current()
      expect(spaces).toHaveLength(3)
      expect(await list('syncer')).toEqual({ status: 200, body: { spaces } })
    })

    it('pages through them in order.', async () => {
      const spaces = await current()
      const seen: unknown[] = []
      let cursor: string | undefined
      for (let page = 0; page < spaces.length; page++) {
        const res = await list('syncer', {
          limit: 1,
          ...(cursor && { cursor }),
        })
        expect(res.body.spaces).toHaveLength(1)
        seen.push(...res.body.spaces)
        cursor = res.body.cursor
        const isLast = page === spaces.length - 1
        expect(cursor).toBe(isLast ? undefined : res.body.spaces[0].space)
      }
      expect(seen).toEqual(spaces)
      expect(
        await list('syncer', { limit: 1, cursor: spaces.at(-1)?.space }),
      ).toEqual({ status: 200, body: { spaces: [] } })
    })

    it('keeps to the type and owner asked for.', async () => {
      expect((await list('syncer', { spaceType: TYPE })).body.spaces).toEqual(
        await current(),
      )
      expect(
        (await list('syncer', { spaceType: 'community.blacksky.feed' })).body,
      ).toEqual({ spaces: [] })
      expect(
        (await list('syncer', { spaceDid: did.alice })).body.spaces,
      ).toEqual([{ space: aliceSpace }])
    })

    it('refuses anyone who is not a syncer we chose.', async () => {
      expect(await list('alice')).toMatchObject({
        status: 401,
        body: { error: 'UntrustedIss' },
      })
      expect(
        await xrpc(LIST_SPACES, await as('syncer', GET_SPACE)),
      ).toMatchObject({ status: 401 })
      expect(
        await xrpc(
          LIST_SPACES,
          await network.serviceHeaders(
            did.syncer,
            LIST_SPACES,
            `${network.bsky.serverDid}#blacksky_audience`,
          ),
        ),
      ).toMatchObject({ status: 401, body: { error: 'BadJwtAudience' } })
      expect(
        await xrpc(LIST_SPACES, {
          ...network.bsky.adminAuthHeaders(),
          'appview-as-did': did.syncer,
        }),
      ).toMatchObject({ status: 401 })
      expect(await xrpc(LIST_SPACES, {})).toMatchObject({ status: 401 })
    })
  })

  describe('answering the server that hosts a space', () => {
    it('lets the owner read and write.', async () => {
      expect(await access(aliceSpace, { repo: did.alice })).toEqual({
        read: true,
        write: true,
      })
    })

    it('lets a mutual write, and read through an app that says who it is.', async () => {
      expect(await access(aliceSpace, { repo: did.bob })).toEqual({
        read: false,
        write: true,
      })
      expect(
        await access(aliceSpace, { repo: did.bob, clientId: THEIR_APP }),
      ).toEqual({ read: true, write: true })
      expect(
        await access(aliceSpace, { repo: did.bob, clientId: BAD_APP }),
      ).toEqual({ read: false, write: true })
    })

    it.each(['carol', 'dan', 'eve', 'hal'] as const)(
      'refuses %s, who is not a mutual.',
      async (who) => {
        expect(
          await access(aliceSpace, { repo: did[who], clientId: THEIR_APP }),
        ).toEqual({ read: false, write: false })
      },
    )

    it('remembers who was let in, and which apps asked.', async () => {
      expect(await rows('audience_writer')).toEqual([
        {
          spaceUri: aliceSpace,
          did: did.bob,
          createdAt: expect.any(String),
        },
      ])
      const asked = await network.bsky.db.db
        .selectFrom('audience_app_request')
        .select(['spaceUri', 'clientId', 'allowed'])
        .orderBy('clientId')
        .execute()
      expect(asked).toEqual([
        { spaceUri: aliceSpace, clientId: BAD_APP, allowed: false },
        { spaceUri: aliceSpace, clientId: THEIR_APP, allowed: true },
      ])
    })

    it('keeps the time an app last asked within the hour.', async () => {
      const lastAsked = async () =>
        (
          await network.bsky.db.db
            .selectFrom('audience_app_request')
            .select(['firstAskedAt', 'lastAskedAt'])
            .where('clientId', '=', THEIR_APP)
            .executeTakeFirstOrThrow()
        ).lastAskedAt
      const before = await lastAsked()
      await access(aliceSpace, { repo: did.bob, clientId: THEIR_APP })
      expect(await lastAsked()).toBe(before)

      const old = '2026-01-01T00:00:00.000Z'
      await network.bsky.db.db
        .updateTable('audience_app_request')
        .set({ lastAskedAt: old })
        .where('clientId', '=', THEIR_APP)
        .execute()
      await access(aliceSpace, { repo: did.bob, clientId: THEIR_APP })
      expect((await lastAsked()) > before).toBe(true)
    })

    it('lets our syncer read without naming an account, and nobody else.', async () => {
      expect(await access(aliceSpace, { clientId: OUR_APP })).toEqual({
        read: true,
        write: false,
      })
      expect(await access(aliceSpace, { clientId: THEIR_APP })).toEqual({
        read: false,
        write: false,
      })
      expect(await access(aliceSpace)).toEqual({ read: false, write: false })
    })

    it('follows the apps the owner chose.', async () => {
      const bobVia = (clientId: string) =>
        access(aliceSpace, { repo: did.bob, clientId })

      await setApps(aliceSpace, { block: [THEIR_APP, OUR_APP] })
      expect(await bobVia(THEIR_APP)).toEqual({ read: false, write: true })
      expect(await access(aliceSpace, { clientId: OUR_APP })).toEqual({
        read: false,
        write: false,
      })

      await setApps(aliceSpace, { allow: [BAD_APP] })
      expect(await bobVia(BAD_APP)).toEqual({ read: true, write: true })

      await setApps(aliceSpace, { onlyAllowed: true, allow: [OUR_APP] })
      expect(await bobVia(THEIR_APP)).toEqual({ read: false, write: true })
      expect(await bobVia(OUR_APP)).toEqual({ read: true, write: true })

      await setApps(aliceSpace, null)
      expect(await bobVia(THEIR_APP)).toEqual({ read: true, write: true })
      expect(
        await network.bsky.db.db
          .selectFrom('audience_app_request')
          .select(['clientId', 'allowed'])
          .orderBy('clientId')
          .execute(),
      ).toEqual([
        { clientId: BAD_APP, allowed: true },
        { clientId: OUR_APP, allowed: true },
        { clientId: THEIR_APP, allowed: true },
      ])
    })

    it('ignores an app rule written by someone else in the space.', async () => {
      const uri = `${aliceSpace}/${did.bob}/${TYPE}.apps/self`
      await network.bsky.db.db
        .insertInto('space_record')
        .values({
          uri,
          cid: CID,
          spaceUri: aliceSpace,
          did: did.bob,
          collection: `${TYPE}.apps`,
          rkey: 'self',
          rev: TID.nextStr(),
          json: JSON.stringify({ allow: [BAD_APP] }),
          source: 'did:web:syncer.test',
          indexedAt: new Date().toISOString(),
        })
        .execute()
      expect(
        await access(aliceSpace, { repo: did.bob, clientId: BAD_APP }),
      ).toEqual({ read: false, write: true })
    })

    it('lets the moderation account write, until the owner blocks it.', async () => {
      const now = new Date().toISOString()
      const follow = (creator: string, subjectDid: string) => ({
        uri: `at://${creator}/app.bsky.graph.follow/moderation`,
        cid: CID,
        creator,
        subjectDid,
        createdAt: now,
        indexedAt: now,
      })
      await network.bsky.db.db
        .insertInto('follow')
        .values([follow(did.alice, modDid), follow(modDid, did.alice)])
        .execute()
      const { allowed } = await network.bsky.ctx.dataplane.getAudienceAccess({
        pairs: [{ spaceUri: aliceSpace, did: modDid }],
      })
      expect(allowed).toEqual([true])
      expect(
        await access(aliceSpace, { repo: modDid, clientId: THEIR_APP }),
      ).toEqual({ read: false, write: true })
      await sc.block(did.alice, modDid)
      await network.processAll()
      expect(await access(aliceSpace, { repo: modDid })).toEqual({
        read: false,
        write: false,
      })
      expect((await rows('audience_writer')).map((row) => row.did)).toEqual([
        did.bob,
      ])
    })

    it('lets someone who stops being a mutual keep writing, not reading.', async () => {
      const gina = { repo: did.gina, clientId: THEIR_APP }
      expect(await access(aliceSpace, gina)).toEqual({
        read: true,
        write: true,
      })
      await sc.unfollow(did.gina, did.alice)
      await network.processAll()
      expect(await access(aliceSpace, gina)).toEqual({
        read: false,
        write: true,
      })
      expect((await getSpace('gina', did.alice)).status).toBe(400)
    })

    it('refuses someone who was never let in, once they are no mutual.', async () => {
      const frank = { repo: did.frank, clientId: THEIR_APP }
      await sc.unfollow(did.alice, did.frank)
      await network.processAll()
      expect(await access(aliceSpace, frank)).toEqual({
        read: false,
        write: false,
      })
      await sc.follow(did.alice, did.frank)
      await network.processAll()
    })

    it('answers about a space nobody registered, for its owner alone.', async () => {
      const space = mutualsSpace(did.bob)
      expect(await access(space, { repo: did.bob })).toEqual({
        read: true,
        write: true,
      })
      expect(
        await access(space, { repo: did.alice, clientId: THEIR_APP }),
      ).toEqual({ read: false, write: false })
      expect(await access(space, { clientId: OUR_APP })).toEqual({
        read: false,
        write: false,
      })
      expect(
        (await rows('audience_app_request')).filter(
          (row) => row.spaceUri === space,
        ),
      ).toEqual([])
    })

    it('answers the same when addressed by its DID alone.', async () => {
      const res = await checkAccess(
        aliceSpace,
        { repo: did.alice },
        { aud: network.bsky.serverDid },
      )
      expect(res).toEqual({ status: 200, body: { read: true, write: true } })
    })

    it.each([
      [
        'signed by someone other than the owner',
        () => ({ iss: did.bob }),
        'UntrustedIss',
      ],
      [
        'meant for another service',
        () => ({ aud: 'did:web:other.example#blacksky_audience' }),
        'BadJwtAudience',
      ],
      [
        'meant for another service of ours',
        () => ({ aud: `${network.bsky.serverDid}#bsky_appview` }),
        'BadJwtAudience',
      ],
      [
        'made for another method',
        () => ({ lxm: LIST_SPACES }),
        'BadJwtLexiconMethod',
      ],
    ])('refuses a token %s.', async (_name, token, error) => {
      expect(
        await checkAccess(aliceSpace, { repo: did.alice }, token()),
      ).toMatchObject({ status: 401, body: { error } })
    })

    it('refuses a request with no token.', async () => {
      expect(
        await xrpc(CHECK_ACCESS, {}, { params: { space: aliceSpace } }),
      ).toMatchObject({ status: 401 })
    })

    it.each([
      [
        'of another type',
        () => `at:space/${did.alice}/community.blacksky.feed/mutuals`,
      ],
      ['with another key', () => mutualsSpace(did.alice, 'friends')],
      [
        'in the old style of address',
        () => `at://${did.alice}/space/${TYPE}/mutuals`,
      ],
    ])('does not answer for a space %s.', async (_name, space) => {
      expect(
        await xrpc(
          CHECK_ACCESS,
          await network.serviceHeaders(did.alice, CHECK_ACCESS, managingApp),
          { params: { space: space() } },
        ),
      ).toMatchObject({ status: 400, body: { error: 'InvalidSpace' } })
    })

    it('refuses an app name too long to keep.', async () => {
      const clientId = `https://long.example/${'a'.repeat(2048)}`
      expect(
        await checkAccess(aliceSpace, { repo: did.bob, clientId }),
      ).toMatchObject({ status: 400 })
    })
  })

  describe('listing the apps that may read', () => {
    const OLD = '2026-01-01T00:00:00.000Z'

    const apps = async (who: Name, params: Record<string, unknown> = {}) => {
      const res = await xrpc(LIST_APPS, await as(who, LIST_APPS), { params })
      expect(res.status).toBe(200)
      return res.body as {
        apps: { clientId: string; grantedAt: string }[]
        cursor?: string
      }
    }

    const listed = async (who: Name) =>
      (await apps(who)).apps.map((app) => app.clientId)

    const ask = (clientId: string) =>
      access(aliceSpace, { repo: did.bob, clientId })

    const request = (clientId: string) =>
      network.bsky.db.db
        .updateTable('audience_app_request')
        .where('spaceUri', '=', aliceSpace)
        .where('clientId', '=', clientId)

    beforeAll(async () => {
      await setApps(aliceSpace, null)
      await network.bsky.db.db.deleteFrom('audience_app_request').execute()
      for (const app of [THEIR_APP, OTHER_APP, BAD_APP]) {
        await ask(app)
      }
    })

    it('lists the apps that were let read, and since when, to the owner alone.', async () => {
      const page = await apps('alice')
      expect(page.cursor).toBeUndefined()
      expect(page.apps.map((app) => app.clientId)).toEqual([
        OTHER_APP,
        THEIR_APP,
      ])
      for (const app of page.apps) {
        expect(new Date(app.grantedAt).toISOString()).toBe(app.grantedAt)
      }
      expect(await apps('bob')).toEqual({ apps: [] })
    })

    it('leaves out an app the owner has blocked since it last asked.', async () => {
      await setApps(aliceSpace, { block: [THEIR_APP] })
      expect(await listed('alice')).toEqual([OTHER_APP])
      await setApps(aliceSpace, { onlyAllowed: true, allow: [THEIR_APP] })
      expect(await listed('alice')).toEqual([THEIR_APP])
      await setApps(aliceSpace, null)
      expect(await listed('alice')).toEqual([OTHER_APP, THEIR_APP])
    })

    it('keeps the time while an app goes on asking.', async () => {
      await request(THEIR_APP)
        .set({ allowedAt: OLD, lastAskedAt: OLD })
        .execute()
      await ask(THEIR_APP)
      const [, theirs] = (await apps('alice')).apps
      expect(theirs).toEqual({ clientId: THEIR_APP, grantedAt: OLD })
    })

    it('gives the time an app was let back in, not the first time.', async () => {
      await setApps(aliceSpace, { block: [THEIR_APP] })
      await ask(THEIR_APP)
      await setApps(aliceSpace, null)
      expect(await listed('alice')).toEqual([OTHER_APP])

      await ask(THEIR_APP)
      const [, theirs] = (await apps('alice')).apps
      expect(theirs.clientId).toBe(THEIR_APP)
      expect(theirs.grantedAt > OLD).toBe(true)
    })

    it('pages through them.', async () => {
      const first = await apps('alice', { limit: 1 })
      expect(first).toMatchObject({
        apps: [{ clientId: OTHER_APP }],
        cursor: OTHER_APP,
      })
      const second = await apps('alice', { limit: 1, cursor: first.cursor })
      expect(second.apps.map((app) => app.clientId)).toEqual([THEIR_APP])
      expect(second.cursor).toBeUndefined()
    })

    it('lists none for a space that is no longer current.', async () => {
      const current = (active: boolean) =>
        network.bsky.db.db
          .updateTable('audience_space')
          .set({ active })
          .where('uri', '=', aliceSpace)
          .execute()
      await current(false)
      expect(await listed('alice')).toEqual([])
      await current(true)
      expect(await listed('alice')).toEqual([OTHER_APP, THEIR_APP])
    })
  })

  describe('listing mutuals', () => {
    const mutuals = async (who: Name, params: Record<string, unknown> = {}) => {
      const res = await xrpc(GET_MUTUALS, await as(who, GET_MUTUALS), {
        params,
      })
      expect(res.status).toBe(200)
      return {
        ...res.body,
        mutuals: res.body.mutuals.map((profile) => profile.did),
      }
    }

    it('lists who may read, newest follow first, with how many.', async () => {
      expect(await mutuals('alice')).toEqual({
        mutuals: [did.frank, did.bob],
        count: 2,
      })
      expect(await mutuals('bob')).toEqual({ mutuals: [did.alice], count: 1 })
      expect(await mutuals('carol')).toEqual({ mutuals: [], count: 0 })
    })

    it('leaves the count out when counting takes too long.', async () => {
      const db = network.bsky.db as unknown as Parameters<typeof countWithin>[0]
      const slow = (txn: typeof db) =>
        sql`select pg_sleep(5)`.execute(txn.db).then(() => 1)
      expect(await countWithin(db, 50, slow)).toBeUndefined()
      expect(await countWithin(db, 5000, async () => 3)).toBe(3)
      await expect(
        countWithin(db, 5000, (txn) =>
          sql`select 1 / 0`.execute(txn.db).then(() => 1),
        ),
      ).rejects.toMatchObject({ code: '22012' })
    })

    it('says of each that the caller follows them.', async () => {
      const res = await xrpc(GET_MUTUALS, await as('frank', GET_MUTUALS))
      expect(res.body.mutuals).toMatchObject([
        {
          did: did.alice,
          handle: 'alice.test',
          viewer: {
            following: expect.stringContaining(did.frank),
            followedBy: expect.stringContaining(did.alice),
          },
        },
      ])
    })

    it('pages through them.', async () => {
      const first = await mutuals('alice', { limit: 1 })
      expect(first).toEqual({
        mutuals: [did.frank],
        count: 2,
        cursor: expect.any(String),
      })
      const second = await mutuals('alice', { limit: 1, cursor: first.cursor })
      expect(second).toEqual({ mutuals: [did.bob] })
    })

    it.each([
      ['part of a handle', 'OB.te', ['bob']],
      ['part of a display name', 'rankl', ['frank']],
      ['text in both', 'e', ['frank', 'bob']],
      ['text in neither', 'zzz', []],
      ['a wildcard, taken as text', '%', []],
      ['an underscore, taken as text', 'b_b', []],
    ] as const)('finds them by %s.', async (_name, q, expected) => {
      expect(await mutuals('alice', { q })).toEqual({
        mutuals: expected.map((name) => did[name]),
      })
    })
  })

  describe('detaching a quote', () => {
    let quoted: string
    let quoting: string
    const detached = () =>
      network.bsky.db.db
        .selectFrom('detached_quote')
        .select(['postUri', 'quoteUri', 'did'])
        .execute()
    const detach = async (who: Name, body: Record<string, unknown>) =>
      xrpc(DETACH_QUOTE, await as(who, DETACH_QUOTE), { body })

    beforeAll(async () => {
      quoted = (await sc.post(did.carol, 'in public')).ref.uriStr
      quoting = `${aliceSpace}/${did.alice}/app.bsky.feed.post/quoting`
      const now = new Date().toISOString()
      const post = {
        cid: CID,
        spaceUri: aliceSpace,
        creator: did.alice,
        createdAt: now,
        indexedAt: now,
      }
      await network.bsky.db.db
        .insertInto('space_post')
        .values([
          { ...post, uri: quoting, quoteUri: quoted, quoteCid: CID },
          {
            ...post,
            uri: `${aliceSpace}/${did.alice}/app.bsky.feed.post/plain`,
          },
        ])
        .execute()
    })

    it('lets the person quoted detach their post, more than once.', async () => {
      expect(await detach('carol', { post: quoting })).toEqual({
        status: 200,
        body: {},
      })
      expect(await detach('carol', { post: quoting, detached: true })).toEqual({
        status: 200,
        body: {},
      })
      expect(await detached()).toEqual([
        { postUri: quoting, quoteUri: quoted, did: did.carol },
      ])
    })

    it('lets them attach it again.', async () => {
      expect(await detach('carol', { post: quoting, detached: false })).toEqual(
        { status: 200, body: {} },
      )
      expect(await detached()).toEqual([])
    })

    it.each([
      ['someone else', 'bob', () => quoting],
      ['the author of the quoting post', 'alice', () => quoting],
      [
        'a post that quotes nothing',
        'carol',
        () => `${aliceSpace}/${did.alice}/app.bsky.feed.post/plain`,
      ],
      [
        'a post that does not exist',
        'carol',
        () => `${aliceSpace}/${did.alice}/app.bsky.feed.post/none`,
      ],
    ] as const)('answers the same for %s.', async (_name, who, post) => {
      for (const isDetached of [true, false]) {
        expect(
          await detach(who, { post: post(), detached: isDetached }),
        ).toEqual({
          status: 400,
          body: { error: 'NotFound', message: 'Post not found' },
        })
      }
      expect(await detached()).toEqual([])
    })
  })
})
