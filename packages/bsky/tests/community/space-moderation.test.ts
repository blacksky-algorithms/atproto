import { type IncomingMessage, type Server, createServer } from 'node:http'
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
import { type SeedClient, TestNetwork, usersSeed } from '@atproto/dev-env'
import communityRoutes from '../../src/data-plane/server/routes/community.js'
import type { Database } from '../../src/index.js'

const SPACE_DID = 'did:plc:blacksky'
const SPACE = `at:space/${SPACE_DID}/community.blacksky.feed/blacksky`
const OTHER = 'at:space/did:plc:tenant/community.blacksky.feed/other'
const CID = 'bafyreiacsg6vsw7ppwbnowzsdgstulhrwftirtcnvkcbnfgvhwjrnzfmsu'
const ACORN_KEY = 'test-acorn-auth-key'
const MANAGING_APP_DID = 'did:web:managing.test'
const REASON_SPAM = 'com.atproto.moderation.defs#reasonSpam'

type Captured = {
  method: string
  path: string
  headers: IncomingMessage['headers']
  body: any
}

const spacePostUri = (did: string, rkey: string, space = SPACE) =>
  `${space}/${did}/app.bsky.feed.post/${rkey}`

describe('space moderation and self-delete', () => {
  let network: TestNetwork
  let sc: SeedClient
  let db: Database
  let routes: any
  let stub: Server
  let stubUrl: string
  let alice: string
  let bob: string
  let carol: string
  const requests: Captured[] = []
  const members = new Set<string>()
  let managingAppDown = false
  let acornStatus = 200
  let acornBody: Record<string, unknown> = {}

  const acornCalls = () =>
    requests.filter((r) => r.path.startsWith('/communities/'))
  const ozoneCalls = () =>
    requests.filter((r) => r.path.includes('tools.ozone.'))

  const startStub = async () => {
    stub = createServer(async (req, res) => {
      const chunks: Buffer[] = []
      for await (const chunk of req) chunks.push(chunk as Buffer)
      const text = Buffer.concat(chunks).toString()
      const url = new URL(req.url ?? '/', 'http://stub')
      requests.push({
        method: req.method ?? '',
        path: url.pathname,
        headers: req.headers,
        body: text ? JSON.parse(text) : undefined,
      })
      const reply = (status: number, body: unknown) => {
        res.writeHead(status, { 'content-type': 'application/json' })
        res.end(JSON.stringify(body))
      }
      if (url.pathname === '/xrpc/community.blacksky.space.checkAccess') {
        if (managingAppDown) return reply(503, { error: 'Unavailable' })
        const did = url.searchParams.get('did') ?? ''
        return reply(200, { allowed: members.has(did) })
      }
      if (url.pathname.startsWith('/communities/')) {
        return reply(acornStatus, acornBody)
      }
      return reply(200, { id: 1 })
    })
    await new Promise<void>((resolve) => stub.listen(0, '127.0.0.1', resolve))
    stubUrl = `http://127.0.0.1:${(stub.address() as AddressInfo).port}`
  }

  beforeAll(async () => {
    await startStub()
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_space_moderation',
    })
    sc = network.getSeedClient()
    await usersSeed(sc)
    await network.processAll()
    db = network.bsky.db
    routes = communityRoutes(db, undefined)
    alice = sc.dids.alice
    bob = sc.dids.bob
    carol = sc.dids.carol
    Object.assign(network.bsky.ctx.peerModConfig, {
      ozoneUrl: stubUrl,
      ozoneAuth: 'Basic test',
    })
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
    vi.stubEnv('COMMUNITY_SPACE_MANAGING_APP', `${MANAGING_APP_DID}#bsky_fg`)
    vi.stubEnv('COMMUNITY_ACCESS_CACHE_TTL_MS', '1')
    vi.stubEnv('ACORN_AUTH_URL', `${stubUrl}/`)
    vi.stubEnv('ACORN_AUTH_API_KEY', ACORN_KEY)
    requests.length = 0
    members.clear()
    managingAppDown = false
    acornStatus = 200
    acornBody = {}
    await db.pool.query('DELETE FROM community_post')
    await db.pool.query('DELETE FROM peer_mod_label')
    await db.pool.query('DELETE FROM actor_badge')
  })

  afterEach(() => {
    vi.unstubAllEnvs()
  })

  afterAll(async () => {
    vi.restoreAllMocks()
    await network?.close()
    await new Promise((resolve) => stub?.close(resolve))
  })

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

  const projectPost = async (
    author: string,
    rkey: string,
    opts: { space?: string; replyTo?: string } = {},
  ) => {
    const space = opts.space ?? SPACE
    const reply = opts.replyTo
      ? {
          root: { uri: opts.replyTo, cid: CID },
          parent: { uri: opts.replyTo, cid: CID },
        }
      : undefined
    await routes.projectCommunityRecords({
      ops: [
        {
          spaceUri: space,
          author,
          uri: spacePostUri(author, rkey, space),
          cid: CID,
          revision: '1',
          operation: 'create',
          collection: 'app.bsky.feed.post',
          actionUri: '',
          allowedNotificationDids: [],
          recordJson: JSON.stringify({
            text: rkey,
            createdAt: new Date().toISOString(),
            reply,
          }),
        },
      ],
    })
    return spacePostUri(author, rkey, space)
  }

  const insertLegacy = async (did: string, rkey: string) => {
    const now = new Date().toISOString()
    const uri = `at://${did}/community.blacksky.feed.post/${rkey}`
    await db.pool.query(
      `INSERT INTO community_post (uri, cid, rkey, creator, text, "createdAt", "indexedAt")
       VALUES ($1, $2, $3::varchar, $4, $3::text, $5, $5)`,
      [uri, CID, rkey, did, now],
    )
    return uri
  }

  const grantPeerMod = (did: string) =>
    db.pool.query(
      `INSERT INTO actor_badge ("did", "badge", "issuedBy") VALUES ($1, 'peer-moderator', $1)`,
      [did],
    )

  describe('createSpaceReport', () => {
    const report = (did: string, subject: Record<string, unknown>) =>
      xrpc(did, 'community.blacksky.moderation.createSpaceReport', {
        subject,
        reasonType: REASON_SPAM,
        reason: 'spam link',
      })

    it('files a member report with Acorn Auth, never Ozone', async () => {
      const uri = await projectPost(alice, 'reported')
      members.add(bob)
      const createdAt = new Date().toISOString()
      acornBody = { id: 42, status: 'open', createdAt }

      const res = await report(bob, { uri })

      expect(res).toEqual({
        status: 200,
        body: {
          id: 42,
          reasonType: REASON_SPAM,
          reason: 'spam link',
          subject: { uri, cid: CID },
          reportedBy: bob,
          createdAt,
        },
      })
      const [call] = acornCalls()
      expect(acornCalls()).toHaveLength(1)
      expect(call.method).toBe('POST')
      expect(call.path).toBe(
        `/communities/${encodeURIComponent(SPACE_DID)}/space-reports`,
      )
      expect(call.headers['x-acorn-auth-key']).toBe(ACORN_KEY)
      expect(call.headers['content-type']).toBe('application/json')
      expect(call.body).toEqual({
        spaceUri: SPACE,
        subjectUri: uri,
        subjectCid: CID,
        authorDid: alice,
        reporterDid: bob,
        reasonType: REASON_SPAM,
        reason: 'spam link',
      })
      expect(ozoneCalls()).toEqual([])
    })

    it('refuses a caller who cannot read the space', async () => {
      const uri = await projectPost(alice, 'reported')

      const res = await report(carol, { uri, cid: CID })

      expect(res.status).toBe(401)
      expect(acornCalls()).toEqual([])
    })

    it('fails closed with a 5xx when the managing app is down (I-2)', async () => {
      const uri = await projectPost(alice, 'reported')
      members.add(bob)
      managingAppDown = true

      const res = await report(bob, { uri, cid: CID })

      expect(res.status).toBeGreaterThanOrEqual(500)
      expect(acornCalls()).toEqual([])
    })

    it('propagates an Acorn Auth failure as a 5xx', async () => {
      const uri = await projectPost(alice, 'reported')
      members.add(bob)
      acornStatus = 500

      const res = await report(bob, { uri, cid: CID })

      expect(res.status).toBeGreaterThanOrEqual(500)
      expect(acornCalls()).toHaveLength(1)
    })

    it('rejects an empty reasonType before calling Acorn Auth', async () => {
      const uri = await projectPost(alice, 'reported')
      members.add(bob)

      const res = await xrpc(
        bob,
        'community.blacksky.moderation.createSpaceReport',
        { subject: { uri }, reasonType: '' },
      )

      expect(res.status).toBe(400)
      expect(requests).toEqual([])
    })

    it('forwards only contract fields to Acorn Auth', async () => {
      const uri = await projectPost(alice, 'reported')
      members.add(bob)
      acornBody = { id: 7, status: 'open', createdAt: new Date().toISOString() }

      const res = await xrpc(
        bob,
        'community.blacksky.moderation.createSpaceReport',
        {
          subject: { uri },
          reasonType: REASON_SPAM,
          spaceUri: OTHER,
          reporterDid: alice,
          status: 'closed',
        },
      )

      expect(res.status).toBe(200)
      expect(acornCalls()[0].body).toEqual({
        spaceUri: SPACE,
        subjectUri: uri,
        subjectCid: CID,
        authorDid: alice,
        reporterDid: bob,
        reasonType: REASON_SPAM,
      })
    })

    it('rejects legacy, bare space and missing subjects', async () => {
      members.add(bob)
      const legacy = await insertLegacy(alice, 'legacy')

      await expect(report(bob, { uri: legacy })).resolves.toMatchObject({
        status: 400,
        body: { error: 'InvalidSubject' },
      })
      await expect(report(bob, { uri: SPACE })).resolves.toMatchObject({
        status: 400,
      })
      await expect(
        report(bob, { uri: spacePostUri(alice, 'missing') }),
      ).resolves.toMatchObject({ status: 400, body: { error: 'PostNotFound' } })
      expect(acornCalls()).toEqual([])
    })
  })

  describe('peer-mod labels on space posts (I-4)', () => {
    it('writes and deletes the label through Acorn Auth, never Ozone', async () => {
      const uri = await projectPost(alice, 'labeled')
      await grantPeerMod(bob)
      acornBody = { uri: 'at:space/label', cid: CID, rkey: '3klabel' }

      const applied = await xrpc(
        bob,
        'community.blacksky.moderation.applyLabel',
        {
          subjectUri: uri,
          subjectCid: CID,
          val: 'spam',
          reason: 'link farm',
        },
      )
      expect(applied).toEqual({
        status: 200,
        body: { val: 'spam', subjectUri: uri },
      })

      acornBody = {}
      const removed = await xrpc(
        bob,
        'community.blacksky.moderation.removeLabel',
        { subjectUri: uri, val: 'spam', reason: 'mistake' },
      )
      expect(removed.status).toBe(200)

      const path = `/communities/${encodeURIComponent(SPACE_DID)}/space-labels`
      const [write, erase] = acornCalls()
      expect(acornCalls()).toHaveLength(2)
      expect(write).toMatchObject({ method: 'POST', path })
      expect(write.headers['x-acorn-auth-key']).toBe(ACORN_KEY)
      expect(write.body).toEqual({
        space: SPACE,
        subjectUri: uri,
        subjectCid: CID,
        val: 'spam',
        actorDid: bob,
        reason: 'link farm',
      })
      expect(erase).toMatchObject({ method: 'DELETE', path })
      expect(erase.headers['x-acorn-auth-key']).toBe(ACORN_KEY)
      expect(erase.body).toEqual({
        space: SPACE,
        rkey: '3klabel',
        subjectUri: uri,
        val: 'spam',
        actorDid: bob,
        reason: 'mistake',
      })
      expect(ozoneCalls()).toEqual([])

      const { rows } = await db.pool.query(
        `SELECT "ozoneEventId", "negationOzoneEventId", "negatedAt" FROM peer_mod_label WHERE "subjectUri" = $1`,
        [uri],
      )
      expect(rows).toEqual([
        {
          ozoneEventId: '3klabel',
          negationOzoneEventId: '3klabel',
          negatedAt: expect.any(String),
        },
      ])
    })

    it('forwards only contract fields when the caller smuggles extra keys', async () => {
      const uri = await projectPost(alice, 'labeled')
      await grantPeerMod(bob)
      acornBody = { uri: 'at:space/label', cid: CID, rkey: '3klabel' }

      const res = await xrpc(bob, 'community.blacksky.moderation.applyLabel', {
        subjectUri: uri,
        subjectCid: CID,
        val: 'spam',
        exp: '2000-01-01T00:00:00.000Z',
        space: OTHER,
        actorDid: alice,
      })

      expect(res.status).toBe(200)
      expect(acornCalls()[0].body).toEqual({
        space: SPACE,
        subjectUri: uri,
        subjectCid: CID,
        val: 'spam',
        actorDid: bob,
      })
    })

    it('keeps the label active when Acorn Auth refuses the delete', async () => {
      const uri = await projectPost(alice, 'labeled')
      await grantPeerMod(bob)
      acornBody = { uri: 'at:space/label', cid: CID, rkey: '3klabel' }
      await xrpc(bob, 'community.blacksky.moderation.applyLabel', {
        subjectUri: uri,
        subjectCid: CID,
        val: 'spam',
      })
      acornStatus = 500

      const res = await xrpc(bob, 'community.blacksky.moderation.removeLabel', {
        subjectUri: uri,
        val: 'spam',
      })

      expect(res.status).toBeGreaterThanOrEqual(500)
      const { rows } = await db.pool.query(
        'SELECT "negatedAt" FROM peer_mod_label WHERE "subjectUri" = $1',
        [uri],
      )
      expect(rows).toEqual([{ negatedAt: null }])
    })

    it('never deletes a label for a caller who did not apply it or lacks the badge', async () => {
      const uri = await projectPost(alice, 'labeled')
      await grantPeerMod(bob)
      await grantPeerMod(carol)
      acornBody = { uri: 'at:space/label', cid: CID, rkey: '3klabel' }
      await xrpc(bob, 'community.blacksky.moderation.applyLabel', {
        subjectUri: uri,
        subjectCid: CID,
        val: 'spam',
      })
      const unlabel = (did: string) =>
        xrpc(did, 'community.blacksky.moderation.removeLabel', {
          subjectUri: uri,
          val: 'spam',
        })

      await expect(unlabel(carol)).resolves.toMatchObject({
        status: 400,
        body: { error: 'LabelNotOwned' },
      })
      await expect(unlabel(alice)).resolves.toMatchObject({ status: 401 })
      expect(acornCalls().filter((call) => call.method === 'DELETE')).toEqual(
        [],
      )
    })

    it('records nothing when Acorn Auth refuses the label', async () => {
      const uri = await projectPost(alice, 'labeled')
      await grantPeerMod(bob)
      acornStatus = 403

      const res = await xrpc(bob, 'community.blacksky.moderation.applyLabel', {
        subjectUri: uri,
        subjectCid: CID,
        val: 'spam',
      })

      expect(res.status).toBeGreaterThanOrEqual(500)
      const { rows } = await db.pool.query('SELECT 1 FROM peer_mod_label')
      expect(rows).toEqual([])
    })

    it('refuses callers without the badge and subjects outside the Blacksky space', async () => {
      const uri = await projectPost(alice, 'labeled')
      const other = await projectPost(alice, 'other', { space: OTHER })
      const label = (did: string, subjectUri: string) =>
        xrpc(did, 'community.blacksky.moderation.applyLabel', {
          subjectUri,
          subjectCid: CID,
          val: 'spam',
        })

      await expect(label(bob, uri)).resolves.toMatchObject({ status: 401 })
      await grantPeerMod(bob)
      await expect(label(bob, other)).resolves.toMatchObject({
        status: 400,
        body: { error: 'InvalidSubject' },
      })
      await expect(label(bob, SPACE)).resolves.toMatchObject({ status: 400 })
      expect(acornCalls()).toEqual([])
      expect(ozoneCalls()).toEqual([])
    })
  })

  describe('space self-delete (I-9, Design Gap G)', () => {
    const remove = (did: string, uri: string) =>
      xrpc(did, 'community.blacksky.feed.deletePost', { uri })

    it('lets a removed member delete their own space post', async () => {
      const root = await insertLegacy(carol, 'root')
      const uri = await projectPost(alice, 'mine', { replyTo: root })

      await expect(remove(alice, uri)).resolves.toMatchObject({ status: 200 })

      const post = await routes.getCommunityPost({
        uri,
        allowedSpaceUris: [SPACE],
      })
      const timeline = await routes.getCommunityTimeline({
        limit: 10,
        cursor: '',
      })
      const replies = await routes.getCommunityPostReplies({
        parentUri: root,
        limit: 10,
        allowedSpaceUris: [SPACE],
      })
      expect(post.post).toBeUndefined()
      expect(timeline.posts.map((p: any) => p.uri)).toEqual([root])
      expect(replies.posts).toEqual([])
    })

    it("refuses anyone else's delete and leaves the row", async () => {
      const uri = await projectPost(alice, 'mine')
      members.add(bob)

      await expect(remove(bob, uri)).resolves.toMatchObject({ status: 400 })
      await expect(remove(carol, uri)).resolves.toMatchObject({ status: 400 })

      const post = await routes.getCommunityPost({
        uri,
        allowedSpaceUris: [SPACE],
      })
      expect(post.post?.uri).toBe(uri)
    })

    it('refuses a post outside the Blacksky space', async () => {
      const uri = await projectPost(alice, 'elsewhere', { space: OTHER })

      await expect(remove(alice, uri)).resolves.toMatchObject({ status: 400 })

      const post = await routes.getCommunityPost({
        uri,
        allowedSpaceUris: [OTHER],
      })
      expect(post.post?.uri).toBe(uri)
    })
  })
})
