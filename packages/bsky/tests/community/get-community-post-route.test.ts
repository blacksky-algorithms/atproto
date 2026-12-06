import { beforeEach, describe, expect, it, vi } from 'vitest'
import getCommunityPostRoute from '../../src/api/community/blacksky/feed/getCommunityPost.js'
import { clearTenantGateCaches } from '../../src/api/community/blacksky/tenant-gate.js'

const SPACE = 'at:space/did:plc:tenant/community.blacksky.feed/private'
const POST = `${SPACE}/did:plc:alice/app.bsky.feed.post/3kpost`
const VIEWER = 'did:plc:viewer'
const MANAGING_APP_DID = 'did:web:feeds.example.com'

const post = () => ({
  uri: POST,
  cid: 'bafyreiacsg6vsw7ppwbnowzsdgstulhrwftirtcnvkcbnfgvhwjrnzfmsu',
  creator: 'did:plc:alice',
  text: 'private',
  createdAt: '2026-08-18T00:00:00.000Z',
  indexedAt: '2026-08-18T00:00:00.000Z',
  spaceUri: SPACE,
})

const mockNetwork = () => {
  const calls: string[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: URL | string) => {
      const url = String(input)
      calls.push(url)
      if (url.includes('community.blacksky.space.checkAccess')) {
        return new Response(JSON.stringify({ allowed: true }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        })
      }
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
  return calls
}

const makeCtx = () => ({
  cfg: { serverDid: 'did:web:appview.test' },
  signingKey: {
    did: () => 'did:key:zQ3s',
    jwtAlg: 'ES256K',
    sign: async () => new Uint8Array(64),
  },
  idResolver: {
    did: {
      resolve: async (did: string) => ({
        id: did,
        service: [
          {
            id: `#${did === 'did:plc:tenant' ? 'atproto_pds' : 'bsky_fg'}`,
            type: 'x',
            serviceEndpoint:
              did === 'did:plc:tenant'
                ? 'https://pds.example.com'
                : 'https://feeds.example.com',
          },
        ],
      }),
    },
  },
  reqLabelers: () => ({ dids: [], redact: new Set<string>() }),
  hydrator: {
    createContext: async (value: any) => ({ ...value, copy: () => value }),
    hydrateProfilesBasic: async () => ({}),
    label: {
      getLabelsForSubjects: async () => ({
        get: () => undefined,
        getBySubject: () => [],
      }),
    },
  },
  views: {
    actorIsNoHosted: () => false,
    profileBasic: () => ({ did: 'did:plc:alice', handle: 'alice.test' }),
    selfLabels: () => [],
    imgUriBuilder: { getPresetUri: () => '' },
    videoUriBuilder: { playlist: () => '', thumbnail: () => '' },
  },
  dataplane: {
    getCommunityPost: vi.fn(async () => ({ post: post() })),
    getCommunityPostReplyCount: async () => ({ count: 0 }),
    getCommunityPostLikeCount: async () => ({ count: 0 }),
    getCommunityPostRepostCount: async () => ({ count: 1 }),
    getCommunityPostQuoteCount: async () => ({ count: 0 }),
    getCommunityPostViewerLike: async () => ({ likeUri: '' }),
    getInteractionCounts: async () => ({ reposts: [4] }),
    getRepostsByActorAndSubjects: async () => ({
      uris: [`at://${VIEWER}/app.bsky.feed.repost/3krepost`],
    }),
    checkCommunityMembership: vi.fn(async () => ({ isMember: false })),
  },
  authVerifier: { standard: {} },
})

const registerHandler = (ctx: any) => {
  let captured: any
  getCommunityPostRoute(
    { add: (_lex: unknown, config: any) => (captured = config) } as any,
    ctx,
  )
  return () =>
    captured.handler({
      params: { uri: POST },
      auth: { credentials: { iss: VIEWER } },
      req: { headers: {} },
    })
}

describe('getCommunityPost', () => {
  beforeEach(() => {
    clearTenantGateCaches()
    vi.stubEnv('COMMUNITY_SPACE_MANAGING_APP', `${MANAGING_APP_DID}#bsky_fg`)
    vi.unstubAllGlobals()
  })

  it('authorizes a space parent through the space gate, not legacy membership', async () => {
    const calls = mockNetwork()
    const ctx = makeCtx()

    const res = await registerHandler(ctx)()

    expect(res.body.post.$type).toBe(
      'community.blacksky.feed.defs#spacePostView',
    )
    expect(ctx.dataplane.checkCommunityMembership).not.toHaveBeenCalled()
    expect(ctx.dataplane.getCommunityPost).toHaveBeenCalledWith({
      uri: POST,
      allowedSpaceUris: [SPACE],
    })
    expect(calls.filter((url) => url.includes('checkAccess'))).toHaveLength(1)
  })

  it('serializes the space repost count and viewer repost of a space post', async () => {
    mockNetwork()
    const ctx = makeCtx()

    const res = await registerHandler(ctx)()

    expect(res.body.post).toMatchObject({
      repostCount: 1,
      viewer: { repost: `at://${VIEWER}/app.bsky.feed.repost/3krepost` },
    })
  })

  it('serializes the repost count and viewer repost of a legacy post', async () => {
    const ctx = makeCtx()
    const stub = `at://did:plc:alice/community.blacksky.feed.post/3kstub`
    ctx.dataplane.checkCommunityMembership.mockResolvedValue({ isMember: true })
    ctx.dataplane.getCommunityPost.mockResolvedValue({
      post: { ...post(), uri: stub, spaceUri: '' },
    })
    let captured: any
    getCommunityPostRoute(
      { add: (_lex: unknown, config: any) => (captured = config) } as any,
      ctx as any,
    )

    const res = await captured.handler({
      params: { uri: stub },
      auth: { credentials: { iss: VIEWER } },
      req: { headers: {} },
    })
    const wire = JSON.parse(JSON.stringify(res.body))

    expect(wire.post).toMatchObject({
      $type: 'community.blacksky.feed.defs#spacePostView',
      uri: stub,
      repostCount: 4,
      viewer: { repost: `at://${VIEWER}/app.bsky.feed.repost/3krepost` },
    })
    expect(wire.post).not.toHaveProperty('bookmarkCount')
  })
})
