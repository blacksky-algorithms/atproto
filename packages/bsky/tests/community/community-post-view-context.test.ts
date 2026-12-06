import { beforeEach, describe, expect, it, vi } from 'vitest'
import { buildCommunityPostView } from '../../src/api/community/blacksky/views/communityPostView.js'

const hydrateCtx = { copy: () => ({}) }

vi.mock('../../src/api/community/blacksky/tenant-gate.js', () => ({
  canViewCommunityPost: vi.fn().mockResolvedValue(true),
}))

const tenantSpace =
  'at:space/did:plc:tenant/community.blacksky.feed/private-community'

describe(buildCommunityPostView, () => {
  let ctx: any

  beforeEach(() => {
    ctx = {
      hydrator: {
        hydrateProfilesBasic: vi.fn().mockResolvedValue({}),
        label: {
          getLabelsForSubjects: vi.fn().mockResolvedValue({
            get: () => undefined,
            getBySubject: vi.fn().mockReturnValue([]),
          }),
        },
      },
      views: {
        actorIsNoHosted: () => false,
        profileBasic: vi.fn().mockReturnValue({
          did: 'did:plc:author',
          handle: 'author.test',
          labels: [],
        }),
        selfLabels: () => [],
        imgUriBuilder: {},
        videoUriBuilder: {},
      },
      dataplane: {
        getCommunityPostReplyCount: vi.fn().mockResolvedValue({ count: 0 }),
        getCommunityPostLikeCount: vi.fn().mockResolvedValue({ count: 0 }),
        getCommunityPostQuoteCount: vi.fn().mockResolvedValue({ count: 0 }),
        getCommunityPostViewerLike: vi.fn().mockResolvedValue({ likeUri: '' }),
        getInteractionCounts: vi.fn().mockResolvedValue({ reposts: [3] }),
        getRepostsByActorAndSubjects: vi.fn().mockResolvedValue({
          uris: ['at://did:plc:viewer/app.bsky.feed.repost/3m2repost'],
        }),
      },
    }
  })

  const row = (spaceUri?: string) => ({
    uri: 'at://did:plc:author/community.blacksky.feed.post/3m2post',
    cid: 'bafyrecordcid',
    creator: 'did:plc:author',
    text: 'hello',
    createdAt: '2026-08-06T12:00:00.000Z',
    indexedAt: '2026-08-06T12:00:01.000Z',
    spaceUri,
  })

  it('exposes the space a post lives in', async () => {
    await expect(
      buildCommunityPostView(ctx, hydrateCtx, row(tenantSpace)),
    ).resolves.toMatchObject({ communitySpace: tenantSpace })
  })

  it('does not change the legacy Blacksky post view shape', async () => {
    const view = await buildCommunityPostView(ctx, hydrateCtx, row())

    expect(view).not.toHaveProperty('communitySpace')
  })

  it('reports the repost count and the viewer repost of a legacy post', async () => {
    const view = await buildCommunityPostView(
      ctx,
      hydrateCtx,
      row(),
      0,
      'did:plc:viewer',
    )

    expect(view).toMatchObject({
      repostCount: 3,
      viewer: { repost: 'at://did:plc:viewer/app.bsky.feed.repost/3m2repost' },
    })
    expect(ctx.dataplane.getInteractionCounts).toHaveBeenCalledWith({
      refs: [
        { uri: 'at://did:plc:author/community.blacksky.feed.post/3m2post' },
      ],
    })
    expect(ctx.dataplane.getRepostsByActorAndSubjects).toHaveBeenCalledWith({
      actorDid: 'did:plc:viewer',
      refs: [
        { uri: 'at://did:plc:author/community.blacksky.feed.post/3m2post' },
      ],
    })
  })

  it('reads no viewer repost without a viewer', async () => {
    ctx.dataplane.getRepostsByActorAndSubjects.mockResolvedValue({ uris: [''] })
    const view = await buildCommunityPostView(ctx, hydrateCtx, row())

    expect(view?.repostCount).toBe(3)
    expect(view).not.toHaveProperty('viewer')
    expect(ctx.dataplane.getRepostsByActorAndSubjects).not.toHaveBeenCalled()
  })

  it('leaves a space post without a repost count or viewer repost', async () => {
    const view = await buildCommunityPostView(
      ctx,
      hydrateCtx,
      row(tenantSpace),
      0,
      'did:plc:viewer',
    )

    expect(view?.repostCount).toBe(0)
    expect(view).not.toHaveProperty('viewer')
    expect(ctx.dataplane.getInteractionCounts).not.toHaveBeenCalled()
    expect(ctx.dataplane.getRepostsByActorAndSubjects).not.toHaveBeenCalled()
  })
})
