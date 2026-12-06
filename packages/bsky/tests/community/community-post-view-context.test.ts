import { beforeEach, describe, expect, it, vi } from 'vitest'
import { verifySpaceMedia } from '../../src/api/community/blacksky/space-media-signing.js'
import { canViewCommunityPost } from '../../src/api/community/blacksky/tenant-gate.js'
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
        getCommunityPostRepostCount: vi.fn().mockResolvedValue({ count: 2 }),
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

  it("counts a space post's reposts within its own space", async () => {
    const view = await buildCommunityPostView(
      ctx,
      hydrateCtx,
      row(tenantSpace),
      0,
      'did:plc:viewer',
    )

    expect(view).toMatchObject({
      repostCount: 2,
      viewer: { repost: 'at://did:plc:viewer/app.bsky.feed.repost/3m2repost' },
    })
    expect(ctx.dataplane.getCommunityPostRepostCount).toHaveBeenCalledWith({
      uri: row().uri,
    })
    expect(ctx.dataplane.getInteractionCounts).not.toHaveBeenCalled()
  })

  describe('video inside recordWithMedia', () => {
    const videoRow = (spaceUri?: string) => ({
      ...row(spaceUri),
      embed: JSON.stringify({
        $type: 'app.bsky.embed.recordWithMedia',
        record: {
          record: { uri: 'at://did:plc:x/app.bsky.feed.post/3k', cid: 'bafyq' },
        },
        media: {
          $type: 'app.bsky.embed.video',
          video: { ref: { $link: 'bafyvideo' }, size: 10 },
        },
      }),
    })

    beforeEach(() => {
      ctx.views.videoUriBuilder = {
        playlist: ({ did, cid }: any) =>
          `https://video.example/${did}/${cid}/p.m3u8`,
        thumbnail: ({ did, cid }: any) =>
          `https://video.example/${did}/${cid}/t.jpg`,
      }
      ctx.cfg = {
        communityMediaSigningSecret: 'secret',
        communityMediaSigningWindowSeconds: 100,
        communityMediaBucketEndpoint: 'https://objects.example',
        communityMediaBucketRegion: 'us-east-1',
        communityMediaBucketName: 'blobs',
        communityMediaBucketAccessKeyId: 'access',
        communityMediaBucketSecretAccessKey: 'secret',
      }
      ctx.dataplane.getCommunityPost = vi.fn().mockResolvedValue({})
      ctx.hydrator.getPostsAndThreadgates = vi.fn()
    })

    it('signs the space video for a viewer of the space', async () => {
      const view = await buildCommunityPostView(
        ctx,
        hydrateCtx,
        videoRow(tenantSpace),
        0,
        'did:plc:viewer',
      )
      const media = (view?.embed as any)?.media
      const url = new URL(media.playlist)
      expect(
        verifySpaceMedia(
          tenantSpace,
          'did:plc:author',
          'bafyvideo',
          Number(url.searchParams.get('exp')),
          url.searchParams.get('sig') ?? '',
          undefined,
          'secret',
        ),
      ).toBe(true)
    })

    it('builds nothing, so signs nothing, for someone who cannot view it', async () => {
      vi.mocked(canViewCommunityPost).mockResolvedValueOnce(false)
      await expect(
        buildCommunityPostView(
          ctx,
          hydrateCtx,
          videoRow(tenantSpace),
          0,
          'did:plc:outsider',
        ),
      ).resolves.toBeUndefined()
    })
  })
})
