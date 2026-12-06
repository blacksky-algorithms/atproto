import { beforeEach, describe, expect, it, vi } from 'vitest'
import { Hydrator } from '../../src/hydration/hydrator.js'
import { Labels } from '../../src/hydration/label.js'
import { HydrationMap } from '../../src/hydration/util.js'

const legacyUri = 'at://did:plc:alice/community.blacksky.feed.post/legacy'
const spaceUri = 'at:space/did:plc:tenant/community.blacksky.feed/private'
const tenantUri = `${spaceUri}/did:plc:alice/app.bsky.feed.post/tenant`

describe('community notification hydration gate', () => {
  let dataplane: any
  let hydrator: Hydrator

  beforeEach(() => {
    dataplane = {
      getCommunityPost: vi.fn(async ({ uri }) => ({
        post: {
          uri,
          cid: 'bafytest',
          creator: 'did:plc:alice',
          text: uri === legacyUri ? 'legacy' : 'tenant',
          createdAt: new Date().toISOString(),
          indexedAt: new Date().toISOString(),
          spaceUri: uri === tenantUri ? spaceUri : '',
        },
      })),
    }
    hydrator = new Hydrator(dataplane, [], {
      debugFieldAllowedDids: new Set(),
      featureGatesClient: {} as any,
    })
  })

  it('carries the resolved space decision into notification hydration', async () => {
    const result = await (hydrator as any).fetchCommunityPostsForNotifs([
      legacyUri,
      tenantUri,
    ])

    expect([...result.keys()]).toEqual([legacyUri, tenantUri])
    expect(dataplane.getCommunityPost).toHaveBeenCalledWith(
      expect.objectContaining({ uri: legacyUri, allowedSpaceUris: [] }),
    )
    expect(dataplane.getCommunityPost).toHaveBeenCalledWith(
      expect.objectContaining({
        uri: tenantUri,
        allowedSpaceUris: [spaceUri],
      }),
    )
  })

  it('keeps space records out of public notification lookups', async () => {
    const publicPost = 'at://did:plc:bob/app.bsky.feed.post/public'
    const spaceLike = `${spaceUri}/did:plc:bob/app.bsky.feed.like/like`
    const h = hydrator as any
    h.feed = {
      getPosts: vi.fn(async () => new HydrationMap()),
      getLikes: vi.fn(async () => new HydrationMap()),
      getReposts: vi.fn(async () => new HydrationMap()),
      getThreadgatesForPosts: vi.fn(async () => new HydrationMap()),
      getThreadMutes: vi.fn(async () => new Map()),
    }
    h.graph = {
      getFollows: vi.fn(async () => new HydrationMap()),
      getVerifications: vi.fn(async () => new HydrationMap()),
    }
    h.label = { getLabelsForSubjects: vi.fn(async () => new Labels()) }
    h.hydrateProfiles = vi.fn(async () => ({}))

    await hydrator.hydrateNotifications(
      [
        { uri: publicPost, reason: 'mention' },
        { uri: tenantUri, reason: 'reply', reasonSubject: tenantUri },
        { uri: spaceLike, reason: 'like', reasonSubject: tenantUri },
      ] as any,
      { viewer: 'did:plc:viewer', labelers: { dids: [] } } as any,
    )

    expect(h.feed.getPosts).toHaveBeenCalledWith([publicPost])
    expect(h.feed.getLikes).toHaveBeenCalledWith([])
    expect(h.label.getLabelsForSubjects).toHaveBeenCalledWith(
      [publicPost],
      expect.anything(),
    )
    expect(dataplane.getCommunityPost).toHaveBeenCalledWith(
      expect.objectContaining({ uri: tenantUri }),
    )
  })
})
