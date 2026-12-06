import { describe, expect, it } from 'vitest'
import { safePinnedPost } from './uris.js'

const CID = 'bafyreiacsg6vsw7ppwbnowzsdgstulhrwftirtcnvkcbnfgvhwjrnzfmsu'
const SPACE = 'at:space/did:plc:tenant/community.blacksky.feed/private'

describe(safePinnedPost, () => {
  it('keeps a public post ref', () => {
    const ref = {
      uri: 'at://did:plc:alice/app.bsky.feed.post/3kpost',
      cid: CID,
    }
    expect(safePinnedPost(ref)).toEqual(ref)
  })

  it.each([
    ['a space record', `${SPACE}/did:plc:alice/app.bsky.feed.post/3kpost`],
    ['a space ref', SPACE],
  ])('drops %s', (_name, uri) => {
    expect(safePinnedPost({ uri, cid: CID })).toBeUndefined()
  })
})
