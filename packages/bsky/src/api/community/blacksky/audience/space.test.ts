import { describe, expect, it } from 'vitest'
import { namesAudienceRecord, parseAudienceSpace } from './space.js'

const SPACE = 'at:space/did:plc:alice/community.blacksky.audience/mutuals'
const RECORD = `${SPACE}/did:plc:bob/app.bsky.feed.post/3kabc2defgh2a`

describe('the address of a record in an audience space', () => {
  it('names a writer, a collection and a key.', () => {
    expect(namesAudienceRecord(RECORD)).toBe(true)
  })

  it('is not a whole space, nor a part of an address.', () => {
    for (const uri of [
      SPACE,
      `${SPACE}/did:plc:bob`,
      `${SPACE}/did:plc:bob/app.bsky.feed.post`,
      'at://did:plc:bob/app.bsky.feed.post/3kabc2defgh2a',
      'at:space/did:plc:alice/community.blacksky.other/main/did:plc:bob/app.bsky.feed.post/3kabc2defgh2a',
      'https://example.com/',
      '',
    ]) {
      expect(namesAudienceRecord(uri)).toBe(false)
    }
  })

  it('carries nothing after the key.', () => {
    for (const more of ['#part', '#/text', '?as=other', '/more', '/']) {
      expect(namesAudienceRecord(`${RECORD}${more}`)).toBe(false)
    }
  })
})

describe('the address of an audience space', () => {
  it('is that of a mutuals space, first or later.', () => {
    expect(parseAudienceSpace(SPACE)).toEqual({
      uri: SPACE,
      did: 'did:plc:alice',
      audience: 'mutuals',
    })
    expect(parseAudienceSpace(`${SPACE}-3kabc2defgh2a`)?.audience).toBe(
      'mutuals',
    )
  })

  it('is not a record, another kind of space, or another key.', () => {
    for (const uri of [
      RECORD,
      'at:space/did:plc:alice/community.blacksky.other/mutuals',
      `${SPACE}-later`,
      `${SPACE}-3kabc2defgh2a-more`,
      'at:space/did:plc:alice/community.blacksky.audience/friends',
      '',
    ]) {
      expect(parseAudienceSpace(uri)).toBeNull()
    }
  })
})
