import { describe, expect, it } from 'vitest'
import {
  isSpaceRecordUri,
  spaceOfRecordUri,
  spaceRecordAuthor,
} from '../../src/api/community/blacksky/space-uri.js'

const AUTHORITY = 'did:plc:communityauthority'
const AUTHOR = 'did:plc:member'
const SPACE = `at:space/${AUTHORITY}/community.blacksky.feed/main`
const RECORD = `${SPACE}/${AUTHOR}/app.bsky.feed.post/3kabc`

describe('space uri helpers', () => {
  it('recognises a space record uri and resolves its space and author', () => {
    expect(isSpaceRecordUri(RECORD)).toBe(true)
    expect(spaceOfRecordUri(RECORD)).toBe(SPACE)
    expect(spaceRecordAuthor(RECORD)).toBe(AUTHOR)
  })

  it('attributes a record to its author segment, not the space authority', () => {
    const like = `${SPACE}/did:plc:someoneelse/app.bsky.feed.like/3kdef`
    expect(spaceRecordAuthor(like)).toBe('did:plc:someoneelse')
    expect(spaceOfRecordUri(like)).toBe(SPACE)
  })

  it('does not treat a space ref as a record', () => {
    expect(isSpaceRecordUri(SPACE)).toBe(false)
    expect(spaceOfRecordUri(SPACE)).toBeNull()
    expect(spaceRecordAuthor(SPACE)).toBeNull()
  })

  it('rejects the retired at://{spaceDid}/space/... form', () => {
    for (const uri of [
      `at://${AUTHORITY}/space/community.blacksky.feed/main`,
      `at://${AUTHORITY}/space/community.blacksky.feed/main/${AUTHOR}/app.bsky.feed.post/3kabc`,
    ]) {
      expect(isSpaceRecordUri(uri)).toBe(false)
      expect(spaceOfRecordUri(uri)).toBeNull()
      expect(spaceRecordAuthor(uri)).toBeNull()
    }
  })

  it('rejects malformed space uris', () => {
    for (const uri of [
      `${SPACE}/${AUTHOR}/app.bsky.feed.post`,
      `${SPACE}/${AUTHOR}`,
      `${RECORD}/extra`,
      `${SPACE}/notadid/app.bsky.feed.post/3kabc`,
      `at:space/notadid/community.blacksky.feed/main/${AUTHOR}/app.bsky.feed.post/3kabc`,
      `at:space/${AUTHORITY}/notansid/main/${AUTHOR}/app.bsky.feed.post/3kabc`,
      `${SPACE}/${AUTHOR}//3kabc`,
    ]) {
      expect(isSpaceRecordUri(uri)).toBe(false)
      expect(spaceOfRecordUri(uri)).toBeNull()
    }
  })

  it('is not fooled by public at-uris or junk', () => {
    for (const uri of [
      `at://${AUTHOR}/app.bsky.feed.post/3kabc`,
      `at://${AUTHOR}/community.blacksky.feed.post/3kabc`,
      'https://example.com/space/a/b',
      'at://',
      '',
      undefined,
      null,
    ]) {
      expect(isSpaceRecordUri(uri)).toBe(false)
      expect(spaceOfRecordUri(uri)).toBeNull()
      expect(spaceRecordAuthor(uri)).toBeNull()
    }
  })
})
