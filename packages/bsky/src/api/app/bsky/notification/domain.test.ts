import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { classifyNotificationDomain } from './domain.js'

const publicPost = 'at://did:plc:alice/app.bsky.feed.post/3kpublic'
const firstSpace = 'at:space/did:plc:tenant/community.blacksky.feed/first'
const secondSpace = 'at:space/did:plc:tenant/community.blacksky.feed/second'
const firstPost = `${firstSpace}/did:plc:alice/app.bsky.feed.post/3kfirst`
const secondPost = `${secondSpace}/did:plc:alice/app.bsky.feed.post/3ksecond`

describe(classifyNotificationDomain, () => {
  test.each([
    {
      note: 'public record without subject',
      notification: { uri: publicPost },
      expected: { type: 'public' },
    },
    {
      note: 'public record with public subject',
      notification: { uri: publicPost, reasonSubject: publicPost },
      expected: { type: 'public' },
    },
    {
      note: 'space record without subject',
      notification: { uri: firstPost },
      expected: { type: 'space', spaceUri: firstSpace },
    },
    {
      note: 'space record with same-space subject',
      notification: { uri: firstPost, reasonSubject: firstPost },
      expected: { type: 'space', spaceUri: firstSpace },
    },
    {
      note: 'public record with private subject',
      notification: { uri: publicPost, reasonSubject: firstPost },
      expected: { type: 'invalid' },
    },
    {
      note: 'private record with public subject',
      notification: { uri: firstPost, reasonSubject: publicPost },
      expected: { type: 'invalid' },
    },
    {
      note: 'cross-space pair',
      notification: { uri: firstPost, reasonSubject: secondPost },
      expected: { type: 'invalid' },
    },
    {
      note: 'malformed space record',
      notification: {
        uri: 'at:space/did:plc:tenant/community.blacksky.feed/first/broken',
      },
      expected: { type: 'invalid' },
    },
    {
      note: 'malformed ordinary uri',
      notification: { uri: 'not-a-uri' },
      expected: { type: 'invalid' },
    },
  ])('$note', ({ notification, expected }) => {
    expect(classifyNotificationDomain(notification)).toEqual(expected)
  })
})

describe('Blacksky space notifications on legacy posts', () => {
  const legacyPost = 'at://did:plc:bob/community.blacksky.feed.post/3klegacy'

  beforeEach(() => vi.stubEnv('BLACKSKY_SPACE_URI', firstSpace))
  afterEach(() => vi.unstubAllEnvs())

  test.each([
    {
      note: 'Blacksky space reply or quote of a legacy post',
      notification: { uri: firstPost, reasonSubject: legacyPost },
      expected: { type: 'space', spaceUri: firstSpace },
    },
    {
      note: 'another space reply or quote of a legacy post',
      notification: { uri: secondPost, reasonSubject: legacyPost },
      expected: { type: 'invalid' },
    },
    {
      note: 'Blacksky space record with an ordinary public subject',
      notification: { uri: firstPost, reasonSubject: publicPost },
      expected: { type: 'invalid' },
    },
  ])('$note', ({ notification, expected }) => {
    expect(classifyNotificationDomain(notification)).toEqual(expected)
  })
})
