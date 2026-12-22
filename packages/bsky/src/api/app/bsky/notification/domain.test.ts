import { describe, expect, test } from 'vitest'
import { classifyNotificationDomain } from './domain.js'

const publicPost = 'at://did:plc:alice/app.bsky.feed.post/3kpublic'
const firstSpace = 'at://did:plc:tenant/space/community.blacksky.feed/first'
const secondSpace = 'at://did:plc:tenant/space/community.blacksky.feed/second'
const firstPost = `${firstSpace}/did:plc:alice/app.bsky.feed.post/3kfirst`
const secondPost = `${secondSpace}/did:plc:alice/app.bsky.feed.post/3ksecond`
const audience = 'at:space/did:plc:alice/community.blacksky.audience/mutuals'
const audiencePost = `${audience}/did:plc:alice/app.bsky.feed.post/3kpost`
const audienceReply = `${audience}/did:plc:bob/app.bsky.feed.post/3kreply`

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
      note: 'audience record without subject',
      notification: { uri: audiencePost },
      expected: { type: 'audience' },
    },
    {
      note: 'audience record with audience subject',
      notification: { uri: audienceReply, reasonSubject: audiencePost },
      expected: { type: 'audience' },
    },
    {
      note: 'audience record with public subject',
      notification: { uri: audiencePost, reasonSubject: publicPost },
      expected: { type: 'audience' },
    },
    {
      note: 'public record with audience subject',
      notification: { uri: publicPost, reasonSubject: audiencePost },
      expected: { type: 'invalid' },
    },
    {
      note: 'audience record with space subject',
      notification: { uri: audienceReply, reasonSubject: firstPost },
      expected: { type: 'invalid' },
    },
    {
      note: 'space record with audience subject',
      notification: { uri: firstPost, reasonSubject: audiencePost },
      expected: { type: 'invalid' },
    },
    {
      note: 'malformed space record',
      notification: {
        uri: 'at://did:plc:tenant/space/community.blacksky.feed/first/broken',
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
