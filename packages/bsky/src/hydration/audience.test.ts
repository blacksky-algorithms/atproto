import { createPromiseClient, createRouterTransport } from '@connectrpc/connect'
import { describe, expect, it } from 'vitest'
import type { DidString } from '@atproto/lex'
import { Service } from '../proto/bsky_connect.js'
import { AudienceReads } from './audience.js'

const labeler: DidString = 'did:example:labeler'
const post =
  'at:space/did:example:alice/community.blacksky.audience/mutuals/did:example:bob/app.bsky.feed.post/3kaaaaaaaaa2a'

const label = (val: string) =>
  new TextEncoder().encode(
    JSON.stringify({
      src: labeler,
      uri: post,
      val,
      cts: '2026-12-22T12:00:00.000Z',
    }),
  )

const labelsOf = async (vals: string[], redact: DidString[]) => {
  const dataplane = createPromiseClient(
    Service,
    createRouterTransport((router) => {
      router.service(Service, {
        getAudienceRecords: () => ({
          records: [{ record: { cid: 'cid' }, labels: vals.map(label) }],
        }),
      })
    }),
  )
  const reads = new AudienceReads(dataplane, 'did:example:bob', false, false, {
    dids: [labeler],
    redact: new Set(redact),
  })
  await reads.load([post])
  const found = reads.labels([post]).get(post)
  return (
    found && {
      needsReview: found.needsReview,
      vals: [...found.labels.values()].map((one) => one?.val),
    }
  )
}

describe('the labels on a post in an audience space', () => {
  it('keep a needs-review label from a labeler that redacts, and act on it.', async () => {
    expect(await labelsOf(['needs-review', 'rude'], [labeler])).toEqual({
      needsReview: true,
      vals: ['rude'],
    })
    expect(await labelsOf(['needs-review'], [labeler])).toEqual({
      needsReview: true,
      vals: [],
    })
  })

  it('show a needs-review label from a labeler that does not redact.', async () => {
    expect(await labelsOf(['needs-review'], [])).toEqual({
      needsReview: false,
      vals: ['needs-review'],
    })
    expect(await labelsOf([], [labeler])).toBeUndefined()
  })
})
