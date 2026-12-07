import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import type { AtpAgent } from '@atproto/api'
import { type SeedClient, TestNetwork, usersSeed } from '@atproto/dev-env'
import type { DidString } from '@atproto/lex'

/**
 * A community feed's `community.blacksky.feed.config` record, read through the
 * appview's `com.atproto.repo.getRecord`. A client reads it that way through
 * the viewer's PDS, which answers for the repos it hosts and forwards the rest
 * here: a member whose PDS does not host the community account could not read
 * the config, and the client took a private feed for an ordinary one.
 */

const COLLECTION = 'community.blacksky.feed.config'

describe('community feed config records', () => {
  let network: TestNetwork
  let sc: SeedClient
  let agent: AtpAgent
  let community: DidString

  const config = {
    $type: COLLECTION,
    contentType: 'communityRecord',
    visibility: 'gated',
    group: 'at://did:plc:tenant/community.blacksky.group/members',
    authorization: {
      method: 'com.atproto.simplespace.checkUserAccess',
      serviceDid: 'did:web:feeds.example.com',
    },
    space: 'at://did:plc:tenant/space/community.blacksky.feed/private',
    createdAt: '2026-12-07T00:00:00.000Z',
  }

  beforeAll(async () => {
    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_community_feed_config_record',
    })
    sc = network.getSeedClient()
    await usersSeed(sc)
    agent = network.bsky.getAgent()
    community = sc.dids.alice
  })

  afterAll(async () => {
    await network?.close()
  })

  it('serves a community feed config record', async () => {
    const { data: created } = await sc.agent.com.atproto.repo.createRecord(
      {
        repo: community,
        collection: COLLECTION,
        rkey: 'private',
        record: config,
        validate: false,
      },
      { headers: sc.getHeaders(community), encoding: 'application/json' },
    )
    await network.processAll()

    const { data } = await agent.com.atproto.repo.getRecord({
      repo: community,
      collection: COLLECTION,
      rkey: 'private',
    })
    expect(data.uri).toEqual(created.uri)
    expect(data.cid).toEqual(created.cid)
    expect(data.value).toEqual(config)
  })

  it('answers RecordNotFound for a config that does not exist', async () => {
    await expect(
      agent.com.atproto.repo.getRecord({
        repo: community,
        collection: COLLECTION,
        rkey: 'missing',
      }),
    ).rejects.toThrow('Could not locate record')
  })

  describe('a taken-down config', () => {
    let created: { uri: string; cid: string }

    beforeAll(async () => {
      const res = await sc.agent.com.atproto.repo.createRecord(
        {
          repo: community,
          collection: COLLECTION,
          rkey: 'takendown',
          record: config,
          validate: false,
        },
        { headers: sc.getHeaders(community), encoding: 'application/json' },
      )
      created = res.data
      await network.processAll()
      await network.bsky.ctx.dataplane.takedownRecord({
        recordUri: created.uri,
      })
    })

    it('is withheld from an ordinary caller', async () => {
      await expect(
        agent.com.atproto.repo.getRecord({
          repo: community,
          collection: COLLECTION,
          rkey: 'takendown',
        }),
      ).rejects.toThrow('Could not locate record')
    })

    // As for every other collection: a moderator's read includes takedowns.
    it.fails('is served to a moderator', async () => {
      const { data } = await agent.com.atproto.repo.getRecord(
        { repo: community, collection: COLLECTION, rkey: 'takendown' },
        { headers: network.bsky.adminAuthHeaders() },
      )
      expect(data.cid).toEqual(created.cid)
      expect(data.value).toEqual(config)
    })
  })
})
