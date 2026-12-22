import { sql } from 'kysely'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  assertModerationNamed,
  labelledDown,
  moderationNamed,
} from './audience-access.js'
import { DataPlaneServer } from './index.js'

describe('the moderation account', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
  })

  it('is the one named, without the service it is named for.', () => {
    vi.stubEnv('MOD_SERVICE_DID', 'did:plc:moderation')
    expect(moderationNamed()).toBe('did:plc:moderation')
    vi.stubEnv('MOD_SERVICE_DID', 'did:plc:moderation#atproto_labeler')
    expect(moderationNamed()).toBe('did:plc:moderation')
  })

  it('keeps every record from everyone when none is named, or what is named is no account.', () => {
    const one = sql`x`
    const asked = () => labelledDown(one, one, one, one).toOperationNode()
    for (const named of ['', 'moderation', '#atproto_labeler']) {
      vi.stubEnv('MOD_SERVICE_DID', named)
      expect(moderationNamed()).toBeUndefined()
      expect(asked()).toEqual(sql`true`.toOperationNode())
    }
    vi.stubEnv('MOD_SERVICE_DID', 'did:plc:moderation')
    expect(asked()).not.toEqual(sql`true`.toOperationNode())
  })

  it('must be named before spaces are read, and need not be otherwise.', async () => {
    const needed = 'BSKY_AUDIENCE_ENABLED needs MOD_SERVICE_DID to name it'
    vi.stubEnv('MOD_SERVICE_DID', '')
    vi.stubEnv('BSKY_AUDIENCE_ENABLED', 'true')
    expect(assertModerationNamed).toThrow(needed)
    await expect(DataPlaneServer.create({} as never)).rejects.toThrow(needed)
    vi.stubEnv('BSKY_AUDIENCE_ENABLED', 'false')
    expect(assertModerationNamed).not.toThrow()
    vi.stubEnv('BSKY_AUDIENCE_ENABLED', 'true')
    vi.stubEnv('MOD_SERVICE_DID', 'did:plc:moderation')
    expect(assertModerationNamed).not.toThrow()
  })
})
