import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  assertModerationNamed,
  moderationDid,
  moderationNamed,
} from './audience-access.js'
import { DataPlaneServer } from './index.js'

describe('the moderation account', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
  })

  it('is the one named, without the service it is named for.', () => {
    vi.stubEnv('MOD_SERVICE_DID', 'did:plc:moderation')
    expect(moderationDid()).toBe('did:plc:moderation')
    vi.stubEnv('MOD_SERVICE_DID', 'did:plc:moderation#atproto_labeler')
    expect(moderationDid()).toBe('did:plc:moderation')
  })

  it('is refused when none is named, or what is named is no account.', () => {
    for (const named of ['', 'moderation', '#atproto_labeler']) {
      vi.stubEnv('MOD_SERVICE_DID', named)
      expect(moderationDid).toThrow('MOD_SERVICE_DID names no account')
      expect(moderationNamed()).toBeUndefined()
    }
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
