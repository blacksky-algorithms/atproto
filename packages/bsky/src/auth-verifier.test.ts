import { describe, expect, it } from 'vitest'
import { AuthVerifier } from './auth-verifier.js'
import type { DataPlaneClient } from './data-plane/index.js'

const OWN = 'did:web:appview.test'
const MOD = 'did:plc:moderation'

const verifier = new AuthVerifier({} as DataPlaneClient, {
  ownDid: OWN,
  alternateAudienceDids: [],
  modServiceDid: MOD,
  adminPasses: [],
})

const signedBy = (iss: string, type: 'standard' | 'mod_service' = 'standard') =>
  verifier.parseCreds({
    credentials: { type, iss, aud: OWN },
  } as Parameters<typeof verifier.parseCreds>[0])

describe('a caller that signs with the labeler key of the moderation service', () => {
  it('is the moderation service itself.', () => {
    for (const type of ['standard', 'mod_service'] as const) {
      expect(signedBy(`${MOD}#atproto_labeler`, type)).toMatchObject({
        isModService: true,
        isModLabeler: true,
      })
    }
  })

  it('is not a session of its account, another key of it, or anyone else.', () => {
    expect(signedBy(MOD)).toMatchObject({
      isModService: true,
      isModLabeler: false,
    })
    for (const iss of [
      `${MOD}#atproto`,
      `${MOD}#atproto_labeler2`,
      'did:plc:other#atproto_labeler',
      'did:plc:other',
    ]) {
      expect(signedBy(iss).isModLabeler).toBe(false)
    }
  })

  it('is not a password, or no one.', () => {
    expect(
      verifier.parseCreds({
        credentials: { type: 'role', admin: true },
      } as Parameters<typeof verifier.parseCreds>[0]).isModLabeler,
    ).toBe(false)
    expect(verifier.parseCreds(verifier.nullCreds()).isModLabeler).toBe(false)
  })
})
