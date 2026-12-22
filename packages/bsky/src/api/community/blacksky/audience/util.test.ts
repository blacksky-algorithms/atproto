import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { hasServiceToken } from '../../../../auth-verifier.js'
import { moderatesAudiences } from './util.js'

const POST =
  'at:space/did:plc:alice/community.blacksky.audience/mutuals/did:plc:alice/app.bsky.feed.post/3kabc2defgh2a'
const PUBLIC = 'at://did:plc:alice/app.bsky.feed.post/3kabc2defgh2a'

const part = (value: unknown) =>
  Buffer.from(JSON.stringify(value)).toString('base64url')
const bearer = (typ?: string) => ({
  headers: {
    authorization: `Bearer ${part({ alg: 'ES256K', typ })}.${part({})}.sig`,
  },
})
const service = bearer('JWT')

describe('a request signed by its caller', () => {
  it('is one with a token that is not a session.', () => {
    expect(hasServiceToken(service)).toBe(true)
    expect(hasServiceToken(bearer())).toBe(true)
  })

  it('is not a session, a password, or nothing.', () => {
    for (const authorization of [
      bearer('at+jwt').headers.authorization,
      'Basic YWRtaW46cGFzcw==',
      service.headers.authorization.replace('Bearer ', 'Basic x'),
      'Bearer not-a-token',
      'Bearer ',
      undefined,
    ]) {
      expect(hasServiceToken({ headers: { authorization } })).toBe(false)
    }
  })
})

describe('whether the moderation service opens audience posts', () => {
  const asked = (req = service, isModService = true, uris = [PUBLIC, POST]) =>
    moderatesAudiences(req, isModService, 'app.bsky.feed.getPosts', uris)

  beforeEach(() => {
    vi.stubEnv('BSKY_AUDIENCE_ENABLED', 'true')
  })

  afterEach(() => {
    vi.unstubAllEnvs()
  })

  it('is so when it names one with a token it signed.', () => {
    expect(asked()).toBe(true)
  })

  it('is not so for anyone else, or for a session of its account.', () => {
    expect(asked(service, false)).toBe(false)
    expect(asked(bearer('at+jwt'))).toBe(false)
    expect(
      asked({ headers: { authorization: 'Basic YWRtaW46cGFzcw==' } }),
    ).toBe(false)
  })

  it('is not so when nothing named is in a space.', () => {
    expect(asked(service, true, [PUBLIC])).toBe(false)
    expect(asked(service, true, [])).toBe(false)
  })

  it('is not so while audiences are switched off.', () => {
    vi.stubEnv('BSKY_AUDIENCE_ENABLED', '')
    expect(asked()).toBe(false)
  })
})
