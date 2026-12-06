import { describe, expect, it, vi } from 'vitest'
import submitPostRoute from '../../src/api/community/blacksky/feed/submitPost.js'
import { Gate } from '../../src/feature-gates/gates.js'

const AUTHOR = 'did:plc:alice'

const registerHandler = (migrationOn: boolean) => {
  const dataplane = {
    checkCommunityMembership: vi.fn(async () => ({ isMember: true })),
    submitCommunityPost: vi.fn(async () => ({
      cid: 'bafyreicid',
      cidVerified: false,
      rejected: '',
    })),
  }
  const ctx = {
    dataplane,
    featureGatesClient: {
      parseUserContextFromHandler: () => ({}),
      scope: () => ({
        Gate,
        checkGate: (gate: Gate) =>
          migrationOn && gate === Gate.BlackskyOnlyMigration,
      }),
    },
    authVerifier: { standard: {} },
  }
  let captured: any
  submitPostRoute(
    { add: (_lex: unknown, config: any) => (captured = config) } as any,
    ctx as any,
  )
  const submit = () =>
    captured.handler({
      input: {
        body: {
          rkey: '3kpost',
          text: 'hello',
          createdAt: '2026-12-06T00:00:00.000Z',
        },
      },
      auth: { credentials: { iss: AUTHOR } },
      req: { header: () => undefined },
    })
  return { dataplane, submit }
}

describe('submitPost cutover kill switch', () => {
  it('rejects with UpdateRequired before touching the data plane', async () => {
    const { dataplane, submit } = registerHandler(true)
    await expect(submit()).rejects.toMatchObject({
      type: 400,
      customErrorName: 'UpdateRequired',
      errorMessage:
        'Please update the Blacksky app to continue posting Blacksky Only.',
    })
    expect(dataplane.checkCommunityMembership).not.toHaveBeenCalled()
    expect(dataplane.submitCommunityPost).not.toHaveBeenCalled()
  })

  it('submits normally while the migration gate is off', async () => {
    const { dataplane, submit } = registerHandler(false)
    await expect(submit()).resolves.toMatchObject({
      body: {
        uri: `at://${AUTHOR}/community.blacksky.feed.post/3kpost`,
        cid: 'bafyreicid',
      },
    })
    expect(dataplane.submitCommunityPost).toHaveBeenCalledOnce()
  })
})
