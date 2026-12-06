import { describe, expect, it, vi } from 'vitest'
import muteThread from './muteThread.js'
import unmuteThread from './unmuteThread.js'

const SPACE_POST =
  'at:space/did:plc:tenant/community.blacksky.feed/private/did:plc:alice/app.bsky.feed.post/3kpost'
const PUBLIC_POST = 'at://did:plc:alice/app.bsky.feed.post/3kpost'

const register = (route: typeof muteThread) => {
  const addMuteOperation = vi.fn(async () => ({}))
  let handler: any
  route(
    { add: (_lex: unknown, config: any) => (handler = config.handler) } as any,
    {
      authVerifier: { standard: {} },
      bsyncClient: { addMuteOperation },
    } as any,
  )
  const call = (root: string) =>
    handler({
      input: { body: { root } },
      auth: { credentials: { iss: 'did:plc:viewer' } },
    })
  return { call, addMuteOperation }
}

describe.each([
  ['muteThread', muteThread],
  ['unmuteThread', unmuteThread],
])('%s', (_name, route) => {
  it('refuses a space root without reaching bsync', async () => {
    const { call, addMuteOperation } = register(route)
    await expect(call(SPACE_POST)).rejects.toThrow(
      'community.blacksky.feed.setThreadMute',
    )
    expect(addMuteOperation).not.toHaveBeenCalled()
  })

  it('forwards a public root to bsync', async () => {
    const { call, addMuteOperation } = register(route)
    await call(PUBLIC_POST)
    expect(addMuteOperation).toHaveBeenCalledWith(
      expect.objectContaining({ subject: PUBLIC_POST }),
    )
  })
})
