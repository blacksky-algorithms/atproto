import type { AddressInfo } from 'node:net'
import express from 'express'
import { afterEach, describe, expect, it } from 'vitest'
import type { AppContext } from '../context.js'
import { createRouter } from './well-known.js'

const KEY = 'did:key:zQ3shokFTS3brHcDQrn82RUDfCZESWL1ZdCEJwekUDPQiYBme'

const didDocument = async (serverDid: string) => {
  const ctx = {
    cfg: { serverDid },
    signingKey: { did: () => KEY },
  } as unknown as AppContext
  const server = express().use(createRouter(ctx)).listen(0)
  try {
    const { port } = server.address() as AddressInfo
    const res = await fetch(`http://127.0.0.1:${port}/.well-known/did.json`)
    return { status: res.status, body: res.ok ? await res.json() : undefined }
  } finally {
    server.close()
  }
}

describe('the DID document of a did:web appview', () => {
  afterEach(() => {
    delete process.env.BSKY_AUDIENCE_SERVICE_ID
  })

  it('names the service that decides access to audience spaces.', async () => {
    const { body } = await didDocument('did:web:appview.example')
    expect(body.id).toBe('did:web:appview.example')
    expect(body.service).toEqual([
      {
        id: '#bsky_notif',
        type: 'BskyNotificationService',
        serviceEndpoint: 'https://appview.example',
      },
      {
        id: '#bsky_appview',
        type: 'BskyAppView',
        serviceEndpoint: 'https://appview.example',
      },
      {
        id: '#blacksky_audience',
        type: 'BlackskyAudienceService',
        serviceEndpoint: 'https://appview.example',
      },
    ])
  })

  it('names it as the appview is set to.', async () => {
    process.env.BSKY_AUDIENCE_SERVICE_ID = 'audience'
    const { body } = await didDocument('did:web:appview.example')
    expect(body.service.at(-1).id).toBe('#audience')
  })

  it('is not served by an appview with another kind of DID.', async () => {
    expect((await didDocument('did:plc:appview')).status).toBe(404)
  })
})
