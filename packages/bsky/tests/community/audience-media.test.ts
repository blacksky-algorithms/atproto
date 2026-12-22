import { createHash, randomBytes } from 'node:crypto'
import fs from 'node:fs'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import sharp from 'sharp'
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest'
import { TID, cidForCbor, sha256RawToCid } from '@atproto/common'
import { type SeedClient, TestNetwork } from '@atproto/dev-env'
import type { DidString, HandleString } from '@atproto/syntax'
import { verifyJwt } from '@atproto/xrpc-server'
import {
  Held,
  audienceImageUrl,
  audienceVideoUrls,
  createMiddleware,
} from '../../src/api/community/blacksky/audience/media.js'
import { verifySpaceMedia } from '../../src/api/community/blacksky/space-media-signing.js'
import { VideoUriBuilder } from '../../src/views/util.js'

const TYPE = 'community.blacksky.audience'
const POST = 'app.bsky.feed.post'
const ENSURE = 'community.blacksky.audience.ensure'
const GET_POSTS = 'app.bsky.feed.getPosts'
const SYNCER_DID = 'did:web:syncer.test'
const BLOB_METHOD = 'community.blacksky.internal.spaceBlob'
const REFRESH_METHOD = 'community.blacksky.internal.spaceRefresh'
const PUBLIC = 'https://bsky.public.url'
const SETTINGS = [
  'BSKY_AUDIENCE_ENABLED',
  'BSKY_AUDIENCE_MEDIA_SECRET',
  'BSKY_AUDIENCE_MEDIA_SYNCER_URL',
  'BSKY_AUDIENCE_MEDIA_SYNCER_DID',
  'BSKY_AUDIENCE_MEDIA_TIMEOUT_MS',
  'BSKY_AUDIENCE_MEDIA_MAX_BYTES',
  'BSKY_AUDIENCE_MEDIA_CACHE_BYTES',
  'COMMUNITY_MEDIA_SIGNING_SECRET',
]

const NAMES = ['alice', 'bob', 'carol'] as const
type Name = (typeof NAMES)[number]
type Ref = { uri: string; cid: string }
type Body = Record<string, any>
type Blob = { cid: string; bytes: Buffer; ref: Record<string, unknown> }
type Asked = { space: string; repo: string; cid: string; iss: string }

const cidOf = (bytes: Buffer) =>
  sha256RawToCid(createHash('sha256').update(bytes).digest()).toString()

const blobOf = (bytes: Buffer): Blob => {
  const cid = cidOf(bytes)
  const ref = {
    $type: 'blob',
    ref: { $link: cid },
    mimeType: 'image/png',
    size: bytes.length,
  }
  return { cid, bytes, ref }
}

const picture = async (width: number, height: number, shade: number) =>
  blobOf(
    await sharp({
      create: {
        width,
        height,
        channels: 3,
        background: { r: shade, g: 9, b: 9 },
      },
    })
      .png()
      .toBuffer(),
  )

describe('images of posts in audience spaces', () => {
  let network: TestNetwork
  let sc: SeedClient
  let did: Record<Name, DidString>
  let space: string
  let syncer: http.Server
  const blobs = new Map<string, Buffer>()
  const asked: Asked[] = []
  const told: { method?: string; iss?: string }[] = []
  let answer:
    | 'blob'
    | 'busy'
    | 'slow'
    | 'another image'
    | 'redirect'
    | 'in pieces'
    | 'when let' = 'blob'
  let letGo = () => {}
  const img = {} as Record<
    | 'small'
    | 'wide'
    | 'thumb'
    | 'reply'
    | 'gone'
    | 'text'
    | 'broken'
    | 'slow'
    | 'twice'
    | 'gallery'
    | 'media'
    | 'unused',
    Blob
  >
  const p = {} as Record<
    | 'pics'
    | 'link'
    | 'reply'
    | 'gone'
    | 'text'
    | 'broken'
    | 'slow'
    | 'twice'
    | 'gallery'
    | 'media'
    | 'half'
    | 'again'
    | 'film'
    | 'loop',
    Ref
  >
  let publicPost: Ref

  const call = async (who: Name | null, uris: string[]) => {
    const url = new URL(`/xrpc/${GET_POSTS}`, network.bsky.url)
    for (const uri of uris) url.searchParams.append('uris', uri)
    url.searchParams.set('audiences', '1')
    const headers = who ? await network.serviceHeaders(did[who], GET_POSTS) : {}
    const res = await fetch(url, { headers })
    expect(res.status).toBe(200)
    return (await res.json()).posts as Body[]
  }

  const embedOf = async (who: Name, post: Ref) =>
    (await call(who, [post.uri])).at(0)?.embed as Body | undefined

  const local = (link: string) => {
    expect(link.startsWith(`${PUBLIC}/audience/img/`)).toBe(true)
    return link.replace(PUBLIC, network.bsky.url)
  }

  const get = async (link: string, headers: Record<string, string> = {}) => {
    const res = await fetch(local(link), { headers })
    const body = Buffer.from(await res.arrayBuffer())
    return { status: res.status, headers: res.headers, body }
  }

  const linkTo = (
    post: Ref,
    blob: Blob,
    preset: 'feed_thumbnail' | 'feed_fullsize' = 'feed_fullsize',
    now = Date.now(),
  ) => audienceImageUrl(PUBLIC, preset, post.uri, blob.cid, now)!

  // The link its writer is given to a post's image.
  const ownLinkTo = (post: Ref, blob: Blob) =>
    audienceImageUrl(
      PUBLIC,
      'feed_fullsize',
      post.uri,
      blob.cid,
      Date.now(),
      false,
      true,
    )!

  const putRecord = async (by: Name, value: Record<string, unknown>) => {
    const rkey = TID.nextStr()
    const record = { $type: POST, ...value }
    const ref = {
      uri: `${space}/${did[by]}/${POST}/${rkey}`,
      cid: (await cidForCbor({ ...record, rkey })).toString(),
    }
    const now = new Date().toISOString()
    await network.bsky.db.db
      .insertInto('space_record')
      .values({
        ...ref,
        spaceUri: space,
        did: did[by],
        collection: POST,
        rkey,
        rev: TID.nextStr(),
        json: JSON.stringify(record),
        source: SYNCER_DID,
        indexedAt: now,
      })
      .execute()
    return { ref, now }
  }

  const post = async (
    by: Name,
    text: string,
    embed: Record<string, unknown>,
    reply?: Ref,
  ): Promise<Ref> => {
    const createdAt = new Date().toISOString()
    const strong = reply && { uri: reply.uri, cid: reply.cid }
    const { ref, now } = await putRecord(by, {
      text,
      createdAt,
      embed,
      ...(strong ? { reply: { root: strong, parent: strong } } : {}),
    })
    await network.bsky.db.db
      .insertInto('space_post')
      .values({
        ...ref,
        spaceUri: space,
        creator: did[by],
        replyRoot: reply?.uri ?? null,
        replyRootCid: reply?.cid ?? null,
        replyParent: reply?.uri ?? null,
        replyParentCid: reply?.cid ?? null,
        quoteUri: null,
        quoteCid: null,
        invalidReplyRoot: false,
        violatesThreadGate: false,
        violatesEmbeddingRules: false,
        hasThreadGate: false,
        hasPostGate: false,
        createdAt,
        indexedAt: now,
      })
      .execute()
    return ref
  }

  const images = (...shown: Blob[]) => ({
    $type: 'app.bsky.embed.images',
    images: shown.map((blob, i) => ({ image: blob.ref, alt: `picture ${i}` })),
  })

  const withSetting = async <T>(
    name: string,
    value: string | undefined,
    run: () => Promise<T>,
  ): Promise<T> => {
    const before = process.env[name]
    if (value === undefined) delete process.env[name]
    else process.env[name] = value
    try {
      return await run()
    } finally {
      if (before === undefined) delete process.env[name]
      else process.env[name] = before
    }
  }

  // A request that is held back must not also be racing the time allowed.
  const unhurried = <T>(run: () => Promise<T>) =>
    withSetting('BSKY_AUDIENCE_MEDIA_TIMEOUT_MS', '60000', run)

  const until = async (met: () => boolean) => {
    while (!met()) await new Promise((done) => setTimeout(done, 5))
  }

  const db = () => network.bsky.db.db

  const takedown = async (uri: string, run: () => Promise<void>) => {
    await db()
      .insertInto('space_takedown')
      .values({ uri, takedownRef: 'TEST', createdAt: new Date().toISOString() })
      .execute()
    try {
      await run()
    } finally {
      await db().deleteFrom('space_takedown').where('uri', '=', uri).execute()
    }
  }

  beforeAll(async () => {
    syncer = http.createServer(async (req, res) => {
      const url = new URL(req.url ?? '', 'http://syncer.test')
      const refuse = (status: number, error: string) => {
        res.writeHead(status, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ error }))
      }
      if (url.pathname === '/elsewhere') {
        res.writeHead(200, { 'content-type': 'application/octet-stream' })
        return res.end(blobs.get(url.searchParams.get('cid') ?? ''))
      }
      const token = (req.headers.authorization ?? '').replace('Bearer ', '')
      if (url.pathname === '/internal/v1/spaces/refresh') {
        const claims = await verifyJwt(
          token,
          SYNCER_DID,
          REFRESH_METHOD,
          async () => network.bsky.ctx.signingKey.did(),
        ).catch(() => null)
        told.push({ method: req.method, iss: claims?.iss })
        if (answer === 'busy') return refuse(503, 'Busy')
        if (answer === 'when let')
          await new Promise<void>((done) => (letGo = done))
        res.writeHead(202, { 'content-type': 'application/json' })
        return res.end('{}')
      }
      if (url.pathname !== '/internal/v1/blob') return refuse(404, 'NotFound')
      const claims = await verifyJwt(token, SYNCER_DID, BLOB_METHOD, async () =>
        network.bsky.ctx.signingKey.did(),
      ).catch(() => null)
      if (!claims) return refuse(401, 'InvalidToken')
      const one = (name: string) => url.searchParams.get(name) ?? ''
      const cid = one('cid')
      asked.push({
        space: one('space'),
        repo: one('repo'),
        cid,
        iss: claims.iss,
      })
      const bytes = blobs.get(cid)
      if (answer === 'busy') return refuse(429, 'Busy')
      if (answer === 'redirect') {
        res.writeHead(302, { location: `/elsewhere?cid=${cid}` })
        return res.end()
      }
      if (!bytes) return refuse(404, 'BlobNotFound')
      if (answer === 'slow') await new Promise((done) => setTimeout(done, 1500))
      if (answer === 'when let')
        await new Promise<void>((done) => (letGo = done))
      res.writeHead(200, { 'content-type': 'application/octet-stream' })
      if (answer === 'in pieces') {
        res.write(bytes.subarray(0, 8))
        await new Promise((done) => setTimeout(done, 20))
        return res.end(bytes.subarray(8))
      }
      res.end(answer === 'another image' ? img.unused.bytes : bytes)
    })
    await new Promise<void>((done) => syncer.listen(0, '127.0.0.1', done))
    const { port } = syncer.address() as AddressInfo

    process.env.BSKY_AUDIENCE_ENABLED = 'true'
    process.env.BSKY_AUDIENCE_MEDIA_SECRET = randomBytes(32).toString('hex')
    process.env.BSKY_AUDIENCE_MEDIA_SYNCER_URL = `http://127.0.0.1:${port}`
    process.env.BSKY_AUDIENCE_MEDIA_SYNCER_DID = SYNCER_DID
    process.env.BSKY_AUDIENCE_MEDIA_TIMEOUT_MS = '500'
    process.env.COMMUNITY_MEDIA_SIGNING_SECRET = randomBytes(32).toString('hex')

    network = await TestNetwork.create({
      dbPostgresSchema: 'bsky_tests_audience_media',
    })
    process.env.MOD_SERVICE_DID = network.bsky.ctx.cfg.modServiceDid
    sc = network.getSeedClient()
    did = {} as Record<Name, DidString>
    for (const name of NAMES) {
      const account = await sc.createAccount(name, {
        handle: `${name}.test` as HandleString,
        email: `${name}@test.com`,
        password: `${name}-pass`,
      })
      did[name] = account.did
    }
    await sc.follow(did.alice, did.bob)
    await sc.follow(did.bob, did.alice)
    await sc.follow(did.carol, did.alice)
    const made = await sc.post(did.alice, 'alice in public')
    publicPost = { uri: made.ref.uriStr, cid: made.ref.cidStr }
    await network.processAll()

    space = `at:space/${did.alice}/${TYPE}/mutuals`
    const res = await fetch(new URL(`/xrpc/${ENSURE}`, network.bsky.url), {
      method: 'POST',
      headers: {
        ...(await network.serviceHeaders(did.alice, ENSURE)),
        'content-type': 'application/json',
      },
      body: JSON.stringify({
        space,
        managingApp: `${network.bsky.serverDid}#blacksky_audience`,
      }),
    })
    expect(res.status).toBe(200)

    const names = Object.entries({
      small: [40, 30],
      wide: [3000, 300],
      thumb: [64, 64],
      reply: [20, 20],
      gone: [21, 21],
      broken: [22, 22],
      slow: [23, 23],
      twice: [24, 24],
      gallery: [25, 25],
      media: [26, 26],
      unused: [27, 27],
    })
    for (const [i, [name, [width, height]]] of names.entries()) {
      img[name as keyof typeof img] = await picture(width, height, i * 20)
    }
    img.text = blobOf(Buffer.from('this is not a picture at all'))
    for (const blob of Object.values(img)) blobs.set(blob.cid, blob.bytes)

    p.pics = await post('alice', 'two pictures', images(img.small, img.wide))
    p.link = await post('alice', 'a link', {
      $type: 'app.bsky.embed.external',
      external: {
        uri: 'https://example.com/story',
        title: 'A story',
        description: 'About something',
        thumb: img.thumb.ref,
      },
    })
    p.reply = await post('bob', 'bob answers', images(img.reply), p.pics)
    p.again = await post('alice', 'the same picture', images(img.small))
    p.gone = await post('alice', 'not for long', images(img.gone))
    p.text = await post('alice', 'not a picture', images(img.text))
    p.broken = await post('alice', 'breaks on the way', images(img.broken))
    p.slow = await post('alice', 'takes its time', images(img.slow))
    p.twice = await post('alice', 'asked for twice', images(img.twice))
    p.gallery = await post('alice', 'a gallery', {
      $type: 'app.bsky.embed.gallery',
      items: [
        {
          $type: 'app.bsky.embed.gallery#image',
          image: img.gallery.ref,
          alt: 'in a gallery',
          aspectRatio: { width: 1, height: 1 },
        },
      ],
    })
    p.media = await post('alice', 'a quote with a picture', {
      $type: 'app.bsky.embed.recordWithMedia',
      record: { $type: 'app.bsky.embed.record', record: publicPost },
      media: images(img.media),
    })
    const video = { ...img.unused.ref, mimeType: 'video/mp4' }
    p.half = await post('alice', 'a quote with a film', {
      $type: 'app.bsky.embed.recordWithMedia',
      record: { $type: 'app.bsky.embed.record', record: publicPost },
      media: { $type: 'app.bsky.embed.video', video },
    })
    p.film = await post('alice', 'a film', {
      $type: 'app.bsky.embed.video',
      video,
      alt: 'a film of something',
      aspectRatio: { width: 16, height: 9 },
    })
    p.loop = await post(
      'bob',
      'a loop',
      { $type: 'app.bsky.embed.video', video, presentation: 'gif' },
      p.pics,
    )
  })

  afterAll(async () => {
    for (const name of SETTINGS) delete process.env[name]
    delete process.env.MOD_SERVICE_DID
    await network?.close()
    await new Promise((done) => syncer?.close(done))
  })

  describe('the links in a post', () => {
    it('are given to a mutual, and name no public address.', async () => {
      for (const who of ['bob', 'alice'] as const) {
        const embed = await embedOf(who, p.pics)
        expect(embed?.$type).toBe('app.bsky.embed.images#view')
        expect(embed?.images).toHaveLength(2)
        for (const [i, image] of (embed?.images as Body[]).entries()) {
          expect(image.alt).toBe(`picture ${i}`)
          expect(image.thumb).toContain('/audience/img/feed_thumbnail/')
          expect(image.fullsize).toContain('/audience/img/feed_fullsize/')
        }
        const text = JSON.stringify(embed)
        expect(text).not.toContain('/img/feed_fullsize/plain/')
        expect(text.split(PUBLIC).length - 1).toBe(4)
      }
    })

    it('are given for a link card, a gallery and a quote too.', async () => {
      const card = await embedOf('bob', p.link)
      expect(card?.$type).toBe('app.bsky.embed.external#view')
      expect(card?.external.title).toBe('A story')
      expect((await get(card?.external.thumb)).status).toBe(200)

      const gallery = await embedOf('bob', p.gallery)
      expect(gallery?.$type).toBe('app.bsky.embed.gallery#view')
      expect(gallery?.items).toHaveLength(1)
      expect(gallery?.items[0].alt).toBe('in a gallery')
      expect((await get(gallery?.items[0].thumbnail)).status).toBe(200)
      expect((await get(gallery?.items[0].fullsize)).status).toBe(200)

      const quote = await embedOf('bob', p.media)
      expect(quote?.$type).toBe('app.bsky.embed.recordWithMedia#view')
      expect(quote?.record.record.uri).toBe(publicPost.uri)
      expect(quote?.media.$type).toBe('app.bsky.embed.images#view')
      expect((await get(quote?.media.images[0].fullsize)).status).toBe(200)

      const half = await embedOf('bob', p.half)
      expect(half?.$type).toBe('app.bsky.embed.recordWithMedia#view')
      expect(half?.record.record.uri).toBe(publicPost.uri)
      expect(half?.media.$type).toBe('app.bsky.embed.video#view')
      expect(half?.media.playlist).toContain('&sig=')
    })

    it('are given to nobody else.', async () => {
      expect(await call('carol', [p.pics.uri])).toEqual([])
      expect(await call(null, [p.pics.uri])).toEqual([])
    })

    it('are left out when images are not served here.', async () => {
      for (const name of SETTINGS.slice(1, 4)) {
        await withSetting(name, undefined, async () => {
          const uris = [p.pics, p.link, p.gallery, p.media, p.film].map(
            (one) => one.uri,
          )
          const found = (await call('bob', uris)) as Body[]
          expect(found).toHaveLength(5)
          expect(found[4].embed.$type).toBe('app.bsky.embed.video#view')
          expect(found[0].embed).toBeUndefined()
          expect(found[1].embed.external.title).toBe('A story')
          expect(found[1].embed.external.thumb).toBeUndefined()
          expect(found[2].embed).toBeUndefined()
          expect(found[3].embed.$type).toBe('app.bsky.embed.record#view')
        })
      }
      expect(
        audienceImageUrl(undefined, 'feed_fullsize', p.pics.uri, 'x'),
      ).toBe(undefined)
      expect(audienceImageUrl('not a url', 'avatar', p.pics.uri, 'x')).toBe(
        undefined,
      )
      expect(
        audienceImageUrl(`${PUBLIC}/`, 'avatar', p.pics.uri, 'x'),
      ).toContain(`${PUBLIC}/audience/img/avatar/`)
    })
  })

  describe('the links to a film', () => {
    const signedBy = (link: string, writer: Name, file: string) => {
      const url = new URL(link)
      const { space: inSpace, exp, sig } = Object.fromEntries(url.searchParams)
      expect([...url.searchParams.keys()]).toEqual(['space', 'exp', 'sig'])
      expect(inSpace).toBe(space)
      expect(`${url.origin}${decodeURIComponent(url.pathname)}`).toBe(
        `${PUBLIC}/vid/${did[writer]}/${img.unused.cid}/${file}`,
      )
      const left = Number(exp) - Date.now() / 1000
      expect(left).toBeGreaterThan(15 * 60 - 5)
      expect(left).toBeLessThanOrEqual(30 * 60)
      const verified = (name: Name, cid: string, where: string) =>
        verifySpaceMedia(where, did[name], cid, Number(exp), sig)
      expect(verified(writer, img.unused.cid, space)).toBe(true)
      expect(verified(writer, img.small.cid, space)).toBe(false)
      expect(verified('carol', img.unused.cid, space)).toBe(false)
      expect(verified(writer, img.unused.cid, `${space}0`)).toBe(false)
      return sig
    }

    it('are signed for the space, the writer and the film.', async () => {
      const film = await embedOf('bob', p.film)
      expect(film).toEqual({
        $type: 'app.bsky.embed.video#view',
        cid: img.unused.cid,
        playlist: film?.playlist,
        thumbnail: film?.thumbnail,
        alt: 'a film of something',
        aspectRatio: { width: 16, height: 9 },
      })
      const sig = signedBy(film?.playlist, 'alice', 'playlist.m3u8')
      expect(signedBy(film?.thumbnail, 'alice', 'thumbnail.jpg')).toBe(sig)

      const loop = await embedOf('alice', p.loop)
      expect(loop?.presentation).toBe('gif')
      expect(signedBy(loop?.playlist, 'bob', 'playlist.m3u8')).not.toBe(sig)
      expect(signedBy(loop?.thumbnail, 'bob', 'thumbnail.jpg')).not.toBe(sig)
    })

    it('are given to nobody else, and never unsigned.', async () => {
      const uris = [p.film.uri, p.loop.uri, p.half.uri]
      expect(await call('carol', uris)).toEqual([])
      expect(await call(null, uris)).toEqual([])
      const seen = JSON.stringify(await call('bob', uris))
      const links = seen.match(/https:[^"]*\/vid\/[^"]*/g) ?? []
      expect(links).toHaveLength(6)
      expect(links.every((link) => link.includes('&sig='))).toBe(true)
    })

    it('are left out without the key they are signed with.', async () => {
      await withSetting(
        'COMMUNITY_MEDIA_SIGNING_SECRET',
        undefined,
        async () => {
          const found = await call('bob', [p.film.uri, p.half.uri, p.pics.uri])
          expect(found).toHaveLength(3)
          expect(found[0].embed).toBeUndefined()
          expect(found[1].embed.$type).toBe('app.bsky.embed.record#view')
          expect(found[2].embed.images).toHaveLength(2)
        },
      )
      const builder = new VideoUriBuilder({
        playlistUrlPattern: `${PUBLIC}/vid/%s/%s/playlist.m3u8`,
        thumbnailUrlPattern: 'not a link %s %s',
      })
      const now = Date.now()
      const links = (uri: string) =>
        audienceVideoUrls(builder, uri, img.unused.cid, now)
      expect(links(p.film.uri)).toBeUndefined()
      expect(links(publicPost.uri)).toBeUndefined()
      const whole = new VideoUriBuilder({
        playlistUrlPattern: `${PUBLIC}/vid/%s/%s/playlist.m3u8?session=1`,
        thumbnailUrlPattern: `${PUBLIC}/vid/%s/%s/thumbnail.jpg`,
      })
      const made = audienceVideoUrls(whole, p.film.uri, img.unused.cid, now)
      expect(made?.playlist).toContain('playlist.m3u8?session=1&space=')
      await withSetting('BSKY_AUDIENCE_ENABLED', undefined, async () => {
        expect(
          audienceVideoUrls(whole, p.film.uri, img.unused.cid, now),
        ).toBeUndefined()
      })
    })
  })

  describe('a link', () => {
    it('serves the image, sized, from memory after the first time.', async () => {
      const kept = path.join(os.tmpdir(), 'bsky--processed-images')
      const files = () =>
        fs.existsSync(kept) ? fs.readdirSync(kept).sort() : []
      const before = files()
      const embed = await embedOf('bob', p.pics)
      const [small, wide] = embed?.images as Body[]
      asked.length = 0

      const first = await get(small.fullsize)
      expect(first.status).toBe(200)
      expect(first.headers.get('content-type')).toBe('image/webp')
      expect(Number(first.headers.get('content-length'))).toBe(
        first.body.length,
      )
      expect(first.headers.get('cache-control')).toBe('private, no-cache')
      expect(first.headers.get('etag')).toBe(`"${img.small.cid}/feed_fullsize"`)
      expect(await sharp(first.body).metadata()).toMatchObject({
        format: 'webp',
        width: 1000,
        height: 750,
      })
      expect(asked).toEqual([
        {
          space,
          repo: did.alice,
          cid: img.small.cid,
          iss: network.bsky.serverDid,
        },
      ])

      const again = await get(small.fullsize)
      expect(again.body.equals(first.body)).toBe(true)
      expect(asked).toHaveLength(1)

      const full = await sharp((await get(wide.fullsize)).body).metadata()
      expect([full.width, full.height]).toEqual([1000, 100])
      const thumb = await sharp((await get(wide.thumb)).body).metadata()
      expect([thumb.width, thumb.height]).toEqual([2000, 200])
      expect(asked.map((one) => one.cid)).toEqual([
        img.small.cid,
        img.wide.cid,
        img.wide.cid,
      ])
      expect(files()).toEqual(before)
    })

    it('is not sent again to one who still has the image.', async () => {
      const link = linkTo(p.pics, img.wide)
      const first = await get(link)
      const etag = first.headers.get('etag') ?? ''
      asked.length = 0
      const again = await get(link, { 'if-none-match': etag })
      expect(again.status).toBe(304)
      expect(again.body).toHaveLength(0)
      expect(again.headers.get('cache-control')).toBe('private, no-cache')
      expect(again.headers.get('etag')).toBe(etag)
      const thumb = linkTo(p.pics, img.wide, 'feed_thumbnail')
      for (const other of [thumb, linkTo(p.pics, img.small)]) {
        const res = await get(other, { 'if-none-match': etag })
        expect(res.status).toBe(200)
        expect(res.headers.get('etag')).not.toBe(etag)
      }
      const unknown = await get(link, { 'if-none-match': '"x"' })
      expect(unknown.status).toBe(200)
      expect(unknown.body.equals(first.body)).toBe(true)
      expect(asked).toEqual([])
    })

    it('is asked for once when two ask at the same time.', async () => {
      asked.length = 0
      const link = linkTo(p.twice, img.twice)
      const both = await Promise.all([get(link), get(link)])
      expect(both.map((one) => one.status)).toEqual([200, 200])
      expect(asked).toHaveLength(1)
    })

    it('that was changed, or has run out, is as one to nothing.', async () => {
      const good = linkTo(p.pics, img.small)
      const parts = good.split('/')
      const [exp, sig] = [parts[6], parts[7]]
      const flipped = sig.slice(0, -1) + (sig.endsWith('A') ? 'B' : 'A')
      const stale = Date.now() - 31 * 60 * 1000
      const changed = [
        good.replace(sig, flipped),
        good.replace(sig, sig.slice(1)),
        good.replace(img.small.cid, img.wide.cid),
        good.replace(img.small.cid, img.unused.cid),
        good.replace(
          encodeURIComponent(p.pics.uri),
          encodeURIComponent(p.link.uri),
        ),
        good.replace(
          encodeURIComponent(p.pics.uri),
          encodeURIComponent(p.again.uri),
        ),
        good.replace(`/${exp}/`, `/${Number(exp) + 900}/`),
        good.replace(`/${exp}/`, '/soon/'),
        good.replace('feed_fullsize', 'feed_everything'),
        good.replace(encodeURIComponent(p.pics.uri), '%E0%A4%A'),
        `${good}/more`,
        good.slice(0, good.lastIndexOf('/')),
        linkTo(p.pics, img.small, 'feed_fullsize', stale),
        linkTo(p.pics, img.unused),
        linkTo(p.pics, { ...img.small, cid: '' }),
        linkTo({ ...p.pics, uri: `${p.pics.uri}0` }, img.small),
      ]
      asked.length = 0
      const missing = await get(linkTo(p.pics, img.unused))
      expect(missing.status).toBe(404)
      expect(JSON.parse(missing.body.toString())).toEqual({
        error: 'NotFound',
        message: 'Not found',
      })
      for (const link of changed) {
        const res = await get(link)
        expect([link, res.status]).toEqual([link, 404])
        expect(res.body.equals(missing.body)).toBe(true)
        expect(res.headers.get('cache-control')).toBe('no-store')
      }
      expect(asked).toEqual([])
      expect((await get(`${good}?anything=1`)).status).toBe(200)
      expect((await get(linkTo(p.again, img.small))).status).toBe(200)
      const posted = await fetch(local(good), { method: 'POST' })
      expect(posted.status).not.toBe(200)
    })
  })

  describe('when the syncer does not give the image', () => {
    it('nothing is made up, and nothing wrong is kept.', async () => {
      const link = linkTo(p.broken, img.broken)
      const tried = async (status: number) => {
        asked.length = 0
        const res = await get(link)
        expect([answer, res.status, asked.length]).toEqual([answer, status, 1])
        expect(res.headers.get('content-type')).toBe(
          status === 200 ? 'image/webp' : 'application/json',
        )
      }
      try {
        for (const [what, status] of [
          ['another image', 404],
          ['busy', 503],
          ['redirect', 503],
        ] as const) {
          answer = what
          await tried(status)
        }
        blobs.delete(img.broken.cid)
        answer = 'blob'
        await tried(404)
      } finally {
        answer = 'blob'
        blobs.set(img.broken.cid, img.broken.bytes)
      }
      await withSetting('BSKY_AUDIENCE_MEDIA_MAX_BYTES', '10', async () => {
        await tried(404)
        answer = 'in pieces'
        await tried(404).finally(() => (answer = 'blob'))
      })
      answer = 'in pieces'
      await tried(200).finally(() => (answer = 'blob'))

      asked.length = 0
      expect((await get(linkTo(p.text, img.text))).status).toBe(404)
      expect(asked).toHaveLength(1)
    })

    it('a slow answer is not waited for.', async () => {
      const link = linkTo(p.slow, img.slow)
      answer = 'slow'
      try {
        const began = Date.now()
        const res = await get(link)
        expect(res.status).toBe(503)
        expect(JSON.parse(res.body.toString()).error).toBe('TryAgain')
        expect(Date.now() - began).toBeLessThan(1400)
      } finally {
        answer = 'blob'
      }
      expect((await get(link)).status).toBe(200)
    })

    it('a syncer that does not know this service gets no further.', async () => {
      const link = linkTo(p.pics, img.small, 'feed_thumbnail')
      await withSetting(
        'BSKY_AUDIENCE_MEDIA_SYNCER_DID',
        'did:web:other.test',
        async () => {
          asked.length = 0
          expect((await get(link)).status).toBe(503)
          expect(asked).toEqual([])
        },
      )
    })
  })

  describe('an image stops being served', () => {
    const served = async (post: Ref, blob: Blob) =>
      (await get(linkTo(post, blob))).status
    const servedToWriter = async (post: Ref, blob: Blob) =>
      (await get(ownLinkTo(post, blob))).status

    it('while its post, its space or the image is taken down.', async () => {
      for (const [post, blob] of [
        [p.pics, img.small],
        [p.pics, img.wide],
        [p.link, img.thumb],
      ] as const) {
        expect(await served(post, blob)).toBe(200)
      }
      asked.length = 0
      await takedown(p.pics.uri, async () => {
        expect(await served(p.pics, img.small)).toBe(404)
        expect(await served(p.link, img.thumb)).toBe(200)
      })
      await takedown(space, async () => {
        expect(await served(p.pics, img.small)).toBe(404)
        expect(await served(p.link, img.thumb)).toBe(404)
      })
      for (const [src, status, toWriter] of [
        [network.bsky.ctx.cfg.modServiceDid, 404, 404],
        [did.alice, 404, 200],
        [did.bob, 200, 200],
      ] as const) {
        const label = {
          uri: `${space}/${src}/com.atproto.label.record/${TID.nextStr()}`,
          spaceUri: space,
          src,
          subject: p.pics.uri,
          subjectCid: null,
          val: '!takedown',
          cts: new Date().toISOString(),
          exp: null,
          indexedAt: new Date().toISOString(),
        }
        await db().insertInto('space_label').values(label).execute()
        try {
          expect(await served(p.pics, img.small)).toBe(status)
          expect(await servedToWriter(p.pics, img.small)).toBe(toWriter)
          expect(await served(p.link, img.thumb)).toBe(200)
        } finally {
          await db()
            .deleteFrom('space_label')
            .where('uri', '=', label.uri)
            .execute()
        }
      }
      const blob = { did: did.alice, cid: img.small.cid, takedownRef: 'TEST' }
      await db().insertInto('blob_takedown').values(blob).execute()
      try {
        expect(await served(p.pics, img.small)).toBe(404)
        expect(await served(p.pics, img.wide)).toBe(200)
        await db()
          .updateTable('blob_takedown')
          .set({ did: did.bob })
          .where('cid', '=', img.small.cid)
          .execute()
        expect(await served(p.pics, img.small)).toBe(200)
      } finally {
        await db()
          .deleteFrom('blob_takedown')
          .where('cid', '=', img.small.cid)
          .execute()
      }
      expect(await served(p.pics, img.small)).toBe(200)
      expect(asked).toEqual([])
    })

    it('except to the moderation service, by a link made for it alone.', async () => {
      const usual = linkTo(p.pics, img.small)
      const theirs = audienceImageUrl(
        PUBLIC,
        'feed_fullsize',
        p.pics.uri,
        img.small.cid,
        Date.now(),
        true,
      )!
      expect(theirs).not.toBe(usual)
      const { headers } = await network.ozone.ctx.appviewAuth(GET_POSTS)
      const shown = async () => {
        const url = new URL(`/xrpc/${GET_POSTS}`, network.bsky.url)
        url.searchParams.append('uris', p.pics.uri)
        const res = await fetch(url, { headers })
        const links = JSON.stringify(await res.json()).match(
          /https?:[^"]+\/audience\/img\/[^"]+/g,
        )
        return links ?? []
      }
      expect(await shown()).toContain(theirs)
      expect(await shown()).not.toContain(usual)
      for (const uri of [p.pics.uri, space]) {
        await takedown(uri, async () => {
          expect((await get(usual)).status).toBe(404)
          expect((await get(theirs)).status).toBe(200)
          const links = await shown()
          expect(links.length).toBeGreaterThan(0)
          for (const link of links) expect((await get(link)).status).toBe(200)
          expect(await embedOf('bob', p.pics)).toBeUndefined()
        })
      }
      const blob = { did: did.alice, cid: img.small.cid, takedownRef: 'TEST' }
      await db().insertInto('blob_takedown').values(blob).execute()
      try {
        expect((await get(usual)).status).toBe(404)
        expect((await get(theirs)).status).toBe(200)
      } finally {
        await db()
          .deleteFrom('blob_takedown')
          .where('cid', '=', img.small.cid)
          .execute()
      }
      expect(
        (await get(theirs.replace(img.small.cid, img.unused.cid))).status,
      ).toBe(404)

      const row = await db()
        .selectFrom('space_post')
        .selectAll()
        .where('uri', '=', p.pics.uri)
        .executeTakeFirstOrThrow()
      const { sortAt, ...written } = row
      expect(sortAt).toBeTruthy()
      await db()
        .deleteFrom('space_post')
        .where('uri', '=', p.pics.uri)
        .execute()
      try {
        expect((await get(usual)).status).toBe(404)
        expect((await get(theirs)).status).toBe(404)
      } finally {
        await db().insertInto('space_post').values(written).execute()
      }
      expect((await get(usual)).status).toBe(200)
    })

    it('to one who still has it too.', async () => {
      const link = linkTo(p.pics, img.small)
      const etag = (await get(link)).headers.get('etag') ?? ''
      const has = { 'if-none-match': etag }
      expect((await get(link, has)).status).toBe(304)
      await takedown(p.pics.uri, async () => {
        const res = await get(link, has)
        expect(res.status).toBe(404)
        expect(res.headers.get('etag')).toBeNull()
        expect(res.headers.get('cache-control')).toBe('no-store')
      })
      const late = linkTo(p.pics, img.small, 'feed_fullsize', 0)
      expect((await get(late, has)).status).toBe(404)
    })

    it('while its writer is not active, or audiences are off.', async () => {
      const status = (upstreamStatus: string | null) =>
        db()
          .updateTable('actor')
          .set({ upstreamStatus })
          .where('did', '=', did.alice)
          .execute()
      await status('deactivated')
      try {
        expect(await served(p.pics, img.small)).toBe(404)
        expect(await served(p.reply, img.reply)).toBe(404)
      } finally {
        await status(null)
      }
      const link = linkTo(p.pics, img.small)
      await withSetting('BSKY_AUDIENCE_ENABLED', undefined, async () => {
        expect((await get(link)).status).toBe(404)
      })
      expect(await served(p.pics, img.small)).toBe(200)
    })

    it('once its writer is no longer a mutual of the owner.', async () => {
      expect(await served(p.reply, img.reply)).toBe(200)
      await sc.unfollow(did.bob, did.alice)
      await network.processAll()
      try {
        expect(await served(p.reply, img.reply)).toBe(404)
        expect(await served(p.pics, img.small)).toBe(200)
        expect(await servedToWriter(p.reply, img.reply)).toBe(200)
      } finally {
        await sc.follow(did.bob, did.alice)
        await network.processAll()
      }
      expect(await served(p.reply, img.reply)).toBe(200)
    })

    it('except to the one who wrote its post, by a link made for them.', async () => {
      const usual = linkTo(p.reply, img.reply)
      const own = ownLinkTo(p.reply, img.reply)
      const linksFor = async (who: Name) =>
        JSON.stringify(await embedOf(who, p.reply)).match(
          /https?:[^"]+\/audience\/img\/[^"]+/g,
        ) ?? []
      expect(own).not.toBe(usual)
      expect(await linksFor('bob')).toContain(own)
      expect(await linksFor('alice')).toContain(usual)
      expect(await linksFor('alice')).not.toContain(own)

      const label = {
        uri: `${space}/${did.alice}/com.atproto.label.record/${TID.nextStr()}`,
        spaceUri: space,
        src: did.alice,
        subject: p.reply.uri,
        subjectCid: null,
        val: '!takedown',
        cts: new Date().toISOString(),
        exp: null,
        indexedAt: new Date().toISOString(),
      }
      await db().insertInto('space_label').values(label).execute()
      try {
        expect((await get(usual)).status).toBe(404)
        expect((await get(own)).status).toBe(200)
        await takedown(p.reply.uri, async () => {
          expect((await get(own)).status).toBe(404)
        })
      } finally {
        await db()
          .deleteFrom('space_label')
          .where('uri', '=', label.uri)
          .execute()
      }

      const taken = (takedownRef: string | null) =>
        db()
          .updateTable('actor')
          .set({ takedownRef })
          .where('did', '=', did.bob)
          .execute()
      await taken('TEST')
      try {
        expect((await get(own)).status).toBe(404)
      } finally {
        await taken(null)
      }
      expect((await get(own)).status).toBe(200)
    })

    it('once its post is deleted or its space is given up.', async () => {
      expect(await served(p.gone, img.gone)).toBe(200)
      await db()
        .deleteFrom('space_record')
        .where('uri', '=', p.gone.uri)
        .execute()
      expect(await served(p.gone, img.gone)).toBe(404)

      const active = (value: boolean) =>
        db()
          .updateTable('audience_space')
          .set({ active: value })
          .where('uri', '=', space)
          .execute()
      await active(false)
      try {
        expect(await served(p.pics, img.small)).toBe(404)
      } finally {
        await active(true)
      }
      expect(await served(p.pics, img.small)).toBe(200)
    })
  })

  describe('what is held in memory', () => {
    type Answer = { status: number; headers: Record<string, unknown> }

    const serving = () => {
      const clock = { now: Date.now() }
      const serve = createMiddleware(network.bsky.ctx, () => clock.now)
      const ask = (link: string, method = 'GET') =>
        new Promise<Answer | 'passed on'>((done) => {
          const headers: Record<string, unknown> = {}
          const res = {
            statusCode: 0,
            setHeader: (name: string, value: unknown) => {
              headers[name] = value
            },
            end: () => done({ status: res.statusCode, headers }),
          }
          const url = link.replace(PUBLIC, '')
          serve({ method, url, headers: {} } as any, res as any, () =>
            done('passed on'),
          )
        })
      return { clock, ask }
    }

    it('is let go after a quarter of an hour.', async () => {
      const { clock, ask } = serving()
      const window = 15 * 60_000
      const began = Math.floor(Date.now() / window) * window + 1000
      clock.now = began
      const link = linkTo(p.pics, img.small, 'feed_fullsize', began)
      asked.length = 0
      for (const [minutes, fetched] of [
        [0, 1],
        [14, 1],
        [16, 2],
        [29, 2],
      ]) {
        clock.now = began + minutes * 60_000
        const res = (await ask(link)) as Answer
        expect([minutes, res.status, asked.length]).toEqual([
          minutes,
          200,
          fetched,
        ])
        expect(res.headers['cache-control']).toBe('private, no-cache')
      }
      for (const [seconds, status] of [
        [1798, 200],
        [1799, 404],
        [1800, 404],
      ]) {
        clock.now = began + seconds * 1000
        expect(((await ask(link)) as Answer).status).toBe(status)
      }
      expect(asked).toHaveLength(2)
    })

    it('is let go, oldest first, when it grows too large.', async () => {
      const { clock, ask } = serving()
      const size = async (post: Ref, blob: Blob) =>
        Number(
          (
            (await ask(
              linkTo(post, blob, 'feed_fullsize', clock.now),
            )) as Answer
          ).headers['content-length'],
        )
      const sizes =
        (await size(p.pics, img.small)) +
        (await size(p.link, img.thumb)) +
        (await size(p.reply, img.reply)) -
        1
      await withSetting(
        'BSKY_AUDIENCE_MEDIA_CACHE_BYTES',
        `${sizes}`,
        async () => {
          const { ask } = serving()
          const asks = async (post: Ref, blob: Blob) => {
            asked.length = 0
            await ask(linkTo(post, blob, 'feed_fullsize', clock.now))
            return asked.length
          }
          expect(await asks(p.pics, img.small)).toBe(1)
          expect(await asks(p.link, img.thumb)).toBe(1)
          expect(await asks(p.pics, img.small)).toBe(0)
          expect(await asks(p.link, img.thumb)).toBe(0)
          expect(await asks(p.reply, img.reply)).toBe(1)
          expect(await asks(p.link, img.thumb)).toBe(0)
          expect(await asks(p.reply, img.reply)).toBe(0)
          expect(await asks(p.pics, img.small)).toBe(1)
          expect(await asks(p.reply, img.reply)).toBe(0)
          expect(await asks(p.link, img.thumb)).toBe(1)
        },
      )
    })

    it('is let go when its time is up, though nobody asks again.', () => {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
      try {
        const minute = 60_000
        let now = 1000
        const held = new Held(() => now)
        held.put('first', Buffer.alloc(10), 100)
        now += 5 * minute
        held.put('second', Buffer.alloc(20), 100)
        expect([held.size, vi.getTimerCount()]).toEqual([30, 1])
        now += 10 * minute - 1
        vi.advanceTimersByTime(15 * minute - 1)
        expect(held.size).toBe(30)
        now += 1
        vi.advanceTimersByTime(1)
        expect([held.size, vi.getTimerCount()]).toEqual([20, 1])
        expect(held.get('first')).toBeUndefined()
        now += 5 * minute
        vi.advanceTimersByTime(5 * minute)
        expect([held.size, vi.getTimerCount()]).toEqual([0, 0])
      } finally {
        vi.useRealTimers()
      }
    })

    it('is not asked for while as many as there is room for are made ready.', async () => {
      await withSetting('BSKY_AUDIENCE_MEDIA_AT_ONCE', '1', () =>
        unhurried(async () => {
          const { ask } = serving()
          answer = 'when let'
          asked.length = 0
          try {
            const first = ask(linkTo(p.pics, img.small))
            await until(() => asked.length === 1)
            const same = ask(linkTo(p.pics, img.small))
            const other = (await ask(linkTo(p.pics, img.wide))) as Answer
            expect(other.status).toBe(503)
            expect(other.headers['cache-control']).toBe('no-store')
            letGo()
            expect([await first, await same]).toMatchObject([
              { status: 200 },
              { status: 200 },
            ])
            expect(asked).toHaveLength(1)
            answer = 'blob'
            expect(await ask(linkTo(p.pics, img.wide))).toMatchObject({
              status: 200,
            })
          } finally {
            answer = 'blob'
            letGo()
          }
        }),
      )
    })

    it('is not given once the link has run out, though it was asked for in time.', async () => {
      const link = linkTo(p.pics, img.small)
      const exp = Number(link.split('/audience/img/')[1].split('/')[1]) * 1000
      answer = 'when let'
      try {
        await unhurried(async () => {
          for (const [late, status] of [
            [-1, 200],
            [0, 404],
          ]) {
            const { clock, ask } = serving()
            clock.now = exp - 1000
            asked.length = 0
            const pending = ask(link)
            await until(() => asked.length === 1)
            clock.now = exp + late
            letGo()
            expect([late, ((await pending) as Answer).status]).toEqual([
              late,
              status,
            ])
          }
        })
      } finally {
        answer = 'blob'
        letGo()
      }
    })

    it('is not looked for once the link has run out.', async () => {
      const link = linkTo(p.pics, img.small)
      const exp = Number(link.split('/audience/img/')[1].split('/')[1]) * 1000
      const looked = vi.spyOn(network.bsky.ctx.dataplane, 'getAudienceBlob')
      try {
        for (const [late, status, lookups] of [
          [-1, 200, 1],
          [0, 404, 0],
          [1, 404, 0],
        ]) {
          const { clock, ask } = serving()
          clock.now = exp + late
          looked.mockClear()
          const res = (await ask(link)) as Answer
          expect([late, res.status, looked.mock.calls.length]).toEqual([
            late,
            status,
            lookups,
          ])
        }
      } finally {
        looked.mockRestore()
      }
    })

    it('is not the concern of other requests.', async () => {
      const { ask } = serving()
      expect(await ask(`${PUBLIC}/img/feed_fullsize/plain/x/y`)).toBe(
        'passed on',
      )
      expect(await ask(linkTo(p.pics, img.small), 'POST')).toBe('passed on')
      expect(await ask(linkTo(p.pics, img.small), 'HEAD')).toBe('passed on')
    })
  })

  describe('whether a blob may be served', () => {
    it('is a question the data plane answers with the space and writer.', async () => {
      const ask = (recordUri: string, cid: string) =>
        network.bsky.ctx.dataplane.getAudienceBlob({ recordUri, cid })
      expect(await ask(p.reply.uri, img.reply.cid)).toMatchObject({
        servable: true,
        spaceUri: space,
        did: did.bob,
      })
      for (const [uri, cid] of [
        [p.reply.uri, img.small.cid],
        [p.reply.uri, ''],
        ['', img.reply.cid],
        [p.reply.uri, img.reply.cid.slice(0, 12)],
        [p.reply.uri, 'blob'],
        [p.reply.uri, 'image/png'],
        [p.reply.uri, p.pics.cid],
        [publicPost.uri, img.reply.cid],
      ]) {
        expect(await ask(uri, cid)).toMatchObject({
          servable: false,
          spaceUri: '',
          did: '',
        })
      }
    })
  })

  describe('the syncer', () => {
    const ensure = async (
      name: Name,
      key: string,
      service = 'blacksky_audience',
    ) => {
      const res = await fetch(new URL(`/xrpc/${ENSURE}`, network.bsky.url), {
        method: 'POST',
        headers: {
          ...(await network.serviceHeaders(did[name], ENSURE)),
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          space: `at:space/${did[name]}/${TYPE}/${key}`,
          managingApp: `${network.bsky.serverDid}#${service}`,
        }),
      })
      return res.status
    }
    const us = () => ({ method: 'POST', iss: network.bsky.serverDid })

    it('is told of a space when it is first named, and not when it is named again.', async () => {
      expect(told).toEqual([us()])
      expect(await ensure('alice', 'mutuals')).toBe(200)
      expect(await ensure('alice', 'mutuals', 'another')).toBe(200)
      expect(await ensure('alice', 'mutuals')).toBe(200)
      expect(told).toEqual([us()])
    })

    it('does not keep a space from being named when it refuses or does not answer.', async () => {
      answer = 'busy'
      expect(await ensure('bob', 'mutuals')).toBe(200)
      expect(told).toEqual([us(), us()])
      answer = 'when let'
      const before = Date.now()
      expect(await ensure('carol', 'mutuals')).toBe(200)
      expect(Date.now() - before).toBeLessThan(3000)
      letGo()
      answer = 'blob'
      expect(told).toEqual([us(), us(), us()])
    })

    it('is not told when none is named.', async () => {
      const key = `mutuals-${TID.nextStr()}`
      await withSetting(
        'BSKY_AUDIENCE_MEDIA_SYNCER_URL',
        undefined,
        async () => {
          expect(await ensure('bob', key)).toBe(200)
        },
      )
      expect(told).toHaveLength(3)
      await withSetting(
        'BSKY_AUDIENCE_MEDIA_SYNCER_DID',
        undefined,
        async () => {
          expect(await ensure('bob', `mutuals-${TID.nextStr()}`)).toBe(200)
        },
      )
      expect(told).toHaveLength(3)
    })

    it('is not told of a space that was replaced.', async () => {
      expect(await ensure('bob', 'mutuals')).toBe(400)
      expect(told).toHaveLength(3)
    })
  })
})
