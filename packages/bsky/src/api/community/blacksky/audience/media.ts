import { createHash, createHmac, timingSafeEqual } from 'node:crypto'
import createError, { isHttpError } from 'http-errors'
import { MINUTE, sha256RawToCid, subsystemLogger } from '@atproto/common'
import { type UriString, isUriString } from '@atproto/lex-schema'
import { AtUri, SpaceRef } from '@atproto/syntax'
import { createServiceJwt } from '@atproto/xrpc-server'
import type { AppContext } from '../../../../context.js'
import { createImageProcessor } from '../../../../image/sharp.js'
import {
  type ImagePreset,
  ImageUriBuilder,
  presets,
} from '../../../../image/uri.js'
import { formatsToMimes } from '../../../../image/util.js'
import type { Middleware } from '../../../../util/http.js'
import type { VideoUriBuilder } from '../../../../views/util.js'
import { signSpaceMedia } from '../space-media-signing.js'
import { audienceEnabled, audienceMedia } from './config.js'

const PREFIX = '/audience/img/'
const BLOB_METHOD = 'community.blacksky.internal.spaceBlob'
const LINK_WINDOW_SECONDS = 15 * 60
const HELD_MS = 15 * MINUTE

const log = subsystemLogger('bsky:audience-media')

type Media = NonNullable<ReturnType<typeof audienceMedia>>
type Link = {
  preset: ImagePreset
  exp: number
  cid: string
  uri: string
  holder: Holder
}

// A link made for the moderation service, or for the one who wrote the post,
// is signed apart from the rest.
const HOLDERS = ['', '-writer', '-moderator'] as const
type Holder = (typeof HOLDERS)[number]

const sign = (
  secret: string,
  uri: string,
  cid: string,
  exp: number,
  holder: Holder,
) =>
  createHmac('sha256', secret)
    .update(`audience-image${holder}\n${uri}\n${cid}\n${exp}`)
    .digest('base64url')

const linkExpiry = (now: number) =>
  (Math.floor(now / 1000 / LINK_WINDOW_SECONDS) + 2) * LINK_WINDOW_SECONDS

// The link works for whoever holds it, while the record is shown.
export const audienceImageUrl = (
  base: string | undefined,
  preset: ImagePreset,
  recordUri: string,
  cid: string,
  now = Date.now(),
  moderator = false,
  writer = false,
): UriString | undefined => {
  const media = audienceMedia()
  if (!media || !base) return undefined
  const exp = linkExpiry(now)
  const holder = moderator ? '-moderator' : writer ? '-writer' : ''
  const sig = sign(media.secret, recordUri, cid, exp, holder)
  const path = [preset, exp, sig, cid, encodeURIComponent(recordUri)].join('/')
  const url = `${base.replace(/\/$/, '')}${PREFIX}${path}`
  return isUriString(url) ? url : undefined
}

// These links work for whoever holds them until they run out.
export const audienceVideoUrls = (
  builder: VideoUriBuilder,
  recordUri: string,
  cid: string,
  now = Date.now(),
): { playlist: UriString; thumbnail: UriString } | undefined => {
  if (!audienceEnabled()) return undefined
  const { isSpace, authorDid: did } = new AtUri(recordUri)
  if (!isSpace || !did) return undefined
  const space = SpaceRef.for(recordUri).toString()
  const exp = linkExpiry(now)
  const sig = signSpaceMedia(space, did, cid, exp)
  if (!sig) return undefined
  const signed = (link: string) => {
    if (!URL.canParse(link)) return undefined
    const url = new URL(link)
    url.searchParams.set('space', space)
    url.searchParams.set('exp', String(exp))
    url.searchParams.set('sig', sig)
    const whole = url.toString()
    return isUriString(whole) ? whole : undefined
  }
  const playlist = signed(builder.playlist({ did, cid }))
  const thumbnail = signed(builder.thumbnail({ did, cid }))
  return playlist && thumbnail ? { playlist, thumbnail } : undefined
}

const readLink = (url: string, secret: string, now: number): Link | null => {
  const parts = url.slice(PREFIX.length).split('?')[0].split('/')
  if (parts.length !== 5) return null
  const [preset, expText, sig, cid, encoded] = parts
  const exp = Number(expText)
  if (!(ImageUriBuilder.presets as string[]).includes(preset)) return null
  if (!Number.isSafeInteger(exp) || exp * 1000 <= now) return null
  let uri: string
  try {
    uri = decodeURIComponent(encoded)
  } catch {
    return null
  }
  const given = Buffer.from(sig)
  const holder = HOLDERS.find((as) => {
    const expected = Buffer.from(sign(secret, uri, cid, exp, as))
    return expected.length === given.length && timingSafeEqual(expected, given)
  })
  if (holder === undefined) return null
  return { preset: preset as ImagePreset, exp, cid, uri, holder }
}

// Images are let go when their time is up, whether or not anyone asks again.
export class Held {
  private images = new Map<string, { image: Buffer; until: number }>()
  private bytes = 0
  private timer?: NodeJS.Timeout

  constructor(private clock: () => number) {}

  get size() {
    return this.bytes
  }

  get(key: string): Buffer | undefined {
    this.sweep()
    return this.images.get(key)?.image
  }

  put(key: string, image: Buffer, maxBytes: number) {
    this.drop(key)
    this.images.set(key, { image, until: this.clock() + HELD_MS })
    this.bytes += image.length
    for (const oldest of this.images.keys()) {
      if (this.bytes <= maxBytes) break
      this.drop(oldest)
    }
    this.watch()
  }

  // The oldest is first, and each is held as long as the last.
  private sweep() {
    const now = this.clock()
    for (const [key, held] of this.images) {
      if (held.until > now) break
      this.drop(key)
    }
  }

  private watch() {
    const [oldest] = this.images.values()
    if (this.timer || !oldest) return
    this.timer = setTimeout(
      () => {
        this.timer = undefined
        this.sweep()
        this.watch()
      },
      Math.max(oldest.until - this.clock(), 0),
    )
    this.timer.unref()
  }

  private drop(key: string) {
    this.bytes -= this.images.get(key)?.image.length ?? 0
    this.images.delete(key)
  }
}

const readAll = async (res: Response, maxBytes: number): Promise<Buffer> => {
  if (Number(res.headers.get('content-length') ?? 0) > maxBytes) {
    throw createError(404, 'Not found')
  }
  const parts: Uint8Array[] = []
  let size = 0
  for await (const part of res.body ?? []) {
    size += part.length
    if (size > maxBytes) throw createError(404, 'Not found')
    parts.push(part)
  }
  return Buffer.concat(parts)
}

const fetchBlob = async (
  ctx: AppContext,
  media: Media,
  blob: { spaceUri: string; did: string; cid: string },
): Promise<Buffer> => {
  const token = await createServiceJwt({
    iss: ctx.cfg.serverDid,
    aud: media.did,
    lxm: BLOB_METHOD,
    keypair: ctx.signingKey,
  })
  const url = new URL('/internal/v1/blob', media.url)
  url.searchParams.set('space', blob.spaceUri)
  url.searchParams.set('repo', blob.did)
  url.searchParams.set('cid', blob.cid)
  const res = await fetch(url, {
    headers: { authorization: `Bearer ${token}` },
    signal: AbortSignal.timeout(media.timeoutMs),
    redirect: 'error',
  })
  if (res.status === 404) throw createError(404, 'Not found')
  if (!res.ok) throw createError(503, 'Try again')
  const bytes = await readAll(res, media.maxBytes)
  const hash = createHash('sha256').update(bytes).digest()
  if (sha256RawToCid(hash).toString() !== blob.cid) {
    throw createError(404, 'Not found')
  }
  return bytes
}

const prepare = async (
  bytes: Buffer,
  preset: ImagePreset,
  timeoutMs: number,
): Promise<Buffer> => {
  const processor = createImageProcessor(presets[preset]).timeout({
    seconds: Math.ceil(timeoutMs / 1000),
  })
  processor.end(bytes)
  return processor.toBuffer().catch(() => {
    throw createError(404, 'Not found')
  })
}

// A bad or stale link is answered as a missing image is.
export function createMiddleware(
  ctx: AppContext,
  clock: () => number = Date.now,
): Middleware {
  const held = new Held(clock)
  const loading = new Map<string, Promise<Buffer>>()

  // No more are made ready at once than there is room for.
  const ready = async (
    media: Media,
    blob: { spaceUri: string; did: string; cid: string },
    preset: ImagePreset,
  ) => {
    const key = [blob.did, blob.cid, preset].join('/')
    const kept = held.get(key)
    if (kept) return kept
    let load = loading.get(key)
    if (!load) {
      if (loading.size >= media.atOnce) throw createError(503, 'Try again')
      load = fetchBlob(ctx, media, blob)
        .then((bytes) => prepare(bytes, preset, media.timeoutMs))
        .finally(() => loading.delete(key))
      loading.set(key, load)
    }
    const image = await load
    held.put(key, image, media.cacheBytes)
    return image
  }

  return async (req, res, next) => {
    if (req.method !== 'GET' || !req.url?.startsWith(PREFIX)) return next()
    try {
      const media = audienceMedia()
      const link = media && readLink(req.url, media.secret, clock())
      if (!link) throw createError(404, 'Not found')
      const { servable, spaceUri, did } = await ctx.dataplane.getAudienceBlob({
        recordUri: link.uri,
        cid: link.cid,
        moderator: link.holder === '-moderator',
        writer: link.holder === '-writer',
      })
      if (!servable) throw createError(404, 'Not found')
      if (link.holder === '-moderator') {
        log.info(
          { uri: link.uri, cid: link.cid },
          'moderation opened an image of an audience post',
        )
      }

      const etag = `"${link.cid}/${link.preset}"`
      const image =
        req.headers['if-none-match'] === etag
          ? undefined
          : await ready(media, { spaceUri, did, cid: link.cid }, link.preset)
      if (link.exp * 1000 <= clock()) throw createError(404, 'Not found')

      // Whoever keeps the image asks again before each use of it.
      res.setHeader('cache-control', 'private, no-cache')
      res.setHeader('etag', etag)
      if (!image) {
        res.statusCode = 304
        return res.end()
      }
      const { format } = presets[link.preset]
      res.statusCode = 200
      res.setHeader('content-type', formatsToMimes.get(format) ?? 'image/webp')
      res.setHeader('content-length', image.length)
      res.end(image)
    } catch (err) {
      const missing = isHttpError(err) && err.status === 404
      if (!missing) {
        log.warn({ err }, 'an image of an audience post could not be served')
      }
      res.statusCode = missing ? 404 : 503
      res.setHeader('content-type', 'application/json')
      res.setHeader('cache-control', 'no-store')
      res.end(
        JSON.stringify(
          missing
            ? { error: 'NotFound', message: 'Not found' }
            : { error: 'TryAgain', message: 'Try again' },
        ),
      )
    }
  }
}
