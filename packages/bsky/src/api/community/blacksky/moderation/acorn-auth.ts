import {
  AtUri,
  type DatetimeString,
  type SpaceAtUriString,
  isDatetimeString,
} from '@atproto/syntax'
import { UpstreamFailureError } from '@atproto/xrpc-server'
import { spaceOfRecordUri } from '../space-uri.js'

const REQUEST_TIMEOUT_MS = 10_000

// Read per call, not at boot, like BLACKSKY_SPACE_URI.
const callAcornAuth = async (
  method: 'POST' | 'DELETE',
  subjectUri: SpaceAtUriString,
  resource: 'space-reports' | 'space-labels',
  body: Record<string, unknown>,
): Promise<Record<string, unknown>> => {
  const base = process.env.ACORN_AUTH_URL?.replace(/\/+$/, '')
  const key = process.env.ACORN_AUTH_API_KEY
  if (!base || !key) {
    throw new UpstreamFailureError('Acorn Auth is not configured')
  }
  const spaceDid = new AtUri(subjectUri).spaceDid ?? ''
  const res = await fetch(
    `${base}/communities/${encodeURIComponent(spaceDid)}/${resource}`,
    {
      method,
      headers: { 'Content-Type': 'application/json', 'X-Acorn-Auth-Key': key },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    },
  )
  if (!res.ok) {
    throw new UpstreamFailureError(
      `Acorn Auth ${resource} failed with ${res.status}`,
    )
  }
  const text = await res.text()
  return text ? (JSON.parse(text) as Record<string, unknown>) : {}
}

export const fileSpaceReport = async (report: {
  subjectUri: SpaceAtUriString
  subjectCid: string
  authorDid: string
  reporterDid: string
  reasonType: string
  reason?: string
}): Promise<{ id: number; createdAt: DatetimeString }> => {
  const { id, createdAt } = await callAcornAuth(
    'POST',
    report.subjectUri,
    'space-reports',
    {
      spaceUri: spaceOfRecordUri(report.subjectUri),
      subjectUri: report.subjectUri,
      subjectCid: report.subjectCid,
      authorDid: report.authorDid,
      reporterDid: report.reporterDid,
      reasonType: report.reasonType,
      reason: report.reason,
    },
  )
  if (typeof id !== 'number' || !Number.isInteger(id)) {
    throw new UpstreamFailureError('Acorn Auth returned no report id')
  }
  if (typeof createdAt !== 'string' || !isDatetimeString(createdAt)) {
    throw new UpstreamFailureError('Acorn Auth returned no report time')
  }
  return { id, createdAt }
}

export const writeSpaceLabel = async (label: {
  subjectUri: SpaceAtUriString
  subjectCid: string
  val: string
  actorDid: string
  reason?: string
}): Promise<string> => {
  const { rkey } = await callAcornAuth(
    'POST',
    label.subjectUri,
    'space-labels',
    {
      space: spaceOfRecordUri(label.subjectUri),
      subjectUri: label.subjectUri,
      subjectCid: label.subjectCid,
      val: label.val,
      actorDid: label.actorDid,
      reason: label.reason,
    },
  )
  if (typeof rkey !== 'string' || !rkey) {
    throw new UpstreamFailureError('Acorn Auth returned no label rkey')
  }
  return rkey
}

export const deleteSpaceLabel = async (label: {
  subjectUri: SpaceAtUriString
  rkey: string
  val: string
  actorDid: string
  reason?: string
}): Promise<void> => {
  await callAcornAuth('DELETE', label.subjectUri, 'space-labels', {
    space: spaceOfRecordUri(label.subjectUri),
    rkey: label.rkey,
    subjectUri: label.subjectUri,
    val: label.val,
    actorDid: label.actorDid,
    reason: label.reason,
  })
}
