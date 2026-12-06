import type { ServiceImpl } from '@connectrpc/connect'
import { type Selectable, sql } from 'kysely'
import * as ui8 from 'uint8arrays'
import { noUndefinedVals } from '@atproto/common'
import { isSpaceAtUriString } from '@atproto/syntax'
import type { Service } from '../../../proto/bsky_connect.js'
import type { Database } from '../db/index.js'
import type { Label } from '../db/tables/label.js'

type LabelRow = Selectable<Label>

export default (db: Database): Partial<ServiceImpl<typeof Service>> => ({
  async getLabels(req) {
    const { subjects, issuers } = req
    if (subjects.length === 0 || issuers.length === 0) {
      return { labels: [] }
    }

    const res: LabelRow[] = await db.db
      .selectFrom('label')
      .where('uri', 'in', subjects)
      .where('src', 'in', issuers)
      .where((eb) =>
        eb.or([eb('exp', 'is', null), sql<boolean>`exp::timestamp > now()`]),
      )
      .selectAll()
      .execute()
    const spaceSubjects = subjects.filter((uri) => isSpaceAtUriString(uri))
    if (spaceSubjects.length) {
      const spaceLabels = await db.pool.query<LabelRow>(
        `SELECT src, uri, cid, val, false AS neg, cts, exp, NULL AS sig
         FROM space_label
         WHERE uri = ANY($1::text[]) AND src = ANY($2::text[])
           AND (exp IS NULL OR exp::timestamp > now())`,
        [spaceSubjects, issuers],
      )
      res.push(...spaceLabels.rows)
    }

    const labelsBySubject = new Map<string, LabelRow[]>()
    res.forEach((l) => {
      const labels = labelsBySubject.get(l.uri) ?? []
      labels.push(l)
      labelsBySubject.set(l.uri, labels)
    })

    // intentionally duplicate label results, appview frontend should be defensive to this
    const labels = subjects.flatMap((sub) => {
      const labelsForSub = labelsBySubject.get(sub) ?? []
      return labelsForSub.map((l) => {
        const formatted = noUndefinedVals({
          ...l,
          exp: l.exp === null ? undefined : l.exp,
          cid: l.cid === '' ? undefined : l.cid,
          neg: l.neg === true ? true : undefined,
          sig: l.sig === null ? undefined : l.sig,
        })
        return ui8.fromString(JSON.stringify(formatted), 'utf8')
      })
    })

    return { labels }
  },

  async getAllLabelers() {
    throw new Error('not implemented')
  },
})
