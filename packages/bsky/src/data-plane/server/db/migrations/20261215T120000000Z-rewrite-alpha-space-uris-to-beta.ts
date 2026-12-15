import { type Kysely, sql } from 'kysely'

const ALPHA_SPACE_RE = '^at://did:[^/]+/space/[^/]+/[^/]+$'
const ALPHA_REC_RE = '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
const ALPHA_REC_JS_RE =
  /^at:\/\/(did:[^/]+)\/space\/([^/]+\/[^/]+\/did:[^/]+\/[^/]+\/[^/]+)$/

function alphaRecToBeta(uri: string): string | null {
  const m = ALPHA_REC_JS_RE.exec(uri)
  return m ? `at:space/${m[1]}/${m[2]}` : null
}

// Idempotently rewrites Alpha space refs (`at://{did}/space/{type}/{skey}`) and
// Alpha space record URIs (`at://{did}/space/{type}/{skey}/{author}/{collection}/{rkey}`)
// to canonical Beta `at:space/...` format across community_post, "like", repost,
// space_label, and notification.
//
// Candidate rows in large public tables ("like", repost, notification) are located
// strictly via existing B-tree indexes (like_unique_subject, like_creator_cursor_idx,
// repost_subject_idx, repost_unique_subject, notification_record_idx, and PKs) so
// this migration never performs a full sequential scan on public tables.
export async function up(db: Kysely<unknown>): Promise<void> {
  // 0. Collect Alpha subjects, space creators, and Alpha-referencing post URIs from
  //    community_post and space_label BEFORE rewriting community_post.
  const communityScan = await sql<{
    uri: string
    creator: string
    space_uri: string | null
    reply_root: string | null
    reply_parent: string | null
    quote_uri: string | null
    media_quote_uri: string | null
  }>`
    SELECT
      uri,
      creator,
      space_uri,
      "replyRoot" AS reply_root,
      "replyParent" AS reply_parent,
      embed->'record'->>'uri' AS quote_uri,
      embed->'record'->'record'->>'uri' AS media_quote_uri
    FROM community_post
    WHERE space_uri IS NOT NULL
  `.execute(db)

  const labelScan = await sql<{
    record_uri: string
    space_uri: string
    src: string
    uri: string
  }>`
    SELECT record_uri, space_uri, src, uri
    FROM space_label
    WHERE space_uri ~ ${ALPHA_SPACE_RE}
       OR record_uri ~ ${ALPHA_REC_RE}
       OR uri ~ ${ALPHA_REC_RE}
  `.execute(db)

  const candidateSubjects = new Set<string>()
  const spaceCreators = new Set<string>()
  const notifCandidateRecordUris = new Set<string>()

  const addSubjectWithBeta = (uri: string | null | undefined) => {
    if (!uri) return
    const beta = alphaRecToBeta(uri)
    if (beta) {
      candidateSubjects.add(uri)
      candidateSubjects.add(beta)
    }
  }

  for (const row of communityScan.rows) {
    spaceCreators.add(row.creator)
    candidateSubjects.add(row.uri)
    const uriBeta = alphaRecToBeta(row.uri)
    const rootBeta = row.reply_root ? alphaRecToBeta(row.reply_root) : null
    const parentBeta = row.reply_parent
      ? alphaRecToBeta(row.reply_parent)
      : null
    const quoteBeta = row.quote_uri ? alphaRecToBeta(row.quote_uri) : null
    const mediaQuoteBeta = row.media_quote_uri
      ? alphaRecToBeta(row.media_quote_uri)
      : null

    if (uriBeta) {
      candidateSubjects.add(row.uri)
      candidateSubjects.add(uriBeta)
      notifCandidateRecordUris.add(row.uri)
    } else if (rootBeta || parentBeta || quoteBeta || mediaQuoteBeta) {
      // A Beta post whose reply/quote target was Alpha can have a notification row
      // with Beta recordUri and Alpha reasonSubject.
      notifCandidateRecordUris.add(row.uri)
    }
    addSubjectWithBeta(row.reply_root)
    addSubjectWithBeta(row.reply_parent)
    addSubjectWithBeta(row.quote_uri)
    addSubjectWithBeta(row.media_quote_uri)
  }

  for (const row of labelScan.rows) {
    spaceCreators.add(row.src)
    addSubjectWithBeta(row.uri)
  }

  // 1. community_post (PK: uri)
  // Carry over moderation flags from an Alpha duplicate onto an unflagged Beta twin
  // before deleting the Alpha duplicate.
  await sql`
    UPDATE community_post b
    SET
      moderation_flagged_at = COALESCE(b.moderation_flagged_at, a.moderation_flagged_at),
      moderation_flagged_by = COALESCE(
        b.moderation_flagged_by,
        CASE
          WHEN a.moderation_flagged_by ~ ${ALPHA_REC_RE}
            THEN regexp_replace(
              a.moderation_flagged_by,
              '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
              'at:space/\\1/\\2'
            )
          ELSE a.moderation_flagged_by
        END
      )
    FROM community_post a
    WHERE a.space_uri IS NOT NULL
      AND a.uri ~ ${ALPHA_REC_RE}
      AND b.uri = regexp_replace(
        a.uri,
        '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
        'at:space/\\1/\\2'
      )
      AND (a.moderation_flagged_at IS NOT NULL OR a.moderation_flagged_by IS NOT NULL)
  `.execute(db)

  await sql`
    DELETE FROM community_post a
    USING community_post b
    WHERE a.space_uri IS NOT NULL
      AND a.uri ~ ${ALPHA_REC_RE}
      AND b.uri = regexp_replace(
        a.uri,
        '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
        'at:space/\\1/\\2'
      )
  `.execute(db)

  await sql`
    UPDATE community_post
    SET
      space_uri = CASE
        WHEN space_uri ~ ${ALPHA_SPACE_RE}
          THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE space_uri
      END,
      uri = CASE
        WHEN uri ~ ${ALPHA_REC_RE}
          THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE uri
      END,
      "replyRoot" = CASE
        WHEN "replyRoot" ~ ${ALPHA_REC_RE}
          THEN regexp_replace("replyRoot", '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE "replyRoot"
      END,
      "replyParent" = CASE
        WHEN "replyParent" ~ ${ALPHA_REC_RE}
          THEN regexp_replace("replyParent", '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE "replyParent"
      END,
      moderation_flagged_by = CASE
        WHEN moderation_flagged_by ~ ${ALPHA_REC_RE}
          THEN regexp_replace(moderation_flagged_by, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE moderation_flagged_by
      END,
      embed = CASE
        WHEN embed->'record'->>'uri' ~ ${ALPHA_REC_RE}
          THEN jsonb_set(
            embed,
            '{record,uri}',
            to_jsonb(
              regexp_replace(
                embed->'record'->>'uri',
                '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
                'at:space/\\1/\\2'
              )
            ),
            false
          )
        WHEN embed->'record'->'record'->>'uri' ~ ${ALPHA_REC_RE}
          THEN jsonb_set(
            embed,
            '{record,record,uri}',
            to_jsonb(
              regexp_replace(
                embed->'record'->'record'->>'uri',
                '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
                'at:space/\\1/\\2'
              )
            ),
            false
          )
        ELSE embed
      END
    WHERE space_uri IS NOT NULL
      AND (
        space_uri ~ ${ALPHA_SPACE_RE}
        OR uri ~ ${ALPHA_REC_RE}
        OR "replyRoot" ~ ${ALPHA_REC_RE}
        OR "replyParent" ~ ${ALPHA_REC_RE}
        OR moderation_flagged_by ~ ${ALPHA_REC_RE}
        OR embed->'record'->>'uri' ~ ${ALPHA_REC_RE}
        OR embed->'record'->'record'->>'uri' ~ ${ALPHA_REC_RE}
      )
  `.execute(db)

  const subjectList = Array.from(candidateSubjects)
  const creatorList = Array.from(spaceCreators)

  // 2. "like" (PK: uri, UNIQUE: like_unique_subject (subject, creator))
  // Locate candidates strictly via like_unique_subject (subject) and like_creator_cursor_idx (creator).
  const candidateLikeUris = new Set<string>()
  if (subjectList.length > 0) {
    const bySubj = await sql<{ uri: string }>`
      SELECT uri FROM "like"
      WHERE subject = ANY(${subjectList}::text[])
        AND space_uri IS NOT NULL
        AND (
          space_uri ~ ${ALPHA_SPACE_RE}
          OR uri ~ ${ALPHA_REC_RE}
          OR subject ~ ${ALPHA_REC_RE}
        )
    `.execute(db)
    for (const r of bySubj.rows) candidateLikeUris.add(r.uri)
  }
  if (creatorList.length > 0) {
    const byCreator = await sql<{ uri: string }>`
      SELECT uri FROM "like"
      WHERE creator = ANY(${creatorList}::text[])
        AND space_uri IS NOT NULL
        AND (
          space_uri ~ ${ALPHA_SPACE_RE}
          OR uri ~ ${ALPHA_REC_RE}
          OR subject ~ ${ALPHA_REC_RE}
        )
    `.execute(db)
    for (const r of byCreator.rows) candidateLikeUris.add(r.uri)
  }

  const likeUriList = Array.from(candidateLikeUris)
  for (const u of likeUriList) notifCandidateRecordUris.add(u)

  if (likeUriList.length > 0) {
    await sql`
      DELETE FROM "like" a
      USING "like" b
      WHERE a.uri = ANY(${likeUriList}::text[])
        AND a.space_uri IS NOT NULL
        AND b.uri <> a.uri
        AND (
          (
            a.uri ~ ${ALPHA_REC_RE}
            AND b.uri = regexp_replace(
              a.uri,
              '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
              'at:space/\\1/\\2'
            )
          )
          OR (
            a.subject ~ ${ALPHA_REC_RE}
            AND b.creator = a.creator
            AND b.subject = regexp_replace(
              a.subject,
              '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
              'at:space/\\1/\\2'
            )
          )
        )
    `.execute(db)

    await sql`
      UPDATE "like"
      SET
        space_uri = CASE
          WHEN space_uri ~ ${ALPHA_SPACE_RE}
            THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE space_uri
        END,
        uri = CASE
          WHEN uri ~ ${ALPHA_REC_RE}
            THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE uri
        END,
        subject = CASE
          WHEN subject ~ ${ALPHA_REC_RE}
            THEN regexp_replace(subject, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE subject
        END
      WHERE uri = ANY(${likeUriList}::text[])
        AND space_uri IS NOT NULL
    `.execute(db)
  }

  // 3. repost (PK: uri, UNIQUE: repost_unique_subject (creator, subject))
  // Locate candidates strictly via repost_subject_idx (subject) and repost_unique_subject (creator).
  const candidateRepostUris = new Set<string>()
  if (subjectList.length > 0) {
    const bySubj = await sql<{ uri: string }>`
      SELECT uri FROM repost
      WHERE subject = ANY(${subjectList}::text[])
        AND space_uri IS NOT NULL
        AND (
          space_uri ~ ${ALPHA_SPACE_RE}
          OR uri ~ ${ALPHA_REC_RE}
          OR subject ~ ${ALPHA_REC_RE}
        )
    `.execute(db)
    for (const r of bySubj.rows) candidateRepostUris.add(r.uri)
  }
  if (creatorList.length > 0) {
    const byCreator = await sql<{ uri: string }>`
      SELECT uri FROM repost
      WHERE creator = ANY(${creatorList}::text[])
        AND space_uri IS NOT NULL
        AND (
          space_uri ~ ${ALPHA_SPACE_RE}
          OR uri ~ ${ALPHA_REC_RE}
          OR subject ~ ${ALPHA_REC_RE}
        )
    `.execute(db)
    for (const r of byCreator.rows) candidateRepostUris.add(r.uri)
  }

  const repostUriList = Array.from(candidateRepostUris)
  for (const u of repostUriList) notifCandidateRecordUris.add(u)

  if (repostUriList.length > 0) {
    await sql`
      DELETE FROM repost a
      USING repost b
      WHERE a.uri = ANY(${repostUriList}::text[])
        AND a.space_uri IS NOT NULL
        AND b.uri <> a.uri
        AND (
          (
            a.uri ~ ${ALPHA_REC_RE}
            AND b.uri = regexp_replace(
              a.uri,
              '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
              'at:space/\\1/\\2'
            )
          )
          OR (
            a.subject ~ ${ALPHA_REC_RE}
            AND b.creator = a.creator
            AND b.subject = regexp_replace(
              a.subject,
              '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
              'at:space/\\1/\\2'
            )
          )
        )
    `.execute(db)

    await sql`
      UPDATE repost
      SET
        space_uri = CASE
          WHEN space_uri ~ ${ALPHA_SPACE_RE}
            THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE space_uri
        END,
        uri = CASE
          WHEN uri ~ ${ALPHA_REC_RE}
            THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE uri
        END,
        subject = CASE
          WHEN subject ~ ${ALPHA_REC_RE}
            THEN regexp_replace(subject, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE subject
        END
      WHERE uri = ANY(${repostUriList}::text[])
        AND space_uri IS NOT NULL
    `.execute(db)
  }

  // 4. space_label (PK: record_uri)
  await sql`
    DELETE FROM space_label a
    USING space_label b
    WHERE a.record_uri ~ ${ALPHA_REC_RE}
      AND b.record_uri = regexp_replace(
        a.record_uri,
        '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
        'at:space/\\1/\\2'
      )
  `.execute(db)

  await sql`
    UPDATE space_label
    SET
      space_uri = CASE
        WHEN space_uri ~ ${ALPHA_SPACE_RE}
          THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE space_uri
      END,
      record_uri = CASE
        WHEN record_uri ~ ${ALPHA_REC_RE}
          THEN regexp_replace(record_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE record_uri
      END,
      uri = CASE
        WHEN uri ~ ${ALPHA_REC_RE}
          THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE uri
      END
    WHERE space_uri ~ ${ALPHA_SPACE_RE}
       OR record_uri ~ ${ALPHA_REC_RE}
       OR uri ~ ${ALPHA_REC_RE}
  `.execute(db)

  // 5. notification (indexed by notification_record_idx ("recordUri"), UNIQUE (did, "recordUri", reason))
  const notifUriList = Array.from(notifCandidateRecordUris)
  if (notifUriList.length > 0) {
    await sql`
      DELETE FROM notification a
      USING notification b
      WHERE a."recordUri" = ANY(${notifUriList}::text[])
        AND a."recordUri" ~ ${ALPHA_REC_RE}
        AND b.id <> a.id
        AND b.did = a.did
        AND b.reason = a.reason
        AND b."recordUri" = regexp_replace(
          a."recordUri",
          '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
          'at:space/\\1/\\2'
        )
    `.execute(db)

    await sql`
      UPDATE notification
      SET
        "recordUri" = CASE
          WHEN "recordUri" ~ ${ALPHA_REC_RE}
            THEN regexp_replace("recordUri", '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE "recordUri"
        END,
        "reasonSubject" = CASE
          WHEN "reasonSubject" ~ ${ALPHA_REC_RE}
            THEN regexp_replace("reasonSubject", '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
          ELSE "reasonSubject"
        END
      WHERE "recordUri" = ANY(${notifUriList}::text[])
        AND (
          "recordUri" ~ ${ALPHA_REC_RE}
          OR "reasonSubject" ~ ${ALPHA_REC_RE}
        )
    `.execute(db)
  }
}

export async function down(_db: Kysely<unknown>): Promise<void> {
  // Irreversible data normalization: cannot distinguish migrated Alpha rows from
  // rows natively written in Beta format.
}
