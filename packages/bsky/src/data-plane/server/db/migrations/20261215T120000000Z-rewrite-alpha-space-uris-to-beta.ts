import { type Kysely, sql } from 'kysely'

// Idempotently rewrites Alpha space refs (`at://{did}/space/{type}/{skey}`) and
// Alpha space record URIs (`at://{did}/space/{type}/{skey}/{author}/{collection}/{rkey}`)
// to canonical Beta `at:space/...` format. Already-Beta rows and public rows
// (`space_uri IS NULL`) are untouched.
export async function up(db: Kysely<unknown>): Promise<void> {
  // 1. community_post (PK: uri)
  await sql`
    DELETE FROM community_post a
    USING community_post b
    WHERE a.space_uri IS NOT NULL
      AND a.uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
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
        WHEN space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
          THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE space_uri
      END,
      uri = CASE
        WHEN uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE uri
      END,
      "replyRoot" = CASE
        WHEN "replyRoot" ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace("replyRoot", '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE "replyRoot"
      END,
      "replyParent" = CASE
        WHEN "replyParent" ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace("replyParent", '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE "replyParent"
      END,
      moderation_flagged_by = CASE
        WHEN moderation_flagged_by ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(moderation_flagged_by, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE moderation_flagged_by
      END
    WHERE space_uri IS NOT NULL
      AND (
        space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
        OR uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
        OR "replyRoot" ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
        OR "replyParent" ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
        OR moderation_flagged_by ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
      )
  `.execute(db)

  // 2. "like" (PK: uri, UNIQUE: like_unique_subject (subject, creator))
  await sql`
    DELETE FROM "like" a
    USING "like" b
    WHERE a.space_uri IS NOT NULL
      AND b.uri <> a.uri
      AND (
        (
          a.uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          AND b.uri = regexp_replace(
            a.uri,
            '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
            'at:space/\\1/\\2'
          )
        )
        OR (
          a.subject ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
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
        WHEN space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
          THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE space_uri
      END,
      uri = CASE
        WHEN uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE uri
      END,
      subject = CASE
        WHEN subject ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(subject, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE subject
      END
    WHERE space_uri IS NOT NULL
      AND (
        space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
        OR uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
        OR subject ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
      )
  `.execute(db)

  // 3. repost (PK: uri, UNIQUE: repost_unique_subject (creator, subject))
  await sql`
    DELETE FROM repost a
    USING repost b
    WHERE a.space_uri IS NOT NULL
      AND b.uri <> a.uri
      AND (
        (
          a.uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          AND b.uri = regexp_replace(
            a.uri,
            '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$',
            'at:space/\\1/\\2'
          )
        )
        OR (
          a.subject ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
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
        WHEN space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
          THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE space_uri
      END,
      uri = CASE
        WHEN uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE uri
      END,
      subject = CASE
        WHEN subject ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(subject, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE subject
      END
    WHERE space_uri IS NOT NULL
      AND (
        space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
        OR uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
        OR subject ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
      )
  `.execute(db)

  // 4. space_label (PK: record_uri)
  await sql`
    DELETE FROM space_label a
    USING space_label b
    WHERE a.record_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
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
        WHEN space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
          THEN regexp_replace(space_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE space_uri
      END,
      record_uri = CASE
        WHEN record_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(record_uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE record_uri
      END,
      uri = CASE
        WHEN uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
          THEN regexp_replace(uri, '^at://(did:[^/]+)/space/([^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+)$', 'at:space/\\1/\\2')
        ELSE uri
      END
    WHERE space_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+$'
       OR record_uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
       OR uri ~ '^at://did:[^/]+/space/[^/]+/[^/]+/did:[^/]+/[^/]+/[^/]+$'
  `.execute(db)
}

export async function down(_db: Kysely<unknown>): Promise<void> {
  // Irreversible data normalization: cannot distinguish migrated Alpha rows from
  // rows natively written in Beta format.
}
