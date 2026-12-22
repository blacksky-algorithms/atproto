import { type RawBuilder, type SqlBool, sql } from 'kysely'

/**
 * A DID as SQL: a column of the enclosing query or a bound value. The table
 * aliases used below (af, ab, alb, al, ali, aa, atd) must not be used by a
 * caller.
 */
export type DidSql = RawBuilder<unknown>
export type UriSql = RawBuilder<unknown>

export const boundDid = (did: string): DidSql => sql`${did}::varchar`

export const follows = (from: DidSql, to: DidSql) => sql<SqlBool>`exists (
  select 1 from follow af
  where af.creator = ${from} and af."subjectDid" = ${to})`

// An entry counts only when the list's owner wrote it.
export const blocks = (from: DidSql, to: DidSql) => sql<SqlBool>`(exists (
    select 1 from actor_block ab
    where ab.creator = ${from} and ab."subjectDid" = ${to})
  or exists (
    select 1 from list_block alb
    join list al on al.uri = alb."subjectUri"
    join list_item ali on ali."listUri" = al.uri and ali.creator = al.creator
    where alb.creator = ${from} and ali."subjectDid" = ${to}))`

export const isActive = (did: DidSql) => sql<SqlBool>`exists (
  select 1 from actor aa
  where aa.did = ${did}
    and aa."takedownRef" is null
    and coalesce(aa."upstreamStatus", '') in ('', 'active'))`

export const isMutual = (a: DidSql, b: DidSql) => sql<SqlBool>`(
  ${follows(a, b)} and ${follows(b, a)}
  and not ${blocks(a, b)} and not ${blocks(b, a)})`

/** The one rule for who may see what an account shares with its mutuals. */
export const mayAccess = (owner: DidSql, viewer: DidSql) => sql<SqlBool>`(
  ${isActive(owner)} and ${isActive(viewer)}
  and (${owner} = ${viewer} or ${isMutual(owner, viewer)}))`

/** Whether `viewer` may see what `writer` wrote in the space of `owner`. */
export const maySee = (owner: DidSql, writer: DidSql, viewer: DidSql) =>
  sql<SqlBool>`(${writer} = ${viewer}
    or (${mayAccess(owner, viewer)} and ${mayAccess(owner, writer)}))`

/** Whether `viewer` wrote the public post at `quoteUri`, which `writer` quotes. */
export const mayOpenAsQuoted = (
  owner: DidSql,
  writer: DidSql,
  viewer: DidSql,
  quoteUri: UriSql,
) => sql<SqlBool>`(
  starts_with(${quoteUri}, 'at://' || ${viewer} || '/app.bsky.feed.post/')
  and ${mayAccess(owner, writer)} and ${isActive(viewer)}
  and not ${blocks(writer, viewer)} and not ${blocks(viewer, writer)}
  and not ${blocks(owner, viewer)} and not ${blocks(viewer, owner)})`

export const takenDown = (...uris: UriSql[]) => sql<SqlBool>`exists (
  select 1 from space_takedown atd where atd.uri in (${sql.join(uris)}))`
