import { type Kysely, sql } from 'kysely'

export async function up(db: Kysely<unknown>): Promise<void> {
  await db.schema
    .alterTable('audience_app_request')
    .addColumn('allowedAt', 'varchar')
    .execute()
  await sql`
    update audience_app_request set "allowedAt" = "firstAskedAt" where allowed
  `.execute(db)
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await db.schema
    .alterTable('audience_app_request')
    .dropColumn('allowedAt')
    .execute()
}
