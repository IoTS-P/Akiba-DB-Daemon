package org.iotsplab.akiba.dbDaemon.operations

import io.ktor.http.HttpStatusCode
import org.iotsplab.akiba.dbDaemon.AbstractPostRoute
import org.iotsplab.akiba.dbDaemon.RouteContext

/**
 * Agent assets: the pieces an agent is assembled from — prompts, iteration strategies, hooks,
 * sub-agent templates, and profiles that reference them.
 *
 * One table with a `kind` column, because they share a lifecycle: written here, referenced by
 * a profile, exported and imported as a unit. A profile's references live in `meta`, so a
 * profile is one row and its meaning is visible without joins.
 */
object AssetOps {

    /** Kinds a row may carry; anything else is a client bug, refused rather than stored. */
    private val kinds = setOf("profile", "prompt", "strategy", "harness", "template")

    /** Single-user deployment: everything belongs to the service account. */
    private const val DEFAULT_OWNER = "akiba"

    private fun badRequest(message: String) = HttpStatusCode.BadRequest.description(message)

    /** Create or overwrite an asset. Returns the id, so a caller can reference it at once. */
    object SaveAsset : AbstractPostRoute() {
        override val path: String = "/asset/save"

        data class Request(
            val assetId: String? = null,
            val owner: String = DEFAULT_OWNER,
            val kind: String,
            val name: String,
            val description: String = "",
            val body: String = "",
            /** JSON object; kept as text because the column is jsonb. */
            val meta: String = "{}",
        )

        override suspend fun handle(ctx: RouteContext): Any? {
            val req = ctx.receive<Request>()
            if (req.kind !in kinds) {
                return badRequest("Invalid kind '${req.kind}'. Must be one of $kinds")
            }
            if (req.name.isBlank()) return badRequest("name is required")
            val fa = try { fastAccess(ctx) } catch (e: FastAccessException) { return e.code }

            var assetId: String? = null
            var created = false
            fa.session.useDb { conn ->
                // The id is read inside the statement's own scope: closing the statement
                // closes its result set, so it cannot be handed out.
                val existing: String? = if (req.assetId != null) {
                    conn.prepareStatement(
                        "SELECT asset_id::text FROM agent_assets WHERE asset_id = ?::uuid"
                    ).use { ps ->
                        ps.setString(1, req.assetId)
                        ps.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
                    }
                } else {
                    conn.prepareStatement(
                        "SELECT asset_id::text FROM agent_assets WHERE owner = ? AND kind = ? AND name = ?"
                    ).use { ps ->
                        ps.setString(1, req.owner)
                        ps.setString(2, req.kind)
                        ps.setString(3, req.name)
                        ps.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
                    }
                }

                if (existing != null) {
                    conn.prepareStatement(
                        """
                        UPDATE agent_assets
                           SET kind = ?, name = ?, description = ?, body = ?, meta = ?::jsonb,
                               updated_at = now()
                         WHERE asset_id = ?::uuid
                        """.trimIndent()
                    ).use { ps ->
                        ps.setString(1, req.kind)
                        ps.setString(2, req.name)
                        ps.setString(3, req.description)
                        ps.setString(4, req.body)
                        ps.setString(5, req.meta)
                        ps.setString(6, existing)
                        ps.executeUpdate()
                    }
                    assetId = existing
                } else {
                    assetId = conn.prepareStatement(
                        """
                        INSERT INTO agent_assets (owner, kind, name, description, body, meta)
                        VALUES (?, ?, ?, ?, ?, ?::jsonb)
                        RETURNING asset_id::text
                        """.trimIndent()
                    ).use { ps ->
                        ps.setString(1, req.owner)
                        ps.setString(2, req.kind)
                        ps.setString(3, req.name)
                        ps.setString(4, req.description)
                        ps.setString(5, req.body)
                        ps.setString(6, req.meta)
                        ps.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
                    }
                    created = true
                }
            }
            return mapOf("assetId" to assetId, "created" to created)
        }
    }

    /** Every asset of a kind, newest first; the body is left out to keep the list small. */
    object ListAssets : AbstractPostRoute() {
        override val path: String = "/asset/list"

        data class Request(
            val owner: String = DEFAULT_OWNER,
            val kind: String? = null,
            val limit: Int = 100,
            val offset: Int = 0,
        )

        override suspend fun handle(ctx: RouteContext): Any? {
            val req = ctx.receive<Request>()
            val fa = try { fastAccess(ctx) } catch (e: FastAccessException) { return e.code }

            val rows = mutableListOf<Map<String, Any?>>()
            fa.session.useDb { conn ->
                val filters = if (req.kind != null) "WHERE owner = ? AND kind = ?" else "WHERE owner = ?"
                conn.prepareStatement(
                    "SELECT asset_id::text, kind, name, description, length(body) AS body_length, " +
                        "meta::text, created_at, updated_at FROM agent_assets $filters " +
                        "ORDER BY updated_at DESC LIMIT ? OFFSET ?"
                ).use { ps ->
                    var i = 1
                    ps.setString(i++, req.owner)
                    req.kind?.let { ps.setString(i++, it) }
                    ps.setInt(i++, req.limit.coerceIn(1, 500))
                    ps.setInt(i, req.offset.coerceAtLeast(0))
                    ps.executeQuery().use { rs ->
                        while (rs.next()) {
                            rows.add(mapOf(
                                "assetId" to rs.getString("asset_id"),
                                "kind" to rs.getString("kind"),
                                "name" to rs.getString("name"),
                                "description" to rs.getString("description"),
                                "bodyLength" to rs.getInt("body_length"),
                                "meta" to rs.getString("meta"),
                                "createdAt" to rs.getString("created_at"),
                                "updatedAt" to rs.getString("updated_at"),
                            ))
                        }
                    }
                }
            }
            return rows
        }
    }

    /** One asset in full, body included: this is what an agent profile is read from. */
    object GetAsset : AbstractPostRoute() {
        override val path: String = "/asset/get"

        data class Request(val assetId: String)

        override suspend fun handle(ctx: RouteContext): Any? {
            val req = ctx.receive<Request>()
            val fa = try { fastAccess(ctx) } catch (e: FastAccessException) { return e.code }

            var row: Map<String, Any?>? = null
            fa.session.useDb { conn ->
                conn.prepareStatement(
                    "SELECT asset_id::text, kind, name, description, body, meta::text, created_at, updated_at " +
                        "FROM agent_assets WHERE asset_id = ?::uuid"
                ).use { ps ->
                    ps.setString(1, req.assetId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) {
                            row = mapOf(
                                "assetId" to rs.getString("asset_id"),
                                "kind" to rs.getString("kind"),
                                "name" to rs.getString("name"),
                                "description" to rs.getString("description"),
                                "body" to rs.getString("body"),
                                "meta" to rs.getString("meta"),
                                "createdAt" to rs.getString("created_at"),
                                "updatedAt" to rs.getString("updated_at"),
                            )
                        }
                    }
                }
            }
            return row ?: HttpStatusCode.NotFound.description("No asset with id ${req.assetId}")
        }
    }

    /** Remove an asset. Profiles that reference it are not rewritten — the caller checks first. */
    object DeleteAsset : AbstractPostRoute() {
        override val path: String = "/asset/delete"

        data class Request(val assetId: String)

        override suspend fun handle(ctx: RouteContext): Any? {
            val req = ctx.receive<Request>()
            val fa = try { fastAccess(ctx) } catch (e: FastAccessException) { return e.code }

            var deleted = 0
            fa.session.useDb { conn ->
                conn.prepareStatement("DELETE FROM agent_assets WHERE asset_id = ?::uuid").use { ps ->
                    ps.setString(1, req.assetId)
                    deleted = ps.executeUpdate()
                }
            }
            return mapOf("deleted" to deleted)
        }
    }
}
