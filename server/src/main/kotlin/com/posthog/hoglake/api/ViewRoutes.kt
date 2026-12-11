package com.posthog.hoglake.api

import com.posthog.hoglake.auth.actorOrRefuse
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.store.CatalogStoreSelector
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import io.ktor.server.routing.routing

/**
 * View routes (openapi listViews/createView/getView/dropView). View SQL
 * travels and is stored verbatim — the server never parses it.
 * Installed separately so App.kt wires it with its own ViewService.
 */
fun Application.installViewRoutes(
    views: ViewBackend,
    selector: CatalogStoreSelector? = null,
) = installViewRoutes({ views }, selector)

fun Application.installViewRoutes(
    views: () -> ViewBackend,
    selector: CatalogStoreSelector? = null,
) {
    routing {
        route("/v1/catalogs/{catalog}/namespaces/{namespace}/views") {
            get {
                val views = selector?.views(call, call.catalog(), views) ?: views()
                call.respond(
                    views.list(call.catalog(), call.namespace()).map { it.toDto() },
                )
            }
            post {
                val views = selector?.views(call, call.catalog(), views) ?: views()
                val req = call.receive<CreateViewRequestDto>()
                call.respond(
                    HttpStatusCode.Created,
                    views.create(
                        call.catalog(),
                        call.namespace(),
                        req.name,
                        req.sql,
                        req.dialect,
                        call.actorOrRefuse(req.author),
                        req.message,
                        req.replace,
                        req.expectedViewUuid,
                        req.expectedDialect,
                    ).toDto(),
                )
            }
            route("/{view}") {
                get {
                    val views = selector?.views(call, call.catalog(), views) ?: views()
                    call.respond(
                        views.get(call.catalog(), call.namespace(), call.view()).toDto(),
                    )
                }
                delete {
                    val views = selector?.views(call, call.catalog(), views) ?: views()
                    call.respond(
                        views.drop(
                            call.catalog(),
                            call.namespace(),
                            call.view(),
                            call.actorOrRefuse(call.request.queryParameters["author"]),
                            call.request.queryParameters["message"],
                        ).toDto(),
                    )
                }
                post("/rename") {
                    val views = selector?.views(call, call.catalog(), views) ?: views()
                    val req = call.receive<RenameViewRequestDto>()
                    call.respond(
                        views.rename(
                            call.catalog(),
                            call.namespace(),
                            call.view(),
                            req.newName,
                            call.actorOrRefuse(req.author),
                            req.message,
                        ).toDto(),
                    )
                }
            }
        }
    }
}

private fun ApplicationCall.view() = pathParam("view")
