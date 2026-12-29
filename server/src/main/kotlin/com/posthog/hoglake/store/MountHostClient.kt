package com.posthog.hoglake.store

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.BuildInfo
import com.posthog.hoglake.auth.verifiedBackendAuthority
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.observability.REQUEST_ID_HEADER
import com.posthog.hoglake.observability.requestId
import com.posthog.hoglake.service.Identifiers
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.parseHeaderValue
import io.ktor.server.application.ApplicationCall
import io.ktor.server.netty.NettyApplicationCall
import io.ktor.server.response.respondBytes
import io.ktor.server.response.respondBytesWriter
import io.ktor.server.routing.RoutingCall
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.io.IOException
import java.io.InputStream
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.zip.DataFormatException
import java.util.zip.GZIPInputStream
import java.util.zip.Inflater
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * A mount Client's side of the Host/Client split (#291's `RemoteCatalog`,
 * plan row 1.3c): the reader for one remote [host] of kind `hoglake`. It
 * forwards a mount reader's request to that host and relays its answer.
 * Which host serves a name is the resolver's to say ([MountHostResolver]);
 * this class knows only the host it was built for.
 *
 * It decides nothing about isolation. The caller is checked as a mount
 * reader before a binding to this client exists
 * ([CatalogStoreSelector.resolve]); here the caller's `Authorization`
 * header goes to the Host unchanged, and the Host verifies the token again
 * and applies its own `ReadScope`. The Client holds no team values and
 * filters nothing.
 *
 * What it does own:
 * - **Where a request goes.** Only the host's origin. Every path is built here from
 *   literals, the mount name (which must have the reserved shape) and
 *   namespace and table names that pass the identifier grammar, each
 *   percent-encoded as one segment; a name outside the grammar is the 404 a
 *   missing one gets, with nothing sent. For a remote schema the path is
 *   the caller's own: its catalog, the schema's name on the host
 *   ([MountHost.remoteName], by default its local name) and the table, by
 *   the same rules. Query parameters are re-encoded one
 *   by one; one named `catalog`, `namespace` or `table` (in any letter case)
 *   is not sent, because those are route values and come from the path only.
 *   Redirects are not followed and no proxy is used.
 * - **Bounds.** One cap over the host's requests in flight (non-blocking:
 *   503 `mount_proxy_busy`), a connect timeout, one deadline per request
 *   covering the wait for the Host and its whole body, and a byte cap on a
 *   body (the host's `max_concurrent`, `timeout_ms`, `max_response_bytes`).
 *   The cap bounds the JSON the caller receives; a gzip body forwarded
 *   unchanged is also capped on the size it inflates to. The
 *   handler suspends while the Host works, so no request-dispatcher thread
 *   is held; a body is streamed, never held whole, and so is one rewritten.
 * - **What comes back.** A 200 JSON body, byte for byte, except one
 *   field of a remote schema's namespace and table answers when the schema
 *   has another name on the host, rewritten as it streams ([relaySchema]).
 *   A typed refusal (an allowed status and an `ApiError` body) as the Host's status, code
 *   and detail. Unreachable or late: 503 `mount_host_unavailable`. Anything
 *   else: 502 `mount_host_invalid_response`. No message built here carries
 *   the Host's address or bytes the Host sent.
 */
class MountHostClient(
    /** The host this reader serves: what it is, where, and how to authenticate to it. */
    val host: MountHost,
    connectTimeoutMs: Long = CONNECT_TIMEOUT_MS,
    /** The most bytes of a 200 body read before this server commits its own response. */
    private val prebufferBytes: Int = PREBUFFER_BYTES,
) : AutoCloseable {
    init {
        // This reader speaks one protocol: another hoglake's mount routes.
        // A host of any other kind needs a reader of its own.
        require(host.kind == MountHost.Kind.HOGLAKE) { "no reader for a mount host of kind '${host.kind.wire}'" }
        require(prebufferBytes >= 1)
    }

    private val timeoutMs = host.timeoutMs
    private val maxResponseBytes = host.maxResponseBytes
    private val log = KotlinLogging.logger {}
    private val base = URI(host.origin.scheme, null, host.origin.host, host.origin.port, null, null, null).toString()
    private val permits = Semaphore(host.maxConcurrent)

    /**
     * Where this host's blocking body reads run: as many threads as it has
     * permits, and its own allowance, so a stalled host cannot use up the
     * shared IO threads the probe and request parsing also run on.
     */
    private val io = Dispatchers.IO.limitedParallelism(host.maxConcurrent)
    private val json = jacksonObjectMapper()

    private val http: HttpClient =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofMillis(connectTimeoutMs))
            // Only the host's origin is ever contacted: a redirect is an invalid answer, not a second address.
            .followRedirects(HttpClient.Redirect.NEVER)
            .proxy(HttpClient.Builder.NO_PROXY)
            .build()

    /** Closes a body still being read at its request's deadline; one daemon thread, no queue growth. */
    private val watchdog =
        ScheduledThreadPoolExecutor(1) { task -> Thread(task, "hoglake-mount-host-deadline").apply { isDaemon = true } }
            .apply { removeOnCancelPolicy = true }

    /** Requests in flight right now; a test holds the cap through [permits]. */
    internal val cap: Semaphore get() = permits

    /**
     * The four routes of a remote schema ([CatalogBinding.RemoteSchema]):
     * the caller's request for the namespace `schema.schema` of its own
     * catalog, sent to this host with the same path and query, the
     * namespace under its name on the host. The Host derives what to serve
     * from the catalog, the schema and the token; the Client holds no table
     * list. Each names the field of its answer that carries the namespace
     * name, if one does: the namespace's `name`, the table's `namespace`.
     */
    suspend fun schemaNamespace(
        call: ApplicationCall,
        schema: CatalogBinding.RemoteSchema,
    ) = relaySchema(call, schema, "name")

    suspend fun schemaTables(
        call: ApplicationCall,
        schema: CatalogBinding.RemoteSchema,
    ) = relaySchema(call, schema, null, "tables")

    suspend fun schemaTable(
        call: ApplicationCall,
        schema: CatalogBinding.RemoteSchema,
        table: String,
    ) = relaySchema(call, schema, "namespace", "tables", tableName(schema.schema, table))

    suspend fun schemaScan(
        call: ApplicationCall,
        schema: CatalogBinding.RemoteSchema,
        table: String,
    ) = relaySchema(call, schema, null, "tables", tableName(schema.schema, table), "scan")

    /** [schemaScan]'s paged form, GET .../scan/pages, relayed as it came: the Host pages the scan. */
    suspend fun schemaScanPages(
        call: ApplicationCall,
        schema: CatalogBinding.RemoteSchema,
        table: String,
    ) = relaySchema(call, schema, null, "tables", tableName(schema.schema, table), "scan", "pages")

    /**
     * Forward the caller's GET for `/v1/catalogs/{catalog}/namespaces/{schema}[/tail...]`,
     * the schema under its name on the host, and relay the answer as
     * [relay] does. When that name is not the local one and the answer
     * carries the namespace name in [field], the answer is rewritten as it
     * streams ([NamespaceFieldRewrite]): [field] must hold the host's name,
     * and becomes the local one; nothing else changes. An answer the
     * rewrite refuses is an invalid one, refused as [relay] refuses a body
     * over the size cap.
     */
    private suspend fun relaySchema(
        call: ApplicationCall,
        schema: CatalogBinding.RemoteSchema,
        field: String?,
        vararg tail: String,
    ) {
        check((host.match as? MountMatch.RemoteSchemaMatch)?.relays(schema.schema) == true) {
            "not this host's remote schema"
        }
        if (!CATALOG.matches(schema.catalog)) throw HoglakeException.NotFound("catalog '${schema.catalog}'")
        // Only a namespace entry has an alias; a family relay always has the same name on both sides.
        val remote = host.remoteName ?: schema.schema
        val subject = Subject(setOf(schema.label), "namespace '${schema.schema}' in catalog '${schema.catalog}'")
        val path = path(schema.catalog, listOf("namespaces", remote) + tail)
        if (field == null || remote == schema.schema) return relay(call, subject, path)
        NamespaceFieldRewrite(field, remote, schema.schema) { invalid(subject.labels, it) }
            .use { relay(call, subject, path, it) }
    }

    /**
     * What one exchange is for: the names it is counted against in metrics
     * ([labels]) and the wording of the 404 a request with no credential
     * gets ([missing]). Built only by [relaySchema], which checks the names
     * first, so no label is raw request input.
     */
    private class Subject(
        val labels: Set<String>,
        val missing: String,
    )

    private suspend fun relay(
        call: ApplicationCall,
        subject: Subject,
        path: String,
        /** Rewrites the body as it streams ([relaySchema]); null sends it byte for byte. */
        rewrite: NamespaceFieldRewrite? = null,
    ) {
        val mounts = subject.labels
        // The answer is rebuilt here, so the Host's header is set again: a read session's answer is never stored.
        if (call.verifiedBackendAuthority?.isReadSession == true) {
            call.response.headers.append(HttpHeaders.CacheControl, "no-store")
        }
        val gzipRequested = rewrite == null && acceptsGzip(call)
        exchange(call, subject, URI.create(base + path + query(call)), gzipRequested) { body, deadline, isGzip ->
            val head = read(body, prebufferBytes, mounts, deadline)
            if (head.size > maxResponseBytes) throw tooLarge(mounts)
            // Gzip is forwarded as-is, so the same cap applies to the size it inflates to.
            val inflated =
                if (isGzip) GzipInflated(maxResponseBytes, { tooLarge(mounts) }, { invalid(mounts, it) }) else null
            try {
                if (inflated != null) {
                    withContext(io) { inflated.feed(head) }
                    if (head.size <= prebufferBytes) inflated.end()
                }
                if (isGzip) {
                    call.response.headers.append(HttpHeaders.ContentEncoding, "gzip")
                    call.response.headers.append(HttpHeaders.Vary, HttpHeaders.AcceptEncoding)
                }
                if (head.size <= prebufferBytes) {
                    // The whole body is in hand: answered complete, or not at all.
                    val whole = if (rewrite == null) head else withContext(io) { rewrite.feed(head) + rewrite.end() }
                    call.respondBytes(whole, ContentType.Application.Json, HttpStatusCode.OK)
                } else {
                    // Refused in the head, a rewrite still gets its status.
                    val first = if (rewrite == null) head else withContext(io) { rewrite.feed(head) }
                    call.respondBytesWriter(ContentType.Application.Json, HttpStatusCode.OK) {
                        val out = this
                        try {
                            withContext(io) {
                                // Flushed as it goes, so the caller gets each
                                // piece when the host sends it and the caller's
                                // pace is this loop's pace.
                                out.writeFully(first)
                                out.flush()
                                var total = head.size.toLong()
                                val buffer = ByteArray(COPY_BUFFER_BYTES)
                                while (true) {
                                    val n =
                                        try {
                                            body.read(buffer)
                                        } catch (e: IOException) {
                                            throw broken(mounts, deadline, e)
                                        }
                                    if (n < 0) break
                                    total += n
                                    if (total > maxResponseBytes) throw tooLarge(mounts)
                                    inflated?.feed(buffer, 0, n)
                                    val chunk = rewrite?.feed(buffer, 0, n)
                                    if (chunk == null) out.writeFully(buffer, 0, n) else out.writeFully(chunk)
                                    out.flush()
                                }
                                inflated?.end()
                                rewrite?.let { out.writeFully(it.end()) }
                            }
                        } catch (cause: Throwable) {
                            // The response is already under way, so no status
                            // can say it failed. Drop the caller's connection
                            // before the engine can end the body: the reader
                            // then sees a broken transfer, never a partial
                            // array closed as a complete one (#291 §9).
                            dropConnection(call)
                            out.cancel(cause)
                            throw cause
                        }
                    }
                }
            } finally {
                inflated?.close()
            }
        }
    }

    /**
     * One request to the Host under the cap and the deadline. [onOk] gets
     * the body of a 200 JSON answer (and whether it is gzip-encoded); every
     * other answer is thrown as the typed error the caller is given. Counted
     * and timed against the [subject]'s labels: mount names the caller's
     * verified `cat` holds, or a remote schema's local name.
     */
    private suspend fun <T> exchange(
        call: ApplicationCall,
        subject: Subject,
        uri: URI,
        gzipRequested: Boolean,
        onOk: suspend (body: InputStream, deadline: Deadline, isGzip: Boolean) -> T,
    ): T {
        val mounts = subject.labels
        val authorization =
            when (host.auth) {
                // The caller's own credential, exactly as it arrived and as
                // the auth plugin verified it. Right only because this host
                // verifies the same issuer's tokens (MountHost.Auth.FORWARD).
                MountHost.Auth.FORWARD ->
                    call.request.headers[HttpHeaders.Authorization]
                        ?: throw HoglakeException.NotFound(subject.missing)
            }
        if (!permits.tryAcquire()) {
            mounts.forEach { Metrics.mountRefused(it, "mount_proxy_busy") }
            throw HoglakeException.MountProxyBusy("too many mount requests are in flight on this server; retry shortly")
        }
        val started = System.nanoTime()
        try {
            val request =
                try {
                    HttpRequest.newBuilder(uri)
                        .timeout(Duration.ofMillis(timeoutMs))
                        .GET()
                        .header(HttpHeaders.Accept, "application/json")
                        .header(HttpHeaders.AcceptEncoding, if (gzipRequested) "gzip" else "identity")
                        .header(HttpHeaders.UserAgent, USER_AGENT)
                        .header(HttpHeaders.Authorization, authorization)
                        .also { builder -> call.requestId?.let { builder.header(REQUEST_ID_HEADER, it) } }
                        .build()
                } catch (_: IllegalArgumentException) {
                    // The JDK names the offending value in its message, and
                    // that value is a credential: it goes no further.
                    throw HoglakeException.Validation("this request's headers cannot be forwarded to the mount host")
                }
            // [timeoutMs] bounds the wait for the host and its body. The
            // grace on top bounds what is left: a caller too slow to take
            // the body. Past it the request ends and its permit is free.
            return withTimeout(timeoutMs + CALLER_GRACE_MS) {
                val response =
                    try {
                        http.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream()).awaitOrAbort()
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        throw unreachable(mounts, e)
                    }
                response.body().use { body ->
                    val deadline = Deadline(body, timeoutMs - (System.nanoTime() - started) / NANOS_PER_MS)
                    try {
                        if (response.statusCode() == HttpStatusCode.OK.value) {
                            if (!isJson(response)) throw invalid(mounts, "a 200 that is not JSON")
                            val encoded = contentEncoding(response)
                            if (!isFramed(response, encoded, gzipRequested)) {
                                throw invalid(mounts, "a 200 body with no length and no chunking")
                            }
                            onOk(body, deadline, encoded == "gzip")
                        } else {
                            throw refusal(
                                mounts,
                                response,
                                read(body, ERROR_BODY_BYTES, mounts, deadline),
                                gzipRequested,
                            )
                        }
                    } finally {
                        deadline.cancel()
                    }
                }
            }
        } catch (_: TimeoutCancellationException) {
            throw unavailable(mounts, timedOut = true)
        } finally {
            permits.release()
            val nanos = System.nanoTime() - started
            mounts.forEach { Metrics.mountProxied(it, nanos) }
        }
    }

    /**
     * Await the host's answer, and abort the exchange if this request is
     * cancelled meanwhile (`cancel(true)` is what the JDK client acts on).
     * An answer that arrives too late for a cancelled request has its body
     * closed, so its connection is not left open with nobody reading.
     */
    private suspend fun CompletableFuture<HttpResponse<InputStream>>.awaitOrAbort(): HttpResponse<InputStream> =
        suspendCancellableCoroutine { continuation ->
            whenComplete { response, failure ->
                if (failure != null) {
                    continuation.resumeWithException((failure as? CompletionException)?.cause ?: failure)
                } else {
                    continuation.resume(response) { _, late, _ -> runCatching { late.body().close() } }
                }
            }
            continuation.invokeOnCancellation { cancel(true) }
        }

    /** At most [limit] + 1 bytes of [body], read off the request dispatcher. */
    private suspend fun read(
        body: InputStream,
        limit: Int,
        mounts: Set<String>,
        deadline: Deadline,
    ): ByteArray =
        withContext(io) {
            try {
                body.readNBytes(limit + 1)
            } catch (e: IOException) {
                throw broken(mounts, deadline, e)
            }
        }

    /** The Host's own refusal when it is one this server relays, else an invalid answer. */
    private fun refusal(
        mounts: Set<String>,
        response: HttpResponse<*>,
        bytes: ByteArray,
        gzipRequested: Boolean,
    ): HoglakeException {
        val status = response.statusCode()
        val encoded = contentEncoding(response)
        val encodingOk = encoded == "identity" || (gzipRequested && encoded == "gzip")
        if (!encodingOk || status !in RELAYED_STATUSES || bytes.size > ERROR_BODY_BYTES) {
            return invalid(mounts, "status $status without a typed error")
        }
        val payload =
            if (encoded == "gzip") {
                runCatching {
                    GZIPInputStream(bytes.inputStream()).use { it.readNBytes(ERROR_BODY_BYTES + 1) }
                }.getOrNull()?.takeIf { it.size <= ERROR_BODY_BYTES }
                    ?: return invalid(mounts, "status $status with invalid gzip error body")
            } else {
                bytes
            }
        val node =
            runCatching { json.readTree(payload) }.getOrNull()
                ?.takeIf { it.isObject }
        val code = node?.get("error")?.takeIf(JsonNode::isTextual)?.asText()?.takeIf(ERROR_CODE::matches)
        if (node == null || code == null) return invalid(mounts, "status $status without a typed error")
        val detail = node.get("detail")?.takeIf(JsonNode::isTextual)?.asText()?.take(DETAIL_CHARS)
        val retryAfter =
            response.headers().firstValue(HttpHeaders.RetryAfter).orElse(null)?.trim()?.toLongOrNull()
                ?.takeIf { it in 0..MAX_RETRY_AFTER_SECONDS }
        mounts.forEach { Metrics.mountProxyUpstreamError(it, "http_$status") }
        return HoglakeException.MountHostRefused(
            status,
            code,
            detail ?: "the mount host refused the request",
            retryAfter,
        )
    }

    private fun isJson(response: HttpResponse<*>): Boolean =
        response.headers().firstValue(HttpHeaders.ContentType).orElse(null)
            ?.let { runCatching { ContentType.parse(it) }.getOrNull() }
            ?.match(ContentType.Application.Json) == true

    private fun acceptsGzip(call: ApplicationCall): Boolean {
        val headers = call.request.headers.getAll(HttpHeaders.AcceptEncoding) ?: return false
        var accepted = false
        for (header in headers) {
            for (entry in parseHeaderValue(header)) {
                val coding = entry.value.trim().lowercase()
                if (coding == "gzip") {
                    val qParam = entry.params.firstOrNull { it.name.equals("q", ignoreCase = true) }
                    if (qParam != null) {
                        val q = qParam.value.toDoubleOrNull() ?: return false
                        if (q <= 0.0) return false
                    }
                    accepted = true
                }
            }
        }
        return accepted
    }

    private fun contentEncoding(response: HttpResponse<*>): String? {
        val values =
            response.headers().allValues(HttpHeaders.ContentEncoding)
                .flatMap { it.split(',') }
                .map { it.trim().lowercase() }
                .filter { it.isNotEmpty() }
        return when (values.size) {
            0 -> "identity"
            1 -> values[0]
            else -> null
        }
    }

    /**
     * A body whose end the JDK client can tell from a cut connection: it
     * has a length or is chunked, and carries an encoding this relay
     * requested (`identity`, or `gzip` when [gzipRequested] is true). Without
     * either framing, a truncated body would read as a complete one.
     */
    private fun isFramed(
        response: HttpResponse<*>,
        encoded: String?,
        gzipRequested: Boolean,
    ): Boolean {
        val encodingOk = encoded == "identity" || (gzipRequested && encoded == "gzip")
        if (!encodingOk) return false
        val headers = response.headers()
        val chunked = headers.allValues(HttpHeaders.TransferEncoding).any { "chunked" in it.lowercase() }
        val length = headers.firstValue(HttpHeaders.ContentLength).orElse(null)?.trim()?.toLongOrNull()
        return chunked || length != null
    }

    private fun unreachable(
        mounts: Set<String>,
        cause: Exception,
    ): HoglakeException {
        val timedOut = generateSequence<Throwable>(cause) { it.cause }.take(8).any { it is HttpTimeoutException }
        log.warn { "mount host ${host.id} request failed: ${cause.javaClass.simpleName}" }
        return unavailable(mounts, timedOut)
    }

    /** A body that stopped arriving: the deadline closed it, or the connection broke. */
    private fun broken(
        mounts: Set<String>,
        deadline: Deadline,
        cause: IOException,
    ): HoglakeException {
        log.warn { "mount host ${host.id} body failed: ${cause.javaClass.simpleName}, expired=${deadline.expired}" }
        return unavailable(mounts, deadline.expired)
    }

    private fun unavailable(
        mounts: Set<String>,
        timedOut: Boolean,
    ): HoglakeException {
        mounts.forEach { Metrics.mountProxyUpstreamError(it, if (timedOut) "timeout" else "unavailable") }
        return HoglakeException.MountHostUnavailable(
            if (timedOut) "the mount host did not answer in time" else "the mount host could not be reached",
        )
    }

    private fun invalid(
        mounts: Set<String>,
        what: String,
    ): HoglakeException {
        // What was wrong goes to the log; the caller is told only that the Host broke its contract.
        log.warn { "mount host ${host.id} answered with $what" }
        mounts.forEach { Metrics.mountProxyUpstreamError(it, "invalid_response") }
        return HoglakeException.MountHostInvalidResponse("the mount host answered with an unexpected response")
    }

    private fun tooLarge(mounts: Set<String>): HoglakeException {
        log.warn { "mount host ${host.id} body is over the $maxResponseBytes byte cap" }
        mounts.forEach { Metrics.mountProxyUpstreamError(it, "response_too_large") }
        return HoglakeException.MountHostInvalidResponse("the mount host's answer is larger than this server forwards")
    }

    /**
     * Close the caller's connection without finishing the response. The
     * engine would otherwise end a cancelled body as a complete, shorter one
     * (measured on Netty: a 200 with a terminated chunked body). Netty is
     * the one engine this server runs on; on any other (the in-process test
     * host) the cancelled body alone stands, cut short and not valid JSON.
     */
    private fun dropConnection(call: ApplicationCall) {
        val engineCall = (call as? RoutingCall)?.pipelineCall?.engineCall ?: call
        val netty = engineCall as? NettyApplicationCall
        if (netty == null) {
            log.warn { "mount host ${host.id}: a failed body could not be cut at the connection (not a Netty call)" }
        } else {
            netty.context.close()
        }
    }

    /**
     * Counts what a gzip body inflates to, and throws once that is over [cap]
     * or once the body cannot be measured: the header must be valid and whole
     * in the first chunk, the deflate stream must inflate and finish, and
     * the first member's trailer must arrive whole with nothing after it.
     * [end] is called once the whole body has been fed.
     */
    internal class GzipInflated(
        private val cap: Long,
        private val tooLarge: () -> Throwable,
        private val invalid: (String) -> Throwable,
    ) : AutoCloseable {
        private val inflater = Inflater(true)
        private val discard = ByteArray(8 * 1024)
        private var total = 0L
        private var started = false
        private var trailer = 0L

        fun feed(
            chunk: ByteArray,
            offset: Int = 0,
            length: Int = chunk.size,
        ) {
            var from = offset
            if (!started) {
                // Only ever the head, which starts at offset 0.
                from = deflateAt(chunk)
                if (from < 0) throw invalid("a gzip header that is missing, invalid, or incomplete")
                started = true
            }
            val end = offset + length
            if (inflater.finished()) return afterMember(end - from)
            inflater.setInput(chunk, from, end - from)
            try {
                while (!inflater.finished()) {
                    val room = if (cap - total >= discard.size) discard.size else (cap - total + 1).toInt()
                    val got = inflater.inflate(discard, 0, room)
                    if (got == 0 && !inflater.finished()) {
                        if (inflater.needsInput()) return
                        throw invalid("a gzip body that cannot be inflated")
                    }
                    total += got
                    if (total > cap) throw tooLarge()
                }
            } catch (_: DataFormatException) {
                throw invalid("a gzip body that cannot be inflated")
            }
            afterMember(inflater.remaining)
        }

        fun end() {
            if (!inflater.finished() || trailer < TRAILER_BYTES) {
                throw invalid("a gzip body that ends before its member does")
            }
        }

        private fun afterMember(bytes: Int) {
            trailer += bytes
            if (trailer > TRAILER_BYTES) throw invalid("bytes after the gzip member")
        }

        override fun close() = inflater.close()

        internal companion object {
            private const val SKIP = -2
            private const val TRAILER_BYTES = 8

            /** Where deflate starts, or [SKIP] if the header is missing, invalid, or does not fit in [b]. */
            internal fun deflateAt(b: ByteArray): Int {
                fun skipNul(from: Int): Int {
                    var i = from
                    while (i < b.size && b[i] != 0.toByte()) i++
                    return if (i < b.size) i + 1 else SKIP
                }
                val end = b.size
                if (end < 10 || b[0] != 0x1f.toByte() || b[1] != 0x8b.toByte() || b[2] != 8.toByte()) return SKIP
                val flags = b[3].toInt() and 0xff
                if ((flags and 0xe0) != 0) return SKIP
                var p = 10
                if ((flags and 4) != 0) {
                    if (p + 2 > end) return SKIP
                    p += 2 + ((b[p].toInt() and 0xff) or ((b[p + 1].toInt() and 0xff) shl 8))
                    if (p > end) return SKIP
                }
                if ((flags and 8) != 0) p = skipNul(p)
                if (p >= 0 && (flags and 16) != 0) p = skipNul(p)
                if (p >= 0 && (flags and 2) != 0) p += 2
                return if (p < 0 || p > end) SKIP else p
            }
        }
    }

    /** Closes [body] when the request's deadline passes, which fails the read in progress. */
    private inner class Deadline(
        body: InputStream,
        remainingMs: Long,
    ) {
        @Volatile
        var expired = false
            private set

        private val task =
            watchdog.schedule(
                {
                    expired = true
                    runCatching { body.close() }
                },
                remainingMs.coerceAtLeast(0),
                TimeUnit.MILLISECONDS,
            )

        fun cancel() {
            task.cancel(false)
        }
    }

    override fun close() {
        watchdog.shutdownNow()
        http.shutdownNow()
    }

    internal companion object {
        const val CONNECT_TIMEOUT_MS = 2_000L
        const val PREBUFFER_BYTES = 64 * 1024
        private const val COPY_BUFFER_BYTES = 64 * 1024
        private const val ERROR_BODY_BYTES = 64 * 1024

        /** Past the host's deadline, how long a caller may still take to receive the body. */
        private const val CALLER_GRACE_MS = 10_000L
        private const val DETAIL_CHARS = 4_096
        private const val MAX_RETRY_AFTER_SECONDS = 3_600L
        private const val NANOS_PER_MS = 1_000_000L

        /** The Host's client class for this hop (`auth/AuthPlugin.kt`). */
        val USER_AGENT = "hoglake-server/${BuildInfo.version} (mount-client)"

        /** The statuses a typed Host refusal is relayed with; any other is an invalid answer. */
        val RELAYED_STATUSES = setOf(400, 401, 403, 404, 409, 410, 422, 429, 500, 501, 503)
        private val ERROR_CODE = Regex("^[a-z][a-z0-9_]{0,63}$")
        private val IDENTIFIER = Regex(Identifiers.PATTERN)
        private val CATALOG = Regex(Identifiers.CATALOG_NAME_PATTERN)

        /** [namespace] as a path segment, or the 404 a missing namespace gets when no catalog could hold it. */
        fun namespaceName(namespace: String): String {
            if (!IDENTIFIER.matches(namespace)) {
                throw HoglakeException.NotFound("namespace '${Identifiers.cap(namespace)}'")
            }
            return namespace
        }

        /** [table] as a path segment, or the 404 a missing table gets when no catalog could hold it. */
        fun tableName(
            namespace: String,
            table: String,
        ): String {
            if (!IDENTIFIER.matches(table)) {
                throw HoglakeException.NotFound("table '${Identifiers.cap(namespace)}.${Identifiers.cap(table)}'")
            }
            return table
        }

        /**
         * [value] as exactly one path segment: every byte outside the URI
         * unreserved set is percent-encoded, so no `/`, `?`, `#` or `%` in
         * a name can end the segment or start another part of the URL. A
         * segment of dots alone is refused: it would be a relative
         * reference.
         */
        fun pathSegment(value: String): String {
            require(value.isNotEmpty() && value.any { it != '.' }) { "not a path segment" }
            return encode(value, "")
        }

        /** The upstream path for [mount] and what follows it, every part encoded as one segment. */
        fun path(
            mount: String,
            tail: List<String>,
        ): String = (listOf("v1", "catalogs", mount) + tail).joinToString("") { "/" + pathSegment(it) }

        /**
         * The caller's query parameters, each name and value re-encoded;
         * empty when there are none. A parameter that has the name of a
         * route value ([ROUTE_VALUE_NAMES], in any letter case, as parameter
         * names are matched) is left out: no relayed route takes one, and
         * the Host reads those values from the path.
         */
        fun query(call: ApplicationCall): String {
            val pairs =
                call.request.queryParameters.entries()
                    .filterNot { it.key.lowercase() in ROUTE_VALUE_NAMES }
                    .flatMap { (name, values) ->
                        values.map { encode(name, QUERY_SAFE) + "=" + encode(it, QUERY_SAFE) }
                    }
            return if (pairs.isEmpty()) "" else "?" + pairs.joinToString("&")
        }

        /** The path segments of the relayed routes: never query parameters on them. */
        private val ROUTE_VALUE_NAMES = setOf("catalog", "namespace", "table")

        /** `,` and `:` stay literal in a query value: lists and timestamps would triple in length otherwise. */
        private const val QUERY_SAFE = ",:"

        private fun encode(
            value: String,
            alsoSafe: String,
        ): String {
            val out = StringBuilder(value.length)
            for (byte in value.toByteArray(Charsets.UTF_8)) {
                val c = (byte.toInt() and 0xff).toChar()
                if (c in 'A'..'Z' || c in 'a'..'z' || c in '0'..'9' || c in "-._~" || c in alsoSafe) {
                    out.append(c)
                } else {
                    out.append('%').append(HEX[(byte.toInt() shr 4) and 0xf]).append(HEX[byte.toInt() and 0xf])
                }
            }
            return out.toString()
        }

        private const val HEX = "0123456789ABCDEF"
    }
}
