package com.posthog.hoglake.auth

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.NamespaceFence
import io.ktor.server.application.ApplicationCall
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * What one request's caller may do with a store the selector handed out for
 * [catalog]. The caller's view of the store (store/BoundCatalogStore.kt) and
 * of each sub-backend (store/BoundBackends.kt) asks here before every
 * operation, with the catalog name and the namespace its handler passed. The
 * first line of each view method is its rule: [open], [read], [write],
 * [closed], or one of the body and id rules below.
 *
 * This is the second layer. The plugin, the namespace gate and the
 * scoped-write checks (ScopedWrites.kt) decide first, on what the request
 * names; this decides again on what the handler gives the store.
 *
 * - Every caller: the store answers only for the catalog it was handed out
 *   for. Another name gets the plugin's 404 for a catalog the token does not
 *   name.
 * - A scoped caller: a namespace must be live, contained, and contained for a
 *   value the token holds with the scope of the operation: read or write, the
 *   lower of `prd` and `cat` ([Caller.mayUseContained]). The route table is
 *   not asked. Any other namespace gets the gate's 404 for a missing
 *   namespace, and a table creation in one gets the 404 of a creation that
 *   does not exist. An operation that names no namespace is refused 403,
 *   unless its method here says it is open.
 *
 * The modes follow [requireCatalogEntitlement]. Under `off` there is no
 * grant ([of] answers null) and the selector hands out the store itself.
 * Under `warn` a refusal is counted, audited and let through, except for a
 * scoped caller. A request adds at most one refusal from here to the counts
 * and the audit.
 *
 * What a check reads is kept for the request: the gate and the handler's own
 * checks read through the view or the selector, so a namespace's containment,
 * the catalog's data_path and a table creation's namespace are each read once.
 *
 * The views are written out method by method, with no `by` delegation. A
 * method added to an interface without a body does not compile until its
 * view is written; one added with a default body compiles, and BoundStoreTest
 * fails until its rule is listed there.
 */
internal class StoreGrant private constructor(
    private val call: ApplicationCall,
    /** The catalog the selector resolved. Null for the catalog listing, which resolves none. */
    private val catalog: String?,
    /** The store itself, for the lookups only. */
    private val store: CatalogStore,
    private val caller: Caller?,
    /** Static-credential backends never forward the caller JWT, so store refusals enforce even in `warn`. */
    private val alwaysEnforce: Boolean = false,
) {
    private val scoped = caller?.takeIf { it.kind == Caller.Kind.SCOPED }
    private val readOnlyOperator = caller?.kind == Caller.Kind.OPERATOR_READ_ONLY
    private val held = ConcurrentHashMap<String, Optional<NamespaceInfo>>()
    private val idNamespaces = ConcurrentHashMap<UUID, String>()

    @Volatile
    private var dataPath: String? = null

    /** An operation on [name] that is open to every caller kind: held to the catalog only. */
    fun open(name: String) {
        if (name != catalog) refuse(unknownCatalog(name), name)
    }

    /**
     * An operation that reads [namespace] of [name]. Returns the name the
     * operation must use: for a scoped caller the STORED name the check
     * authorized, so the store resolves that namespace and no other (a
     * fold-equal twin spelled as the request, created after this lookup,
     * would win the store's own resolution by exact match); for anyone else
     * [namespace] as asked.
     */
    fun read(
        name: String,
        namespace: String,
    ): String = mustHoldInfo(name, namespace, Scope.READ).first

    /** [read] together with the authorized [NamespaceFence] (null for non-scoped callers), in one lookup. */
    fun readWithFence(
        name: String,
        namespace: String,
    ): Pair<String, NamespaceFence?> = mustHoldInfo(name, namespace, Scope.READ)

    /**
     * [read] for a read pinned at [snapshot] or [atTimestamp] (neither is a
     * head read). A pinned read resolves the name again at its pin, where it
     * may name another namespace: an earlier incarnation of the stored name,
     * or a fold-equal namespace that existed only then. For a scoped caller
     * the namespace the pin resolves the stored name to must be the one this
     * check authorized, by id, or the answer is that of a missing namespace.
     */
    fun readAt(
        name: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): String = readAtWithFence(name, namespace, snapshot, atTimestamp).first

    /** [readAt] together with the authorized [NamespaceFence] (null for non-scoped callers), in one lookup. */
    fun readAtWithFence(
        name: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Pair<String, NamespaceFence?> {
        val (stored, fence) = mustHoldInfo(name, namespace, Scope.READ)
        if (scoped == null || (snapshot == null && atTimestamp == null)) return stored to fence
        val authorized = fence?.expectedNamespaceId
        val pinned = scopedLookup { store.namespaceIdAt(name, stored, snapshot, atTimestamp) }
        // The answer of a namespace missing at the pin, whether the pin resolves to none or to another. Not
        // counted as a refusal: the gate already counted this request's one auth outcome, and authorized it.
        // MUTATION: drop this and a pinned read acts on whatever the stored name meant at the pin.
        if (pinned == null || pinned != authorized) {
            throw HoglakeException.NotFound("namespace '$namespace' in catalog '$name'")
        }
        return stored to fence
    }

    /** An operation that changes [namespace] of [name]; it returns the name to use, as [read] does. */
    fun write(
        name: String,
        namespace: String,
    ): String = mustHoldInfo(name, namespace, Scope.WRITE).first

    /** [write] together with the authorized [NamespaceFence] (null for non-scoped callers), in one lookup. */
    fun writeWithFence(
        name: String,
        namespace: String,
    ): Pair<String, NamespaceFence?> = mustHoldInfo(name, namespace, Scope.WRITE)

    /** A write that leaves the scoped caller rule unchanged. */
    fun mutation(
        name: String,
        scopedAllowed: Boolean = false,
    ) {
        if (scopedAllowed) open(name) else closed(name)
        refuseReadOnlyMutation(name)
    }

    /** An operation on [name] that names no namespace, or every one: not for a scoped caller. */
    fun closed(name: String) {
        open(name)
        if (scoped == null) return
        val pattern = call.attributes.getOrNull(RouteMatchKey)?.pattern ?: "?"
        refuse(HoglakeException.Forbidden("a scoped credential cannot use route $pattern on '$name'"), name)
    }

    /**
     * A listing of the catalogs in [visible], or of every catalog when it is
     * null. It names no single catalog, so the rule is the token's: every
     * name must be one the token names, and "every catalog" is a fleet-wide
     * operator's.
     */
    fun catalogs(visible: Set<String>?) {
        val other =
            if (visible == null) {
                "*".takeIf { caller?.fleetWide != true }
            } else {
                visible.firstOrNull { caller?.knowsCatalog(it) != true }
            }
        if (other != null) refuse(unknownCatalog(other), other)
    }

    /**
     * A catalog create's refusal as this caller may read it. An overlap
     * refusal names the other catalog and its data_path only to a caller
     * whose token names that catalog (a fleet-wide operator names every
     * one); a catalog-bound operator is told only that its data_path
     * overlaps another catalog's, as a catalog outside its binding is
     * otherwise a 404. Any other refusal passes through.
     */
    fun createRefusal(refusal: HoglakeException.Validation): HoglakeException.Validation {
        val other = refusal.overlaps ?: return refusal
        if (caller?.knowsCatalog(other) == true) return refusal
        return HoglakeException.Validation(refusal.redacted ?: "data_path overlaps another catalog's")
    }

    /** [items] of [name] as this caller may read them: a scoped caller sees its own namespaces only. */
    fun <T> readable(
        name: String,
        items: List<T>,
        containment: (T) -> NamespaceContainment?,
    ): List<T> {
        val caller = scoped ?: return items
        return items.filter { item ->
            containment(item)?.let { caller.mayUseContained(name, it.field, it.value, it.org, Scope.READ) } == true
        }
    }

    /**
     * The live containment of [namespace], which is what the checks
     * themselves read (auth/NamespaceGate.kt). For a scoped caller it is read
     * once per request, and a namespace the token does not allow for read
     * answers null, as a missing one does.
     */
    fun containment(
        name: String,
        namespace: String,
    ): NamespaceContainment? {
        open(name)
        val caller = scoped ?: return store.liveContainment(name, namespace)
        return readable(caller, name, namespace)?.containment
    }

    /**
     * [containment] with the stored name [namespace] resolved to, which an
     * upload claim's prefix must spell ([claim]). For a scoped caller, null
     * as [containment] answers it.
     */
    fun containedNamespace(
        name: String,
        namespace: String,
    ): NamespaceInfo? {
        open(name)
        val caller = scoped ?: return store.liveContainedNamespace(name, namespace)
        return readable(caller, name, namespace)
    }

    /** What [namespace] resolves to, when [caller] may read it: what [containment] and [containedNamespace] answer. */
    private fun readable(
        caller: Caller,
        name: String,
        namespace: String,
    ): NamespaceInfo? =
        held(name, namespace)?.takeIf { ns ->
            val it = ns.containment
            it != null && caller.mayUseContained(name, it.field, it.value, it.org, Scope.READ)
        }

    /**
     * The namespace contained for `field = value` and its containment. For a
     * scoped caller, null unless the token may read that value, as
     * [containment] answers for a name.
     */
    fun containedFor(
        name: String,
        field: String,
        value: Long,
    ): Pair<String, NamespaceContainment>? {
        open(name)
        val found = store.liveContainedFor(name, field, value) ?: return null
        val caller = scoped ?: return found
        return found.takeIf { caller.mayUseContained(name, field, value, found.second.org, Scope.READ) }
    }

    /** The catalog's data_path, as an operation that read it found it: kept for [claim]. */
    fun dataPath(path: String) {
        dataPath = path
    }

    /**
     * An upload claim under [prefix]: for a scoped caller, a write to the
     * namespace the prefix spells, found as `requireScopedUploadPrefix`
     * (ScopedWrites.kt) finds it and refused in its words when it spells none.
     */
    fun claim(
        name: String,
        prefix: String,
    ): NamespaceFence? {
        open(name)
        refuseReadOnlyMutation(name)
        if (scoped == null) return null
        val path = dataPath ?: store.getCatalog(name).dataPath.also { dataPath = it }
        val namespace =
            scopedClaimNamespace(
                path,
                prefix.trimEnd('/') + "/trino-upload/x",
                named = { containedNamespace(name, it) },
                owner = { field, value -> store.liveContainedFor(name, field, value) },
            )
        return if (namespace == null) {
            refuse(HoglakeException.Forbidden(scopedClaimRefusal(path)), name)
            null
        } else {
            mustHoldInfo(name, namespace, Scope.WRITE).second
        }
    }

    /** An operation that read table creation [id] and found it in [namespace]. The pair is kept for [write]. */
    fun read(
        name: String,
        id: UUID,
        namespace: String,
    ) {
        mustHold(name, namespace, Scope.READ, id)
        found(id, namespace)
    }

    /**
     * An operation that changes table creation [id], which names no namespace
     * itself. For a scoped caller [find] reads the namespace it is in, unless
     * this request already read it; a missing creation answers there as it
     * does for anyone.
     */
    fun write(
        name: String,
        id: UUID,
        find: () -> String,
    ) {
        writeWithFence(name, id, find)
    }

    /** [write] by table-creation [id] together with the authorized [NamespaceFence] (null for non-scoped callers). */
    fun writeWithFence(
        name: String,
        id: UUID,
        find: () -> String,
    ): NamespaceFence? {
        open(name)
        refuseReadOnlyMutation(name)
        if (scoped == null) return null
        return mustHoldInfo(name, idNamespaces.computeIfAbsent(id) { find() }, Scope.WRITE, id).second
    }

    /** Table creation [id] is in [namespace], as the handler's own check read it: kept for [write]. */
    fun found(
        id: UUID,
        namespace: String,
    ) {
        if (scoped != null) idNamespaces[id] = namespace
    }

    /**
     * The namespace rule itself; a no-op for every caller that is not scoped.
     * For table [creation] the answer is that of a creation that does not
     * exist, so neither its existence nor its namespace shows; the audit
     * still names the namespace. Returns the stored name it authorized for a
     * scoped caller, and [namespace] unchanged for anyone else.
     */
    private fun mustHold(
        name: String,
        namespace: String,
        scope: Scope,
        creation: UUID? = null,
    ): String = mustHoldInfo(name, namespace, scope, creation).first

    private fun mustHoldInfo(
        name: String,
        namespace: String,
        scope: Scope,
        creation: UUID? = null,
    ): Pair<String, NamespaceFence?> {
        open(name)
        if (scope != Scope.READ) refuseReadOnlyMutation(name)
        val caller = scoped ?: return namespace to null
        val held = held(name, namespace)
        val mark = held?.containment
        if (mark == null || !caller.mayUseContained(name, mark.field, mark.value, mark.org, scope)) {
            val refusal = HoglakeException.NotFound("namespace '$namespace' in catalog '$name'")
            val missing = creation?.let { HoglakeException.NotFound("table creation operation '$it'") }
            refuse(refusal, name, missing ?: refusal)
        }
        // A scoped caller is always enforced, so a refusal above threw.
        val info = held ?: return namespace to null
        return info.name to NamespaceFence(info.namespaceId, info.containment)
    }

    /**
     * The stored name and containment [namespace] resolves to, read once per
     * request and spelling, for a scoped caller only. A legacy pair is a
     * missing namespace to it ([scopedLookup]).
     */
    private fun held(
        name: String,
        namespace: String,
    ): NamespaceInfo? =
        held.computeIfAbsent(namespace) {
            Optional.ofNullable(scopedLookup { store.liveContainedNamespace(name, it) })
        }.orElse(null)

    private fun refuseReadOnlyMutation(name: String) {
        if (readOnlyOperator) {
            refuse(ReadOnlyOperator.refusal("a read-only operator token cannot change catalog '$name'"), name)
        }
    }

    /**
     * Count [refusal] once for the request and answer [answer], as the
     * store's catalog check does ([requireCatalogEntitlement]). It returns
     * only under `warn`, and never for a scoped caller. The audit names
     * [refused], the catalog the store was asked for.
     */
    private fun refuse(
        refusal: HoglakeException,
        refused: String,
        answer: HoglakeException = refusal,
    ) {
        val service = call.application.attributes[AuthServiceKey]
        val enforced = alwaysEnforce || service.mode.isEnforcing || caller?.requiresEnforcement() == true
        if (!call.attributes.contains(RefusalCountedKey)) {
            call.attributes.put(RefusalCountedKey, Unit)
            val match = call.attributes.getOrNull(RouteMatchKey)
            countRefusal(service, service.clientClass(call), caller, match, refusal, enforced, refused, at = "store")
        }
        if (enforced) throw answer
    }

    companion object {
        /** The grant for a store handed out for [catalog] on this request; null when no caller is resolved. */
        fun of(
            call: ApplicationCall,
            catalog: String?,
            store: CatalogStore,
            alwaysEnforce: Boolean = false,
        ): StoreGrant? {
            val auth = call.hoglakeAuth
            return if (auth is AuthState.Off) {
                null
            } else {
                StoreGrant(call, catalog, store, auth.callerOrNull, alwaysEnforce = alwaysEnforce)
            }
        }
    }
}
