"""Typed exceptions mapped from hoglake ApiError responses."""

from __future__ import annotations


class HoglakeError(Exception):
    """Base error for pyhoglake. Carries the server's ApiError fields."""

    #: Replaying the SAME request can succeed. A retry loop (millpond's,
    #: hedgerow's) backs off and resends the identical payload.
    retryable: bool = False

    #: Replaying cannot succeed, but re-reading the table and building a
    #: NEW request can — the server's `retry: re-prepare`. Declared on
    #: the base so `err.re_prepare` is always answerable rather than an
    #: attribute only some errors carry; the two flags are mutually
    #: exclusive by construction and both false means "the request was
    #: simply wrong".
    re_prepare: bool = False

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.detail = detail

    def __str__(self) -> str:  # pragma: no cover - repr sugar
        base = self.message
        if self.detail:
            base = f"{base}: {self.detail}"
        if self.status_code is not None:
            base = f"{base} (HTTP {self.status_code})"
        return base


class NotFoundError(HoglakeError):
    """404 — the named catalog/namespace/table/view/consumer does not exist."""


class AlreadyExistsError(HoglakeError):
    """409 on a create — an object with that name already exists."""


class CommitConflictError(HoglakeError):
    """409 on commit/alter — concurrent DDL on a touched table.

    Retryable: refresh your read snapshot and retry.
    """

    retryable = True


class ValidationError(HoglakeError):
    """422 — invalid request (bad op, bad stats shape, unknown field ids...)."""


class AmbiguousNameError(ValidationError):
    """422 ``ambiguous_name`` — a name two stored siblings answer, neither
    spelled as requested (``events`` against ``Events`` and ``EVENTS``).

    A server that resolves names after folding ASCII case (capability
    ``case-insensitive-names-v1``) answers this only for a pair that
    predates its uniqueness rule. ``detail`` names both stored spellings,
    and spelling either one exactly always resolves to it.

    A :class:`ValidationError`, so a ladder that treats 422 as "the
    request is wrong, do not retry" (hedgerow's permanent errors) keeps
    doing so. Never a :class:`NotFoundError`: a caller that creates on 404
    must not create a third name here.
    """


class VariantEncodingError(ValidationError):
    """A VARIANT value that cannot be encoded, or storage that does not
    decode — raised client-side, so ``status_code`` is None.

    :attr:`reason` says why in one word (``duplicate_key``,
    ``invalid_unicode``, ``sql_null_in_not_null``, ...; the full list is
    ``pyhoglake.variant.InvalidReason``), :attr:`row` is the row's index in
    the input, and :attr:`path` the place in the value (``$.tags[3]``),
    None where the JSON parser found the fault and the value has no
    position. A path is built from the value's keys or the storage's
    column names, which are data, so it is cut to its first 1024
    characters, ``...`` marking the cut, as names the message quotes are
    to 64. A ValidationError, because the input is what is wrong, as it
    is when the server refuses a request."""

    def __init__(
        self,
        message: str,
        *,
        reason: str,
        column: str | None = None,
        row: int | None = None,
        path: str | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.column = column
        self.row = row
        self.path = path

    def __reduce__(self) -> tuple[object, ...]:
        # Exception pickling replays self.args, the message alone, and
        # ``reason`` is required: rebuild from every attribute instead, so
        # the error crosses a process boundary (a pool encoding groups)
        # and survives copy.copy whole.
        return (
            _variant_encoding_error,
            (self.message, self.reason, self.column, self.row, self.path),
        )


def _variant_encoding_error(
    message: str, reason: str, column: str | None, row: int | None, path: str | None
) -> VariantEncodingError:
    return VariantEncodingError(
        message, reason=reason, column=column, row=row, path=path
    )


class OffsetRegressionError(HoglakeError):
    """409 on consumer-offset commit — offsets are monotonic; the snapshot
    is below the stored offset."""


class ExpiredError(HoglakeError):
    """410 — the requested snapshot range falls below the catalog's expiry
    floor. Reconcile from a full scan rather than silently skipping."""


class ReadSnapshotExpiredError(ExpiredError):
    """410 on a COMMIT — the request's ``read_snapshot`` sank below the
    catalog's expiry floor, so the server cannot evaluate its conflict
    window at all.

    A subclass of :class:`ExpiredError` so existing ``except
    ExpiredError`` keeps working, and separate because the recovery is
    different: a changefeed 410 means "reconcile from a full scan", this
    one means "re-read the table and prepare a new request". The floor
    only ever moves forward, so replaying is futile — hence
    :attr:`re_prepare`."""

    re_prepare = True


class DdlSinceReadSnapshotError(CommitConflictError):
    """409 ``ddl_since_read_snapshot`` — DDL landed on a table this
    commit touches after its ``read_snapshot``.

    THE check-and-set on the table's shape: a partition-spec or schema
    change between the writer's read and its commit arrives here,
    atomically and with zero writes.

    ``retryable = False``, overriding the base: ``read_snapshot`` is part
    of the payload (a prepared request must be replayed byte-identically),
    so the alter will not un-happen and replaying is a livelock. Re-read
    the table and prepare a new request.

    A SUBCLASS of :class:`CommitConflictError` all the same, for the same
    reason :class:`ReadSnapshotExpiredError` subclasses
    :class:`ExpiredError`: callers discriminate with ``isinstance``
    ladders, not by reading these flags. millpond's retry budget does
    exactly that, and its ``CommitConflictError`` arm already recovers
    correctly — it resets its cached table and drops the refused payload,
    so the next attempt re-prepares and succeeds. Making this a sibling
    class instead would have dropped it through to millpond's
    "any other 4xx" arm and turned a working recovery into a hard
    re-raise. What changed is the wire CODE, which a caller can now branch
    on if it wants the finer answer.

    :attr:`tables` names the qualified tables DDL landed on and
    :attr:`read_snapshot` the snapshot that was refused, both off the
    server's structured body rather than parsed out of the message."""

    retryable = False
    re_prepare = True

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
        tables: tuple[str, ...] = (),
        read_snapshot: int | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code, detail=detail)
        self.tables = tables
        self.read_snapshot = read_snapshot


class IncarnationChangedError(HoglakeError):
    """The table resolved by name no longer carries the ``table_uuid``
    the caller expected (drop + recreate under the same name).

    Raised on the append path in two places: by the server — the commit
    ships ``expected_table_uuid`` and a mismatch is 409
    ``table_recreated``, the whole commit refused atomically with zero
    writes — and by the client's cheap pre-flight re-resolve, which
    fast-fails an already-dead incarnation before the parquet upload.

    Never retry blindly: the expected incarnation is gone and its history
    does not carry over, so :attr:`re_prepare` rather than
    :attr:`retryable` — re-resolve the table and decide whether writing
    to the new incarnation is what you meant.

    :attr:`table` names the qualified table when the refusal came from
    the server's structured body."""

    re_prepare = True

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
        table: str | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code, detail=detail)
        self.table = table


class ObjectPrefixViolationError(ValidationError):
    """422 ``object_prefix_violation`` — a commit to a table with an
    object-prefix field (:attr:`~pyhoglake.TableInfo.object_prefix_field`)
    registered a file the layout does not admit: one whose partition value
    names no prefix, one not under its value's
    :func:`pyhoglake.object_prefix.prefix`, or one whose inline stats do
    not prove the value (a deletion vector outside its target's prefix
    too). The whole commit is refused, with zero writes.

    :attr:`re_prepare`, as the server's ``retry: re-prepare`` says:
    replaying the payload cannot succeed; a NEW one, prepared against a
    fresh read of the table, can. ``Table.append``,
    ``prepare_append_tables`` and ``prepare_append_files`` place their
    files under the prefix while the ``TableInfo`` they resolve carries
    the field (see "Object-prefix tables" in the README), so from them
    this refusal means the write's basis predates the option — the table
    was read before ``set_object_prefix_field`` landed, and the files went
    under the table root — and the next call, which re-reads (the
    refusal drops the ``Table``'s cached info), places them. From a
    writer that builds its own keys it means the keys or the stats were
    wrong; re-read and rebuild them with :mod:`pyhoglake.object_prefix`.
    None of the three retries on its own.

    A :class:`ValidationError`, so an existing ``except ValidationError``
    still catches it. :attr:`table` names the qualified table, off the
    server's structured body."""

    re_prepare = True

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
        table: str | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code, detail=detail)
        self.table = table


class MalformedResponseError(HoglakeError):
    """A response body did not match the wire contract: a required field
    was missing, or a field/nested object had the wrong shape.

    Raised client-side by every model's ``from_wire``; the message names
    the model and the offending field. Replaces the leaked
    ``KeyError``/``AttributeError``/``TypeError`` trio the hand-rolled
    parsers used to disagree on (bugs.md #24)."""


class UnsupportedTypeError(HoglakeError, TypeError):
    """An Arrow type with no hoglake column-type mapping."""


class UnsupportedShreddingError(UnsupportedTypeError):
    """A VARIANT ``type_params.shredding`` declaration this version of
    pyhoglake cannot honour: a node type it does not know, or a catalog
    column's declaration (which the server accepted) that its copy of the
    grammar refuses. Either is a newer server's grammar. The encoders fail
    closed rather than write a layout other than the declared one, and the
    readers rather than check storage against a declaration they do not
    know; upgrade pyhoglake."""


class CatalogNotEmptyError(HoglakeError):
    """409 ``catalog_not_empty`` — :meth:`pyhoglake.Catalog.drop` was
    refused because a precondition does not hold.

    :attr:`reason` is the server's wire name for the FIRST failing
    precondition, in the order they are resolved in; ``detail`` names
    every failing one. Each known reason has its own subclass below, so an
    ``except`` ladder can say what to do; a reason this version does not
    know (a newer server) still arrives as this base class with
    :attr:`reason` set, never as a bare :class:`HoglakeError`.

    Neither retryable nor re-prepare: the same drop succeeds only after
    the catalog changes — after the operator drops something, or a
    maintenance loop (retirement, expiry, cleanup) catches up."""

    #: The wire ``reason`` a subclass stands for; ``None`` on the base.
    wire_reason: str | None = None

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
        reason: str | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code, detail=detail)
        self.reason = reason if reason is not None else self.wire_reason


class CatalogHasLiveNamespacesError(CatalogNotEmptyError):
    """``live_namespaces`` — drop the tables and views, then the namespaces."""

    wire_reason = "live_namespaces"


class CatalogTablesPendingRetirementError(CatalogNotEmptyError):
    """``tables_pending_retirement`` — dropped tables still have live file
    rows. Retirement deletes them (and queues their objects) once the
    expiry floor passes the drop; a catalog with no retention never gets
    there."""

    wire_reason = "tables_pending_retirement"


class CatalogFilesPendingExpiryError(CatalogNotEmptyError):
    """``files_pending_expiry`` — ended file rows and their deletion vectors
    remain; expiry purges them once the floor passes their end snapshot."""

    wire_reason = "files_pending_expiry"


class CatalogRemovalsPendingError(CatalogNotEmptyError):
    """``removals_pending`` — the removal queue is not drained; let cleanup
    finish (:meth:`pyhoglake.Catalog.cleanup`)."""

    wire_reason = "removals_pending"


class CatalogHasActiveCompactionClaimsError(CatalogNotEmptyError):
    """``active_compaction_claims`` — a compactor may still be writing an
    output under the data path. Claims expire on their own, within an hour."""

    wire_reason = "active_compaction_claims"


class CatalogHasConsumerOffsetsError(CatalogNotEmptyError):
    """``consumer_offsets`` — a consumer still has a stored position. The
    server has no offset-delete API."""

    wire_reason = "consumer_offsets"


class CatalogHasActiveUploadsError(CatalogNotEmptyError):
    """``active_uploads`` — upload claims in state ``active``: a writer may
    be mid-PUT."""

    wire_reason = "active_uploads"


class CatalogHasAbandonedUploadsError(CatalogNotEmptyError):
    """``abandoned_uploads_unsettled`` — abandoned uploads never offered to
    cleanup, or still inside their claim's expiry window (a late PUT can
    land until then). Schedule them, let cleanup drain, wait out the
    expiry."""

    wire_reason = "abandoned_uploads_unsettled"


class IdlessFilesPresentError(HoglakeError):
    """409 ``idless_files_present`` — an ``add_column`` or ``rename_column``
    refused because the table has a live data file the server's hydrator
    has PROVEN id-less (``missing_field_ids``): its parquet schema carries
    no field ids, so its columns bind by NAME and the new or renamed name
    could adopt another column's values.

    Deliberately NOT a :class:`CommitConflictError`: no concurrent DDL
    happened, and refreshing the read snapshot changes nothing. Neither
    :attr:`retryable` nor :attr:`re_prepare`, and retrying never helps:
    the flag never clears on its own. The SAME alter succeeds only once
    the id-less files — :attr:`detail` (the server's prose) counts them —
    have been rewritten by compaction or retired. A pending or failed
    hydration does NOT raise this (the server trusts a file until its
    footer proves otherwise), so there is no sweep to wait for.

    The right response is to fail loudly: surface the alter's failure to
    whoever can compact or retire the file. Do not retry on a backoff,
    and do not fall back to dropping or skipping the column — the data
    the alter was for has nowhere else to go.
    """


class ReconciliationRequiredError(HoglakeError):
    """409 ``reconciliation_required`` — a changefeed window crosses a TRUNCATE
    or replacement barrier (or holds withheld rows) that this feed cannot
    represent; reconcile before checkpointing.

    Non-retryable: replaying the same window cannot represent this deletion.

    :attr:`barrier_snapshot` is the earliest barrier snapshot in the requested
    window, read from the server's structured ``barrier_snapshot`` field when
    present (``None`` when omitted by an older server or when no single
    barrier snapshot applies).
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        detail: str | None = None,
        barrier_snapshot: int | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code, detail=detail)
        self.barrier_snapshot = barrier_snapshot
