"""Live-server integration tests (skip cleanly when no server is up).

Everything created here is prefixed ``pyhog`` and treats the stack as
disposable: catalog ``pyhog-<runid>`` with data under
``s3://pyhog-itest/<runid>/``.
"""

import json
import struct
import time
import uuid
from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY

from pyhoglake import (
    AlreadyExistsError,
    CatalogHasLiveNamespacesError,
    DroppedCatalog,
    HoglakeClient,
    NotFoundError,
    ObjectPrefixViolationError,
    OffsetRegressionError,
    S3Config,
    ValidationError,
    ops,
    parquet_write_options,
    variant,
    variant_field,
    write_part,
)
from pyhoglake.client import _upload
from pyhoglake.parquet_schema import _schema_elements, _top_level
from pyhoglake.types import columns_to_arrow_schema

pytestmark = pytest.mark.integration

RUN_ID = uuid.uuid4().hex[:8]
BUCKET = "pyhog-itest"


@pytest.fixture(scope="module")
def s3config() -> S3Config:
    return S3Config(
        access_key=S3_ACCESS_KEY,
        secret_key=S3_SECRET_KEY,
        endpoint_override=S3_ENDPOINT,
        region="us-east-1",
        allow_bucket_creation=True,
    )


@pytest.fixture(scope="module")
def client(live_server_url, s3config):
    with HoglakeClient(live_server_url, s3=s3config) as c:
        fs = s3config.filesystem()
        fs.create_dir(BUCKET)  # idempotent; allow_bucket_creation=True
        yield c


@pytest.fixture(scope="module")
def catalog(client):
    return client.create_catalog(f"pyhog-{RUN_ID}", f"s3://{BUCKET}/{RUN_ID}/")


@pytest.fixture(scope="module")
def ns(catalog):
    return catalog.create_namespace("ns1")


def _events_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string()),
            pa.field("score", pa.float64()),
            pa.field("ts", pa.timestamp("us")),
            pa.field("amount", pa.decimal128(10, 2)),
        ]
    )


def _events_data(n: int, start: int = 0) -> pa.Table:
    ids = list(range(start, start + n))
    return pa.table(
        {
            "id": ids,
            "name": [f"name-{i:05d}" if i % 10 else None for i in ids],
            "score": [i / 2 if i % 7 else None for i in ids],
            "ts": [datetime(2026, 1, 1 + i % 28, i % 24, 0, 0) for i in ids],
            "amount": [Decimal(i).quantize(Decimal("0.01")) for i in ids],
        },
        schema=_events_schema(),
    )


# ---------------------------------------------------------------------------


def _info_at_head(catalog, table):
    """``table.info()`` at the catalog's CURRENT HEAD, i.e. with EXACT totals.

    A plain ``info()`` serves ``record_count`` / ``file_count`` /
    ``file_size_bytes`` from the server's maintenance sample and returns
    ``None`` for all three until a published generation covers the table
    (hoglake #232). That is right for the endpoint -- the aggregate it
    replaced was ~10M manifest rows per call on a busy table -- and
    useless to a test asserting what an append just did, where the
    question is "what does the manifest hold RIGHT NOW".

    Naming head puts the read on the time-travel path, which still
    aggregates the manifest, so the numbers are a fact and no sampler has
    to be waited for. It mirrors the server suite's own
    ``tableWithExactTotals``, which exists for the identical reason.

    Do NOT replace this with a POST to the maintenance trigger: the
    sample would have to be refreshed after every append, and a hand
    trigger that loses the sampler's own turn refreshes nothing -- a test
    flaky by construction.
    """
    return table.info(snapshot=catalog.refresh().head_snapshot_id)


def test_catalog_visible_in_listing(client, catalog):
    names = [c.name for c in client.list_catalogs()]
    assert catalog.name in names
    assert client.catalog(catalog.name).data_path == f"s3://{BUCKET}/{RUN_ID}/"


def test_catalog_not_found(client):
    with pytest.raises(NotFoundError):
        client.catalog(f"pyhog-nope-{RUN_ID}")


def test_catalog_drop_refuses_until_empty_then_drops(client):
    # Its own catalog: the module-scoped one is shared by every other test.
    name = f"pyhog-drop-{RUN_ID}"
    data_path = f"s3://{BUCKET}/{RUN_ID}-drop/"
    catalog = client.create_catalog(name, data_path)
    ns = catalog.create_namespace("doomed")
    with pytest.raises(CatalogHasLiveNamespacesError) as refused:
        catalog.drop(author="pyhoglake-live", message="drop a disposable catalog")
    assert refused.value.reason == "live_namespaces"
    assert "doomed" in (refused.value.detail or "")
    assert client.catalog(name).name == name

    ns.drop(author="pyhoglake-live", message="empty the catalog")
    dropped = catalog.drop(author="pyhoglake-live", message="drop a disposable catalog")
    assert dropped == DroppedCatalog(name=name, data_path=data_path)
    with pytest.raises(NotFoundError):
        client.catalog(name)
    assert name not in [c.name for c in client.list_catalogs()]
    with pytest.raises(NotFoundError):
        catalog.drop(author="pyhoglake-live", message="already gone")


def test_namespace_listing_and_lookup(catalog, ns):
    assert "ns1" in catalog.list_namespaces()
    assert catalog.namespace("ns1").name == "ns1"
    with pytest.raises(NotFoundError):
        catalog.namespace(f"ghost-{RUN_ID}")


def test_append_lifecycle_roundtrip(client, catalog, ns, s3config):
    table = ns.create_table("events", _events_schema())
    assert table.table_uuid
    assert [c.name for c in table.columns] == [
        "id",
        "name",
        "score",
        "ts",
        "amount",
    ]

    head_before = catalog.refresh().head_snapshot_id
    data = _events_data(1000)
    res = table.append(
        data,
        author="pyhoglake-itest",
        message="lifecycle append",
        row_group_size=250,
    )
    assert res.snapshot_id > head_before

    # The create handle still reads its DDL snapshot. Select the append
    # receipt to verify the newly published data.
    assert table.files() == []
    assert table.scan_plan() == []
    files = table.files(snapshot=res.snapshot_id)
    assert len(files) == 1
    f = files[0]
    assert f.record_count == 1000
    assert f.stats_state == "provided"
    assert f.file_size_bytes > 0
    assert f.path.startswith(f"s3://{BUCKET}/{RUN_ID}/data/ns1/events/")

    # the parquet actually exists in MinIO and round-trips
    fs = s3config.filesystem()
    key = f.path[len("s3://") :]
    got = pq.read_table(key, filesystem=fs)
    assert got.num_rows == 1000
    # compare against what we appended (align: server-side schema ordering)
    expect = data
    assert got.column("id").to_pylist() == expect.column("id").to_pylist()
    assert got.column("name").to_pylist() == expect.column("name").to_pylist()
    assert got.column("amount").to_pylist() == expect.column("amount").to_pylist()
    # several row groups + embedded field ids
    pf = pq.ParquetFile(pa.BufferReader(fs.open_input_file(key).read()))
    assert pf.metadata.num_row_groups == 4
    field_ids = {c.field_id for c in table.columns}
    for fid in field_ids:
        assert f"field_id={fid}" in str(pf.schema)

    # scan plan: no deletion vectors in an append-only table
    plan = table.scan_plan(snapshot=res.snapshot_id)
    assert len(plan) == 1
    assert plan[0].delete_file is None
    assert plan[0].data_file.path == f.path
    # A handle resolved by name has no DDL pin and reads the current head.
    assert [item.path for item in ns.table(table.name).files()] == [f.path]

    # table info aggregates, at head so they are exact (see _info_at_head)
    info = _info_at_head(catalog, table)
    assert info.record_count == 1000
    assert info.file_count == 1


def test_uuid_column_roundtrip_carries_the_parquet_annotation(
    catalog, ns, s3config, tmp_path
):
    """The uuid wire form, end to end against the live stack.

    hoglake's uuid column is FIXED_LEN_BYTE_ARRAY(16) + the UUID logical
    annotation (docs/iceberg-federation.md), which is what compaction
    and the Trino connector write. pyhoglake wrote it WITHOUT the
    annotation until the writer moved to pa.uuid(), so this reads the
    objects back out of MinIO and asserts the annotation is on them —
    both for the Arrow append path and for a prepared file that still
    carries the bare fixed(16) spelling, which must keep being accepted.
    """
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("event_id", pa.uuid(), nullable=False),
        ]
    )
    table = ns.create_table("uuids", schema)
    by_name = {c.name: c for c in table.columns}
    uuid_column = by_name["event_id"]
    assert uuid_column.type == "uuid"

    values = [uuid.UUID(int=i) for i in range(4)]
    # The caller hands over plain 16-byte storage: the client's own
    # target schema is what adds the annotation.
    appended_result = table.append(
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4], pa.int64()),
                "event_id": pa.array([v.bytes for v in values], pa.binary(16)),
            }
        )
    )
    fs = s3config.filesystem()

    def uuid_leaf(path):
        raw = fs.open_input_file(path[len("s3://") :]).read()
        parquet = pq.ParquetFile(pa.BufferReader(raw))
        leaf = parquet.schema.column(parquet.schema.names.index("event_id"))
        return leaf, parquet

    (appended,) = table.files(snapshot=appended_result.snapshot_id)
    leaf, parquet = uuid_leaf(appended.path)
    assert leaf.physical_type == "FIXED_LEN_BYTE_ARRAY"
    assert leaf.length == 16
    assert leaf.logical_type.type == "UUID"
    assert parquet.read().column("event_id").to_pylist() == values

    # A prepared file in the OLD spelling — bare fixed(16), no
    # annotation, exactly what every file registered before this
    # contract carries — still passes the prepared-file schema check and
    # commits.
    bare = tmp_path / "bare-uuid.parquet"
    bare_schema = pa.schema(
        [
            pa.field(
                "id",
                pa.int64(),
                nullable=False,
                metadata={b"PARQUET:field_id": str(by_name["id"].field_id).encode()},
            ),
            pa.field(
                "event_id",
                pa.binary(16),
                nullable=False,
                metadata={b"PARQUET:field_id": str(uuid_column.field_id).encode()},
            ),
        ]
    )
    pq.write_table(
        pa.table(
            {
                "id": pa.array([5], pa.int64()),
                "event_id": pa.array([uuid.UUID(int=9).bytes], pa.binary(16)),
            }
        ).cast(bare_schema),
        bare,
    )
    request = table.prepare_append_files(
        [(str(bare), None)], idempotency_key=str(uuid.uuid4())
    )
    catalog.commit_prepared(request)
    assert _info_at_head(catalog, table).record_count == 5
    prepared_path = request["appends"][0]["files"][0]["path"]
    leaf, parquet = uuid_leaf(prepared_path)
    # Uploaded byte for byte: prepare never rewrites, so this object
    # keeps the unannotated form its writer chose.
    assert leaf.logical_type.type == "NONE"
    assert parquet.read().column("event_id").to_pylist() == [uuid.UUID(int=9).bytes]


def test_deferred_append_hydrates_with_exact_footer_size(
    catalog, ns, s3config, monkeypatch
):
    """Deferred registration hydrates from the exact Parquet footer length."""
    table = ns.create_table("deferred", _events_schema())
    commit = catalog._commit
    requests = []

    def capture_commit(payload, **kwargs):
        requests.append(payload)
        return commit(payload, **kwargs)

    # Observe the real request: the background hydrator can complete before
    # the first read, so a pending state is not a reliable assertion.
    with monkeypatch.context() as patch:
        patch.setattr(catalog, "_commit", capture_commit)
        result = table.append(_events_data(50), deferred_stats=True)
    assert len(requests) == 1
    (registration,) = requests[0]["appends"][0]["files"]
    assert "column_stats" not in registration
    (f,) = table.files(snapshot=result.snapshot_id)
    assert f.record_count == 50

    # footer_size excludes the 8-byte length and magic suffix.
    fs = s3config.filesystem()
    raw = fs.open_input_file(f.path[len("s3://") :]).read()
    assert raw[-4:] == b"PAR1"
    (meta_len,) = struct.unpack("<I", raw[-8:-4])
    assert f.footer_size == meta_len

    # The live runner enables the hydrator. Allow time for the adversarial
    # suite's pending registrations to drain ahead of this file.
    deadline = time.monotonic() + 180
    while f.stats_state == "pending" and time.monotonic() < deadline:
        time.sleep(0.2)
        (f,) = table.files(snapshot=result.snapshot_id)
    assert f.stats_state == "provided"


def test_prepared_deferred_append_registers_pending_and_hydrates(catalog, ns):
    """``prepare_append_tables(deferred_stats=True)`` + ``commit_prepared``:
    the request carries no ``column_stats``, the server registers the file
    without them, and the hydrator reads its footer. The 40-row file is far
    under the live runner's ``HOGLAKE_HYDRATOR_MIN_FILE_BYTES`` (the 1 MiB
    default), so 'provided' here proves the claim and the footer read
    (field-id verdict included), NOT that stats rows were written; the
    server suite covers both sides of the floor. A 'pending' read is not
    asserted for the reason the append test above gives (the runner's
    hydrator sweeps every second); the server suite's
    PreparedCommitDeferredStatsHydrationIntegrationTest pins the 'pending'
    registration with the hydrator stopped."""
    table = ns.create_table("prepared_deferred", _events_schema())
    request = table.prepare_append_tables(
        [(_events_data(40).cast(columns_to_arrow_schema(table.columns)), None)],
        idempotency_key=str(uuid.uuid4()),
        deferred_stats=True,
    )
    (registration,) = request["appends"][0]["files"]
    assert "column_stats" not in registration
    result = table.commit_prepared(request)
    (f,) = table.files(snapshot=result.snapshot_id)
    assert f.path == registration["path"]
    assert f.record_count == 40
    assert f.stats_state in ("pending", "provided")

    deadline = time.monotonic() + 180
    while f.stats_state == "pending" and time.monotonic() < deadline:
        time.sleep(0.2)
        (f,) = table.files(snapshot=result.snapshot_id)
    assert f.stats_state == "provided"


def _nested_schema() -> pa.Schema:
    """One of every container shape, plus a three-level combination."""
    return pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("tags", pa.list_(pa.string())),
            pa.field("addr", pa.struct([("city", pa.string()), ("zip", pa.int32())])),
            pa.field("props", pa.map_(pa.string(), pa.int64())),
            pa.field(
                "deep",
                pa.struct([("runs", pa.list_(pa.struct([("score", pa.float64())])))]),
            ),
        ]
    )


def test_nested_lifecycle_roundtrip(catalog, ns, s3config):
    """Nested columns end to end against a live server: DDL, an append
    whose parquet the client writes, the catalog's own view of the shape,
    and per-LEAF bounds byte for byte.

    The bounds are the point. They are field-id-keyed and a container has
    none, so what has to come back is exactly the leaf set with exactly
    the encodings a top-level scalar of the same type would carry — a
    struct field's `int` bound is a 4-byte LE int, a map value's `long`
    bound is 8, and a list element's `string` bound is its UTF-8 bytes.
    """
    table = ns.create_table("nested_t", _nested_schema())
    info = table.info()

    # The server assigned ids depth-first and kept Iceberg's synthetic
    # child names; the bounds below are keyed on both.
    by_path = {}

    def walk(col, prefix=""):
        path = f"{prefix}.{col.name}" if prefix else col.name
        by_path[path] = col
        for child in col.children or ():
            walk(child, path)

    for col in info.columns:
        walk(col)
    assert [c.name for c in by_path["tags"].children] == ["element"]
    assert [c.name for c in by_path["props"].children] == ["key", "value"]
    assert by_path["props"].children[0].nullable is False
    assert by_path["deep.runs.element.score"].type == "double"
    # Depth-first ids: a parent is always below its descendants.
    assert by_path["addr"].field_id < by_path["addr.city"].field_id

    data = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "tags": pa.array(
                [["alpha", "mike"], None, ["zulu"], []], pa.list_(pa.string())
            ),
            "addr": pa.array(
                [
                    {"city": "amsterdam", "zip": 99999},
                    None,
                    {"city": "zagreb", "zip": -1},
                    {"city": "berlin", "zip": 10115},
                ],
                pa.struct([("city", pa.string()), ("zip", pa.int32())]),
            ),
            "props": pa.array(
                [[("a", 1_000_000)], [], [("z", -7)], [("m", 0), ("n", 42)]],
                pa.map_(pa.string(), pa.int64()),
            ),
            "deep": pa.array(
                [
                    {"runs": [{"score": 1.5}, {"score": -2.5}]},
                    {"runs": []},
                    None,
                    {"runs": [{"score": 0.0}]},
                ],
                pa.struct([("runs", pa.list_(pa.struct([("score", pa.float64())])))]),
            ),
        }
    )
    result = table.append(data)
    assert result.snapshot_id > 0

    (f,) = table.files(snapshot=result.snapshot_id)
    assert f.record_count == 4
    assert f.stats_state == "provided"  # inline stats, computed per leaf

    # Bounds are read back off the file the CLIENT actually wrote and
    # uploaded — the server exposes no per-file stats endpoint, so this
    # is the honest end-to-end check: the same footer the commit shipped
    # stats from, re-read from object storage.
    stats = {s.field_id: s for s in _leaf_stats(f, info, s3config)}
    leaves = {
        p: c.field_id
        for p, c in by_path.items()
        if c.type not in ("list", "struct", "map")
    }
    assert set(stats) == set(leaves.values()), (
        "stats rows must cover exactly the leaves: a container has no "
        "values, and the server refuses a row addressed to one"
    )

    def bound(path, which):
        return getattr(stats[leaves[path]], which)

    assert bound("id", "lower_bound") == struct.pack("<q", 1)
    assert bound("id", "upper_bound") == struct.pack("<q", 4)
    assert bound("tags.element", "lower_bound") == b"alpha"
    assert bound("tags.element", "upper_bound") == b"zulu"
    assert bound("addr.city", "lower_bound") == b"amsterdam"
    assert bound("addr.city", "upper_bound") == b"zagreb"
    assert bound("addr.zip", "lower_bound") == struct.pack("<i", -1)
    assert bound("addr.zip", "upper_bound") == struct.pack("<i", 99999)
    assert bound("props.key", "lower_bound") == b"a"
    assert bound("props.key", "upper_bound") == b"z"
    assert bound("props.value", "lower_bound") == struct.pack("<q", -7)
    assert bound("props.value", "upper_bound") == struct.pack("<q", 1_000_000)
    assert bound("deep.runs.element.score", "lower_bound") == struct.pack("<d", -2.5)
    assert bound("deep.runs.element.score", "upper_bound") == struct.pack("<d", 1.5)


def _leaf_stats(data_file, info, s3config):
    """Per-leaf stats from the uploaded file's own footer — exactly what
    the commit shipped, re-derived from object storage."""
    import io

    fs = s3config.filesystem()
    raw = fs.open_input_file(data_file.path[len("s3://") :]).read()
    from pyhoglake.stats import extract_column_stats

    return extract_column_stats(pq.read_metadata(io.BytesIO(raw)), info.columns)


def test_changes_correctness(catalog, ns):
    table = ns.create_table("changes_t", _events_schema())
    s0 = catalog.refresh().head_snapshot_id
    s1 = table.append(_events_data(10)).snapshot_id
    s2 = table.append(_events_data(10, start=10)).snapshot_id
    files = table.files(snapshot=s2)
    assert len(files) == 2
    path_by_snapshot = {f.begin_snapshot: f.path for f in files}

    plan = table.changes(s0)  # (s0, head]
    assert plan.table_uuid == table.table_uuid
    assert {f.path for f in plan.files} == set(path_by_snapshot.values())
    assert plan.delete_files == ()

    plan = table.changes(s0, s1)
    assert [f.path for f in plan.files] == [path_by_snapshot[s1]]

    plan = table.changes(s1, s2)
    assert [f.path for f in plan.files] == [path_by_snapshot[s2]]

    plan = table.changes(s2)
    assert plan.files == ()

    # row-id lineage: ranges are adjacent and sized by record_count
    first = min(plan_f.row_id_start for plan_f in files)
    ordered = sorted(files, key=lambda f: f.row_id_start)
    assert ordered[1].row_id_start == ordered[0].row_id_start + 10
    assert first == 0


def test_scan_pages_reassemble_the_scan_plan(catalog, ns):
    table = ns.create_table("paged", _events_schema())
    for start in (0, 10, 20):
        table.append(_events_data(10, start=start))
    head = catalog.refresh().head_snapshot_id
    middle = sorted(table.files(snapshot=head), key=lambda f: f.row_id_start)[1]
    dv = catalog._commit(
        {
            "read_snapshot": head,
            "deletes": [
                {
                    "namespace": "ns1",
                    "table": "paged",
                    "files": [
                        {
                            "data_file_id": middle.data_file_id,
                            "path": f"s3://{BUCKET}/{RUN_ID}/fab/paged-dv.puffin",
                            "delete_count": 3,
                            "file_size_bytes": 10,
                        }
                    ],
                }
            ],
        }
    ).snapshot_id

    pages = list(table.scan_pages(snapshot=dv, page_size=1))
    assert [len(p.files) for p in pages] == [1, 1, 1]
    assert [p.next_page_token is None for p in pages] == [False, False, True]
    assert {(p.snapshot_id, p.table_uuid) for p in pages} == {(dv, table.table_uuid)}
    # The union is the unpaged plan, in row-id order, the vector on its own file's page.
    paged = [f for p in pages for f in p.files]
    assert paged == sorted(
        table.scan_plan(snapshot=dv), key=lambda f: f.data_file.row_id_start
    )
    assert [f.delete_file is not None for f in paged] == [False, True, False]
    assert paged[1].data_file.data_file_id == middle.data_file_id
    assert paged[1].delete_file.delete_count == 3
    assert list(table.scan_files(snapshot=dv, page_size=2)) == paged


def test_scan_pages_filters_partition_and_min_begin_snapshot_with_dvs(catalog, ns):
    table = ns.create_table(
        "paged_filtered",
        pa.schema(
            [
                pa.field("day", pa.string(), nullable=False),
                pa.field("grp", pa.string(), nullable=False),
                pa.field("id", pa.int64(), nullable=False),
            ]
        ),
        partition_fields=[
            ops.NamedPartitionField("day"),
            ops.NamedPartitionField("grp"),
        ],
    )
    s1 = table.append(
        pa.table({"day": ["d1", "d1"], "grp": ["g1", "g2"], "id": [1, 2]})
    ).snapshot_id
    s2 = table.append(
        pa.table({"day": ["d2", "d2"], "grp": ["g1", "g2"], "id": [3, 4]})
    ).snapshot_id
    s3 = table.append(pa.table({"day": ["d2"], "grp": ["g2"], "id": [5]})).snapshot_id

    all_files = table.files(snapshot=s3)
    target = next(
        f
        for f in all_files
        if f.partition_values == ("d2", "g2") and f.begin_snapshot == s2
    )
    dv_snap = catalog._commit(
        {
            "read_snapshot": s3,
            "deletes": [
                {
                    "namespace": "ns1",
                    "table": "paged_filtered",
                    "files": [
                        {
                            "data_file_id": target.data_file_id,
                            "path": f"s3://{BUCKET}/{RUN_ID}/fab/paged-filtered-dv.puffin",
                            "delete_count": 1,
                            "file_size_bytes": 16,
                        }
                    ],
                }
            ],
        }
    ).snapshot_id

    # Partition filter returns only matching files with live DVs across pages.
    part_files = list(
        table.scan_files(
            snapshot=dv_snap,
            page_size=1,
            partition_filter={0: "d2", 1: "g2"},
        )
    )
    assert len(part_files) == 2
    assert {f.data_file.begin_snapshot for f in part_files} == {s2, s3}
    by_snap = {f.data_file.begin_snapshot: f for f in part_files}
    assert by_snap[s2].delete_file is not None
    assert by_snap[s2].delete_file.delete_count == 1
    assert by_snap[s3].delete_file is None

    # min_begin_snapshot inclusive boundary (== s2 included, s1 excluded) with live DVs.
    min_files = list(
        table.scan_files(snapshot=dv_snap, page_size=1, min_begin_snapshot=s2)
    )
    assert len(min_files) == 3
    assert all(f.data_file.begin_snapshot >= s2 for f in min_files)
    assert any(
        f.data_file.data_file_id == target.data_file_id and f.delete_file is not None
        for f in min_files
    )

    # Combined partition_filter + min_begin_snapshot == s3 returns only the s3 file.
    combined = list(
        table.scan_files(
            snapshot=dv_snap,
            page_size=1,
            partition_filter={0: "d2", 1: "g2"},
            min_begin_snapshot=s3,
        )
    )
    assert [f.data_file.begin_snapshot for f in combined] == [s3]
    assert s1 < s2 < s3


def test_variant_declarations_round_trip_through_the_server(ns):
    """What pyhoglake declares, the server stores and returns: a declared
    and an undeclared variant through create_table, a declaration through
    add_column, and an undeclared variant nested in a struct. JSONB keeps
    array order and integers, so the declaration comes back equal."""
    decl = {
        "type": "object",
        "fields": [
            {"name": "$browser", "type": "string"},
            {"name": "price", "type": "decimal8", "precision": 18, "scale": 2},
            {"name": "tags", "type": "array", "element": {"type": "string"}},
        ],
    }
    table = ns.create_table(
        "variant_ddl",
        pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                variant_field("properties", decl),
                variant_field("raw", nullable=False),
                pa.field("r", pa.struct([variant_field("x")])),
            ]
        ),
    )
    by_name = {c.name: c for c in table.columns}
    assert by_name["properties"].type == "variant"
    assert by_name["properties"].type_params == {"shredding": decl}
    assert by_name["raw"].type == "variant" and not by_name["raw"].type_params
    assert by_name["raw"].nullable is False
    assert by_name["r"].children[0].type == "variant"

    info = table.alter(
        [ops.add_column("later", "variant", shredding={"type": "int64"})]
    )
    later = next(c for c in info.columns if c.name == "later")
    assert later.type_params == {"shredding": {"type": "int64"}}
    assert ns.table("variant_ddl").columns[-1].type_params == later.type_params


def test_variant_append_round_trips_through_pyarrow(catalog, ns, s3config):
    """JSON rows appended to a declared and an undeclared variant column
    land as VARIANT files the server registers: the group annotated
    VARIANT(1), no stats for the variant field ids, and the values back
    through pyarrow and to_python."""
    decl = {
        "type": "object",
        "fields": [
            {"name": "$browser", "type": "string"},
            {"name": "price", "type": "decimal8", "precision": 18, "scale": 2},
        ],
    }
    table = ns.create_table(
        "variant_write",
        pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                variant_field("properties", decl),
                variant_field("raw", nullable=False),
            ]
        ),
    )
    props = ['{"$browser": "Chrome", "price": 9.5, "x": [1, null]}', "null", None]
    raw = ["1", '"a"', "18446744073709551616"]
    data = pa.table(
        {
            "id": [1, 2, 3],
            "properties": pa.array(props, pa.string()).cast(pa.json_()),
            "raw": pa.array(raw, pa.string()).cast(pa.json_()),
        },
        schema=columns_to_arrow_schema(table.columns, variant="json"),
    )
    res = table.append(data, compression="zstd", compression_level=3)
    (f,) = table.files(snapshot=res.snapshot_id)
    assert f.record_count == 3
    by_name = {c.name: c for c in table.columns}
    fs = s3config.filesystem()
    body = fs.open_input_file(f.path[len("s3://") :]).read()
    assert f.file_size_bytes == len(body)
    groups = {e.get(4): e for e, _, _ in _top_level(_schema_elements(body))}
    for name in ("properties", "raw"):
        assert groups[name][10] == {16: {1: 1}}
        assert groups[name][9] == by_name[name].field_id
    back = pq.read_table(pa.BufferReader(body))
    assert back.column("id").to_pylist() == [1, 2, 3]
    assert variant.to_python(back.column("properties"), by_name["properties"]) == [
        {"$browser": "Chrome", "price": 9.5, "x": [1, None]},
        variant.VARIANT_NULL,
        None,
    ]
    assert variant.to_python(back.column("raw"), by_name["raw"]) == [
        1,
        "a",
        Decimal(18446744073709551616),
    ]


def test_set_variant_shredding_relays_out_later_files_only(catalog, ns, s3config):
    """``ops.set_variant_shredding`` on a declared column: the server stores
    the new declaration, the file appended before keeps its layout and the
    file appended after is laid out in the new one (each footer checked
    against its own declaration with the writer's layout oracle), both read
    back through ``to_python``; a request prepared under the old
    declaration is refused at commit, and the re-prepare writes the new
    layout."""
    from dataclasses import replace

    from pyhoglake._variant_codec import compile_plan
    from pyhoglake.errors import DdlSinceReadSnapshotError
    from pyhoglake.parquet_schema import variant_layout_fault

    if "mutable-variant-shredding-v1" not in catalog.info.capabilities:
        pytest.skip("the server does not declare mutable-variant-shredding-v1")

    d1 = {
        "type": "object",
        "fields": [
            {"name": "$browser", "type": "string"},
            {"name": "price", "type": "decimal8", "precision": 18, "scale": 2},
        ],
    }
    d2 = {
        "type": "object",
        "fields": [
            {"name": "$browser", "type": "string"},
            {"name": "$os", "type": "string"},
            {"name": "tags", "type": "array", "element": {"type": "string"}},
        ],
    }
    table = ns.create_table(
        "variant_relayout",
        pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                variant_field("properties", d1),
            ]
        ),
    )
    rows = [
        '{"$browser": "Chrome", "$os": "mac", "price": 9.5, "tags": ["a", "b"]}',
        "null",
        None,
    ]
    want = [
        {"$browser": "Chrome", "$os": "mac", "price": 9.5, "tags": ["a", "b"]},
        variant.VARIANT_NULL,
        None,
    ]

    def data(ids):
        return pa.table(
            {
                "id": pa.array(ids, pa.int64()),
                "properties": pa.array(rows, pa.string()).cast(pa.json_()),
            },
            schema=columns_to_arrow_schema(table.columns, variant="json"),
        )

    first = table.append(data([1, 2, 3]), compression="zstd", compression_level=3)
    (f1,) = table.files(snapshot=first.snapshot_id)
    # Prepared under d1, published after the alter: refused, and the
    # uploads of the refused request are never registered.
    stale = table.prepare_append_tables(
        [(data([4, 5, 6]), None)],
        idempotency_key=str(uuid.uuid4()),
        compression="zstd",
        compression_level=3,
    )

    info = table.alter([ops.set_variant_shredding("properties", d2)])
    column = next(c for c in info.columns if c.name == "properties")
    assert column.type_params == {"shredding": d2}
    fresh = ns.table("variant_relayout")
    assert fresh.columns[1].type_params == {"shredding": d2}
    assert fresh.columns[1].field_id == column.field_id
    with pytest.raises(DdlSinceReadSnapshotError):
        table.commit_prepared(stale)
    assert table.files(snapshot=info.snapshot_id) == [f1]

    # Re-applying the declaration the column has is a no-op: no snapshot,
    # and a request prepared before it still commits.
    prepared = table.prepare_append_tables(
        [(data([4, 5, 6]), None)],
        idempotency_key=str(uuid.uuid4()),
        compression="zstd",
        compression_level=3,
    )
    same = table.alter([ops.set_variant_shredding("properties", dict(d2))])
    assert same.snapshot_id == info.snapshot_id
    assert same.read_snapshot_id == info.snapshot_id
    assert ns.table("variant_relayout").columns[1].type_params == {"shredding": d2}
    second = table.commit_prepared(prepared)
    (f2,) = [f for f in table.files(snapshot=second.snapshot_id) if f.path != f1.path]
    assert f2.path == prepared["appends"][0]["files"][0]["path"]

    fs = s3config.filesystem()
    under_d1 = replace(column, type_params={"shredding": d1})
    under_d2 = column
    for f, declared, other in ((f1, under_d1, under_d2), (f2, under_d2, under_d1)):
        body = fs.open_input_file(f.path[len("s3://") :]).read()
        elements = _schema_elements(body)
        (start,) = [i for e, _, i in _top_level(elements) if e.get(4) == "properties"]
        plan = compile_plan(declared.type_params["shredding"])
        assert variant_layout_fault(elements, start, declared, plan) is None, f.path
        # ...and the check tells the layouts apart.
        assert (
            variant_layout_fault(
                elements, start, other, compile_plan(other.type_params["shredding"])
            )
            is not None
        )
        back = pq.read_table(pa.BufferReader(body))
        assert variant.to_python(back.column("properties"), declared) == want

    # Cleared: the next file is unshredded (metadata + value only).
    cleared = table.alter([ops.set_variant_shredding("properties", None)])
    assert cleared.columns[1].type_params is None
    third = table.append(data([7, 8, 9]), compression="zstd", compression_level=3)
    (f3,) = [
        f
        for f in table.files(snapshot=third.snapshot_id)
        if f.path not in (f1.path, f2.path)
    ]
    body = fs.open_input_file(f3.path[len("s3://") :]).read()
    elements = _schema_elements(body)
    (start,) = [i for e, _, i in _top_level(elements) if e.get(4) == "properties"]
    assert (
        variant_layout_fault(elements, start, cleared.columns[1], compile_plan(None))
        is None
    )
    assert (
        variant.to_python(
            pq.read_table(pa.BufferReader(body)).column("properties"),
            cleared.columns[1],
        )
        == want
    )


def test_alter_add_column_then_append(catalog, ns):
    table = ns.create_table(
        "evolving",
        pa.schema([pa.field("id", pa.int64(), nullable=False)]),
    )
    table.append(pa.table({"id": pa.array([1, 2], pa.int64())}))
    info = table.alter([ops.add_column("score", pa.float64())])
    assert [c.name for c in info.columns] == ["id", "score"]
    new_field_id = info.columns[1].field_id
    assert new_field_id > info.columns[0].field_id

    result = table.append(
        pa.table({"id": pa.array([3, 4], pa.int64()), "score": [1.5, None]})
    )
    assert table.snapshot_id == info.snapshot_id
    assert len(table.files()) == 1  # the alter snapshot excludes the later append
    files = table.files(snapshot=result.snapshot_id)
    assert len(files) == 2
    assert _info_at_head(catalog, table).record_count == 4


def test_time_travel(catalog, ns):
    table = ns.create_table("travel", _events_schema())
    s1 = table.append(_events_data(5)).snapshot_id
    time.sleep(1.1)  # separate the snapshot timestamps
    s2 = table.append(_events_data(5, start=5)).snapshot_id

    # snapshot-scoped file listing is the reliable time-travel surface
    files_s1 = table.files(snapshot=s1)
    assert len(files_s1) == 1
    assert sum(f.record_count for f in files_s1) == 5
    files_s2 = table.files(snapshot=s2)
    assert len(files_s2) == 2
    assert sum(f.record_count for f in files_s2) == 10

    assert table.info(snapshot=s1).file_count == 1
    assert table.info(snapshot=s2).file_count == 2
    # s2 IS head here, named explicitly: a bare info() would answer from
    # the maintenance sample instead of the manifest (hoglake #232).
    assert table.info(snapshot=s2).record_count == 10

    t1 = next(s.snapshot_time for s in catalog.snapshots() if s.snapshot_id == s1)
    resolved = catalog.resolve_snapshot(t1)
    assert resolved.snapshot_id == s1
    assert resolved.snapshot_time == t1
    assert table.files(snapshot=resolved.snapshot_id) == table.files(at_timestamp=t1)
    assert table.info(at_timestamp=t1).file_count == 1
    files_t1 = table.files(at_timestamp=t1)
    assert len(files_t1) == 1
    assert sum(f.record_count for f in files_t1) == 5
    # after head -> head
    assert catalog.resolve_snapshot(datetime(2100, 1, 1)).snapshot_id == s2
    assert table.info(at_timestamp=datetime(2100, 1, 1)).file_count == 2


# Regression: getTable?snapshot= once returned HEAD-scoped record_count/
# file_size_bytes alongside snapshot-scoped file_count (fixed by
# aggregateAt: TableInfo aggregates come from files visible at the
# requested snapshot).
#
# That still holds for the SNAPSHOT path, which is what this test reads,
# and it is now the only path it holds for: a head read with no snapshot
# serves its totals from the server's maintenance sample instead
# (hoglake #232), which is why every other assertion in this file names
# head explicitly through _info_at_head.
def test_time_travel_aggregates_are_snapshot_scoped(catalog, ns):
    table = ns.create_table("travel_agg", _events_schema())
    s1 = table.append(_events_data(5)).snapshot_id
    table.append(_events_data(5, start=5))

    info_s1 = table.info(snapshot=s1)
    (f1,) = table.files(snapshot=s1)
    assert info_s1.record_count == 5
    assert info_s1.file_size_bytes == f1.file_size_bytes


def test_offsets_commit_and_regression(catalog, ns):
    table = ns.create_table("offsets_t", _events_schema())
    s1 = table.append(_events_data(3)).snapshot_id
    s2 = table.append(_events_data(3, start=3)).snapshot_id

    consumer = f"pyhog-consumer-{RUN_ID}"
    off = catalog.commit_offset(consumer, table.table_uuid, s2)
    assert off.committed_snapshot == s2
    assert off.consumer_id == consumer

    listed = catalog.offsets(consumer)
    assert [o.committed_snapshot for o in listed] == [s2]

    with pytest.raises(OffsetRegressionError):
        catalog.commit_offset(consumer, table.table_uuid, s1)

    # equal snapshot re-commit is not a regression
    assert (
        catalog.commit_offset(consumer, table.table_uuid, s2).committed_snapshot == s2
    )


def test_snapshots_pagination(catalog):
    all_at_once = list(catalog.snapshots(limit=1000))
    assert len(all_at_once) > 2  # prior tests committed plenty
    paged = list(catalog.snapshots(limit=2))  # forces real has_more pages
    assert [s.snapshot_id for s in paged] == [s.snapshot_id for s in all_at_once]
    ids = [s.snapshot_id for s in paged]
    assert ids == sorted(ids)
    assert len(set(ids)) == len(ids)


def test_views(catalog, ns):
    v = ns.create_view("v_events", "SELECT id, name FROM ns1.events")
    assert v.dialect == "trino"
    assert v.view_uuid

    got = ns.view("v_events")
    assert got.sql == "SELECT id, name FROM ns1.events"

    with pytest.raises(AlreadyExistsError):
        ns.create_view("v_events", "SELECT 1")

    assert "v_events" in [x.name for x in ns.list_views()]
    res = got.drop(author="pyhoglake-tests", message="drop test fixture")
    assert res.snapshot_id > 0
    with pytest.raises(NotFoundError):
        ns.view("v_events")


# -- identifier case (docs/identifier-case.md) -------------------------------
#
# Need a server that resolves names after folding ASCII case. Against one
# that compares names exactly, the first lookup in another spelling is a
# 404 (NotFoundError), which is the failure these show until it ships.


def test_names_resolve_by_fold_and_answer_the_stored_spelling(catalog):
    assert "case-insensitive-names-v1" in catalog.info.capabilities
    catalog.create_namespace("CaseNs").create_table(
        "Events",
        pa.schema([pa.field("UserId", pa.int64()), pa.field("Kind", pa.string())]),
    )

    # Another spelling finds each object, and the handle carries the
    # stored names that every later URL, commit and path is built from.
    ns = catalog.namespace("casens")
    assert ns.name == "CaseNs"
    table = ns.table("EVENTS")
    assert (table.namespace, table.name) == ("CaseNs", "Events")
    assert [c.name for c in table.columns] == ["UserId", "Kind"]

    table.append(pa.table({"UserId": [1, 2], "Kind": ["a", "b"]}))
    (data_file,) = table.files()
    assert f"/{RUN_ID}/data/CaseNs/Events/" in data_file.path
    assert _info_at_head(catalog, table).record_count == 2

    # Arrow columns still match exactly; the refusal names the pair.
    with pytest.raises(ValidationError, match="'userid' for table column 'UserId'"):
        table.append(pa.table({"userid": [3], "Kind": ["c"]}))

    ns.create_view("Daily", "SELECT 1")
    assert catalog.namespace("CASENS").view("daily").name == "Daily"

    # A destructive request through another spelling reaches the same
    # object (the design's "Resolution").
    catalog.namespace("CASENS").table("events").drop(
        author="pyhoglake-tests", message="drop test fixture"
    )
    with pytest.raises(NotFoundError):
        ns.table("Events")


def test_a_fold_equal_name_is_refused_by_default(catalog):
    # HOGLAKE_REFUSE_COLLIDING_NAMES is on by default, and the live stack
    # does not set it, so this is the end-to-end check of that default: a
    # name that differs from a live sibling only by case is refused with
    # the 409 an exact duplicate gets, naming the stored spelling, and the
    # name keeps resolving to the table that holds it. A legacy pair, and
    # the 422 `ambiguous_name` it answers, are covered with the flag off
    # by the server's suite and by test_client.py's mapping test.
    ns = catalog.create_namespace("PairNs")
    schema = pa.schema([pa.field("x", pa.int64())])
    ns.create_table("Dup", schema)

    with pytest.raises(AlreadyExistsError) as err:
        ns.create_table("DUP", schema)
    assert err.value.status_code == 409
    assert "'Dup'" in (err.value.detail or "")

    with pytest.raises(AlreadyExistsError) as err:
        ns.create_view("dup", "SELECT 1")
    assert "'Dup'" in (err.value.detail or "")

    with pytest.raises(AlreadyExistsError):
        catalog.create_namespace("PAIRNS")

    assert ns.table("dup").name == "Dup"
    assert ns.table("DUP").name == "Dup"
    assert [t.name for t in ns.list_tables() if t.name.lower() == "dup"] == ["Dup"]


def test_expire_and_cleanup(client):
    # a dedicated catalog so retention fiddling can't disturb other tests
    cat = client.create_catalog(f"pyhog-{RUN_ID}-exp", f"s3://{BUCKET}/{RUN_ID}-exp/")
    ns = cat.create_namespace("ns1")
    table = ns.create_table("t", _events_schema())
    table.append(_events_data(3))
    table.append(_events_data(3, start=3))

    opts = cat.set_retention(1, author="pyhoglake-tests", message="exercise expiry")
    assert opts.snapshot_retention_seconds == 1
    earliest_before = opts.earliest_snapshot_id

    time.sleep(2)
    table.append(_events_data(3, start=6))  # head stays unexpirable

    res = cat.expire()
    assert res.new_earliest_snapshot_id > earliest_before
    assert res.snapshots_expired > 0
    assert cat.options().earliest_snapshot_id == res.new_earliest_snapshot_id

    cleanup = cat.cleanup()
    assert cleanup.still_referenced == 0
    assert cleanup.removed >= 0 and cleanup.missing >= 0


def _part_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("team_id", pa.int64(), nullable=False),
            pa.field("ts", pa.timestamp("us")),
            pa.field("val", pa.string()),
        ]
    )


def _part_batch(rows_per: dict[tuple[int, int], int]) -> pa.Table:
    """Rows per (team_id, month-1..12) partition, interleaved by round."""
    teams, tss, vals = [], [], []
    remaining = dict(rows_per)
    i = 0
    while any(v > 0 for v in remaining.values()):
        for (team, month_no), left in remaining.items():
            if left > 0:
                teams.append(team)
                tss.append(datetime(2026, month_no, 1 + i % 27, i % 24, 0, 0))
                vals.append(f"v-{team}-{month_no}-{i}")
                remaining[(team, month_no)] = left - 1
                i += 1
    return pa.table({"team_id": teams, "ts": tss, "val": vals}, schema=_part_schema())


def _month_str(month_no: int) -> str:
    return str((2026 - 1970) * 12 + (month_no - 1))


def test_partitioned_append_fanout(catalog, ns):
    """Coarse layout — months per team_id: identity(team_id) x month(ts).
    One append spanning 3 months x 2 teams fans out to 6 files in ONE
    commit; the server's scan plan carries each file's partition values."""
    table = ns.create_table("part_events", _part_schema())
    fid = {c.name: c.field_id for c in table.columns}
    table.alter(
        [
            ops.set_partition_spec(
                [
                    ops.partition_field(fid["team_id"], "identity"),
                    ops.partition_field(fid["ts"], "month"),
                ]
            )
        ]
    )

    counts = {
        (101, 1): 1,
        (101, 2): 2,
        (101, 3): 3,
        (202, 1): 4,
        (202, 2): 5,
        (202, 3): 6,
    }
    total = sum(counts.values())  # 21
    expected = {(str(team), _month_str(m)): n for (team, m), n in counts.items()}

    head_before = catalog.refresh().head_snapshot_id
    res = table.append(_part_batch(counts), author="pyhoglake-itest")
    assert res.snapshot_id == head_before + 1  # ONE commit for all 6 files

    # the result exposes the computed tuples with per-file row counts
    assert {f.partition_values: f.record_count for f in res.files} == expected
    assert sum(f.record_count for f in res.files) == total

    files = table.files(snapshot=res.snapshot_id)
    assert len(files) == 6
    assert all(f.begin_snapshot == res.snapshot_id for f in files)
    assert all(f.spec_id is not None for f in files)
    # server-side partition values match what the client computed
    assert {f.partition_values: f.record_count for f in files} == expected
    assert sum(f.record_count for f in files) == total

    plan = table.scan_plan(snapshot=res.snapshot_id)
    assert {
        sf.data_file.partition_values: sf.data_file.record_count for sf in plan
    } == expected

    # row-id ranges: contiguous per file, tiling [0, total)
    ordered = sorted(files, key=lambda f: f.row_id_start)
    next_start = 0
    for f in ordered:
        assert f.row_id_start == next_start
        next_start += f.record_count
    assert next_start == total

    assert _info_at_head(catalog, table).record_count == total


def test_create_table_with_initial_partition_and_sort_fields(catalog, ns):
    """One request installs columns, partition spec and sort order: the
    read-back carries both, resolved against the ids the server assigned
    (depth-first from 1), and the race loser gets AlreadyExistsError."""
    assert "atomic-partitioned-table-creation-v1" in catalog.info.capabilities
    table = ns.create_table(
        "part_sorted_events",
        _part_schema(),
        partition_fields=[
            ops.NamedPartitionField("team_id"),
            ops.NamedPartitionField("ts", "day"),
        ],
        sort_fields=[ops.NamedSortField("ts")],
    )
    info = table.info()
    fid = {c.name: c.field_id for c in info.columns}
    assert info.partition_spec is not None and info.sort_spec is not None
    assert [(f.source_field_id, f.transform) for f in info.partition_spec.fields] == [
        (fid["team_id"], "identity"),
        (fid["ts"], "day"),
    ]
    assert [
        (f.source_field_id, f.direction, f.null_order) for f in info.sort_spec.fields
    ] == [(fid["ts"], "asc", "nulls_last")]
    with pytest.raises(AlreadyExistsError):
        ns.create_table(
            "part_sorted_events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("team_id")],
        )


def _needs_object_prefix(catalog):
    """Skip, not fail, on a server too old for the layout: the tests below
    are about pyhoglake's placement against a server that enforces it."""
    if "object-prefix-layout-v1" not in catalog.info.capabilities:
        pytest.skip("the server does not declare object-prefix-layout-v1")


def _compact_until_quiet(catalog, rounds=5):
    for _ in range(rounds):
        result = catalog._client._request(
            "POST", catalog._path("/maintenance/compact"), params={"batch": 10}
        )
        if result["groups_compacted"] == 0:
            break


def _file_stats(catalog, table, data_file_id, snapshot):
    """GET .../files/{id}/stats: the server's stored rows, bounds decoded."""
    return catalog._client._request(
        "GET",
        table._path(f"/files/{data_file_id}/stats"),
        params={"snapshot": snapshot},
    )


def _prefixed_batch(table, rows_per: dict[tuple[int, int], int]) -> pa.Table:
    """``_part_batch`` with a variant ``props`` column, in the table's write
    schema (``pa.json_()`` for the variant)."""
    plain = _part_batch(rows_per)
    props = [
        json.dumps({"team": team, "i": i, "tags": ["a", None]})
        for i, team in enumerate(plain.column("team_id").to_pylist())
    ]
    return pa.table(
        {
            "team_id": plain.column("team_id"),
            "ts": plain.column("ts"),
            "val": plain.column("val"),
            "props": pa.array(props, pa.string()).cast(pa.json_()),
        },
        schema=columns_to_arrow_schema(table.columns, variant="json"),
    )


def test_object_prefix_table_places_files_the_server_accepts(catalog, ns, s3config):
    """An object-prefix table (``identity(team_id), month(ts)``, then
    ``set_object_prefix_field``): ``append`` and ``prepare_append_tables`` +
    ``commit_prepared`` over several teams and months commit, every object
    sits under ``team_id=<v>/``, a deferred file is ``provided`` at commit
    (the prefix field's stats alone, not ``pending`` for the hydrator), and
    a variant column in the same table round-trips."""
    _needs_object_prefix(catalog)
    table = ns.create_table(
        "prefixed_events",
        pa.schema(
            [
                pa.field("team_id", pa.int64(), nullable=False),
                pa.field("ts", pa.timestamp("us")),
                pa.field("val", pa.string()),
                variant_field("props"),
            ]
        ),
        partition_fields=[
            ops.NamedPartitionField("team_id"),
            ops.NamedPartitionField("ts", "month"),
        ],
        sort_fields=[ops.NamedSortField("ts")],
    )
    info = table.alter([ops.set_object_prefix_field("team_id")])
    assert info.object_prefix_field == "team_id"
    assert ns.table("prefixed_events").info().object_prefix_field == "team_id"
    fid = {c.name: c.field_id for c in table.columns}
    root = f"s3://{BUCKET}/{RUN_ID}/data/ns1/prefixed_events/"

    def expected(counts):
        return {(str(team), _month_str(m)): n for (team, m), n in counts.items()}

    # append: full stats, one commit, every file under its team's prefix
    counts = {(101, 1): 2, (101, 2): 3, (202, 1): 4, (303, 3): 1}
    res = table.append(
        _prefixed_batch(table, counts), compression="zstd", compression_level=3
    )
    files = table.files(snapshot=res.snapshot_id)
    assert {f.partition_values: f.record_count for f in files} == expected(counts)
    for f in files:
        assert f.path.startswith(f"{root}team_id={f.partition_values[0]}/")
        assert f.stats_state == "provided"

    # append with deferred stats: provided at commit, not pending
    deferred = {(101, 3): 2, (404, 1): 1}
    res = table.append(_prefixed_batch(table, deferred), deferred_stats=True)
    new = [
        f
        for f in table.files(snapshot=res.snapshot_id)
        if f.begin_snapshot == res.snapshot_id
    ]
    assert {f.partition_values: f.record_count for f in new} == expected(deferred)
    assert all(f.stats_state == "provided" for f in new)
    assert all(
        f.path.startswith(f"{root}team_id={f.partition_values[0]}/") for f in new
    )

    # prepared, deferred: the request carries the prefix field's stats alone,
    # under <prefix><key>/, and the commit lands them provided
    prepared = {(202, 2): 3, (303, 1): 2, (505, 2): 1}
    groups = [
        (_prefixed_batch(table, {(team, m): n}), (str(team), _month_str(m)))
        for (team, m), n in prepared.items()
    ]
    key = str(uuid.uuid4())
    request = table.prepare_append_tables(
        groups,
        idempotency_key=key,
        deferred_stats=True,
        compression="zstd",
        compression_level=3,
    )
    for reg in request["appends"][0]["files"]:
        assert [s["field_id"] for s in reg["column_stats"]] == [fid["team_id"]]
        assert reg["path"].startswith(
            f"{root}team_id={reg['partition_values'][0]}/{key}/"
        )
    result = table.commit_prepared(request)
    new = [
        f
        for f in table.files(snapshot=result.snapshot_id)
        if f.begin_snapshot == result.snapshot_id
    ]
    assert {f.partition_values: f.record_count for f in new} == expected(prepared)
    assert all(f.stats_state == "provided" for f in new)
    assert {f.path for f in new} == {r["path"] for r in request["appends"][0]["files"]}

    # every live object is under a team prefix, and the variant round-trips
    fs = s3config.filesystem()
    by_name = {c.name: c for c in table.columns}
    for f in table.files(snapshot=result.snapshot_id):
        team = int(f.partition_values[0])
        assert f.path.startswith(f"{root}team_id={team}/")
        back = pq.read_table(
            pa.BufferReader(fs.open_input_file(f.path[len("s3://") :]).read())
        )
        assert set(back.column("team_id").to_pylist()) == {team}
        for value in variant.to_python(back.column("props"), by_name["props"]):
            assert value["team"] == team and value["tags"] == ["a", None]
    total = sum(counts.values()) + sum(deferred.values()) + sum(prepared.values())
    assert _info_at_head(catalog, table).record_count == total


def test_object_prefix_table_refuses_a_file_under_the_table_root(catalog, ns, s3config):
    """Negative control for the placement: the same file pyhoglake would
    write, registered by hand under the table root (where every writer
    put its files before), is refused by the server with 422
    object_prefix_violation naming the prefix it belongs under. This is
    the refusal pyhoglake's placement exists to avoid."""
    _needs_object_prefix(catalog)
    table = ns.create_table(
        "prefixed_negative",
        _part_schema(),
        partition_fields=[
            ops.NamedPartitionField("team_id"),
            ops.NamedPartitionField("ts", "month"),
        ],
    )
    table.alter([ops.set_object_prefix_field("team_id")])
    info = table.info()
    rows = _part_batch({(7, 1): 3})
    # The writer core wants the destination's schema, field ids included.
    with_ids = pa.Table.from_arrays(
        [rows.column(c.name) for c in info.columns],
        schema=columns_to_arrow_schema(info.columns),
    )
    part = write_part(
        with_ids, info.columns, write_options=parquet_write_options(None, None)
    )
    root = f"s3://{BUCKET}/{RUN_ID}/data/ns1/prefixed_negative/"
    uri = f"{root}{uuid.uuid4()}.parquet"
    registration = part.registration(
        uri, info.columns, stats=True, partition_values=("7", _month_str(1))
    )
    _upload(s3config.filesystem(), uri, part.body)
    with pytest.raises(ObjectPrefixViolationError) as ei:
        catalog._commit(
            {
                "appends": [
                    {
                        "namespace": "ns1",
                        "table": "prefixed_negative",
                        "files": [registration],
                    }
                ],
                "read_snapshot": info.read_snapshot_id,
            },
            table=table,
        )
    assert ei.value.status_code == 422
    assert ei.value.re_prepare and not ei.value.retryable
    assert "team_id=7/" in (ei.value.detail or "")
    assert table.files(snapshot=catalog.refresh().head_snapshot_id) == []
    # The placing writer, same rows, same table: accepted.
    result = table.append(rows)
    (placed,) = table.files(snapshot=result.snapshot_id)
    assert placed.path.startswith(f"{root}team_id=7/")


def test_compaction_restores_full_stats_to_prefix_only_files(catalog, ns):
    """D4's other half: small deferred files on an object-prefix table are
    registered with the prefix field's stats alone. Compaction (the
    server's, HOGLAKE_COMPACTION_* as ci/live-python.sh runs it) takes
    them as inputs, writes its output under the same prefix, registers it
    provided, and the output carries stats for the other columns — ts
    bounds included — which the inputs never had."""
    _needs_object_prefix(catalog)
    table = ns.create_table(
        "prefixed_compact",
        _part_schema(),
        partition_fields=[
            ops.NamedPartitionField("team_id"),
            ops.NamedPartitionField("ts", "month"),
        ],
    )
    table.alter([ops.set_object_prefix_field("team_id")])
    fid = {c.name: c.field_id for c in table.columns}
    root = f"s3://{BUCKET}/{RUN_ID}/data/ns1/prefixed_compact/"
    # Eight files per partition, over HOGLAKE_COMPACTION_MIN_INPUT_FILES=5
    # (default), each under the 1 MiB threshold: prefix-only stats.
    inputs: set[str] = set()
    for _ in range(8):
        appended = table.append(
            _part_batch({(7, 1): 3, (8, 1): 2}), deferred_stats=True
        )
        inputs |= {f.path for f in appended.files}
    files = table.files(snapshot=appended.snapshot_id)
    assert len(files) == 16
    for f in files:
        assert f.stats_state == "provided"
        assert f.path.startswith(f"{root}team_id={f.partition_values[0]}/")
        stats = _file_stats(catalog, table, f.data_file_id, appended.snapshot_id)
        assert [c["field_id"] for c in stats["columns"]] == [fid["team_id"]]

    _compact_until_quiet(catalog)

    head = catalog.refresh().head_snapshot_id
    after = table.files(snapshot=head)
    assert not inputs & {f.path for f in after}
    assert len(after) < 16
    assert sum(f.record_count for f in after) == 8 * 5
    for f in after:
        team = f.partition_values[0]
        assert f.path.startswith(f"{root}team_id={team}/")
        assert f.stats_state == "provided"
        stats = _file_stats(catalog, table, f.data_file_id, head)
        by_id = {c["field_id"]: c for c in stats["columns"]}
        assert set(by_id) == {fid["team_id"], fid["ts"], fid["val"]}
        ts = by_id[fid["ts"]]
        assert ts["lower_bound"] is not None and ts["upper_bound"] is not None
        assert ts["lower_bound"] <= ts["upper_bound"]
        prefix = by_id[fid["team_id"]]
        assert prefix["lower_bound"] == prefix["upper_bound"]
        assert str(prefix["lower_bound"]) == team


def test_partitioned_compaction_groups_within_partition(catalog, ns):
    """Compaction (metadata-planned server-side: same spec + identical
    partition_values and size tier) must merge only within a partition.
    Eight uniform appends reach the default T=8 quota; incomplete
    suffixes and intermediate-tier outputs need not collapse to one file."""
    table = ns.create_table("part_compact", _part_schema())
    fid = {c.name: c.field_id for c in table.columns}
    table.alter(
        [
            ops.set_partition_spec(
                [
                    ops.partition_field(fid["team_id"], "identity"),
                    ops.partition_field(fid["ts"], "month"),
                ]
            )
        ]
    )
    counts = {(7, 1): 3, (8, 1): 3}
    # Comfortably over the server's default
    # HOGLAKE_COMPACTION_MIN_INPUT_FILES=5, so each partition's files
    # are a group the planner will take.
    for _ in range(8):
        appended = table.append(_part_batch(counts))
    assert sum(f.record_count for f in table.files(snapshot=appended.snapshot_id)) == 48

    for _ in range(5):
        result = catalog._client._request(
            "POST", catalog._path("/maintenance/compact"), params={"batch": 10}
        )
        if result["groups_compacted"] == 0:
            break

    files = table.files(snapshot=catalog.refresh().head_snapshot_id)
    by_values: dict[tuple[str | None, ...], list] = {}
    for f in files:
        by_values.setdefault(f.partition_values, []).append(f)
    # A background sweep may win a race with the manual trigger. Assert
    # the durable result, including file reduction, rather than skipping.
    assert set(by_values) == {("7", _month_str(1)), ("8", _month_str(1))}
    for group in by_values.values():
        assert len(group) < 8
        assert sum(f.record_count for f in group) == 24


# Every codec `parquet_write_options` allows, twice, so one compaction
# group has to decode all of them. Eight files, over the server's default
# HOGLAKE_COMPACTION_MIN_INPUT_FILES=5.
_ALLOWED_CODECS = [("zstd", 3), ("zstd", 9), ("snappy", None), ("none", None)] * 2


def test_compaction_decodes_every_allowed_client_codec(catalog, ns):
    """The client allow-list must be a subset of what the server's
    compactor can decode: a file it cannot read fails its group on every
    sweep and strands the files packed with it (brotli did exactly that).
    Compaction replacing every input proves each codec was read."""
    table = ns.create_table("codec_compact", _events_schema())
    inputs: set[str] = set()
    for index, (codec, level) in enumerate(_ALLOWED_CODECS):
        result = table.append(
            _events_data(10, start=index * 10),
            compression=codec,
            compression_level=level,
        )
        inputs |= {f.path for f in result.files}
    assert len(inputs) == len(_ALLOWED_CODECS)

    for _ in range(5):
        result = catalog._client._request(
            "POST", catalog._path("/maintenance/compact"), params={"batch": 10}
        )
        if result["groups_compacted"] == 0:
            break

    files = table.files(snapshot=catalog.refresh().head_snapshot_id)
    # A background sweep may win the race with the manual trigger; the
    # durable result is the same either way.
    assert not inputs & {f.path for f in files}
    assert sum(f.record_count for f in files) == 10 * len(_ALLOWED_CODECS)


def test_compaction_copies_a_declared_variant_table(catalog, ns, s3config):
    """With HOGLAKE_COMPACTION_VARIANT on (ci/live-python.sh sets it), the
    files ``Table.append`` writes into a declared variant column compact,
    and every row reads back as the same Python value: declared keys
    missing, values of the wrong type, a Variant null beside an SQL NULL,
    and rows that are not objects. A dev server started without the flag
    fails this test, since nothing compacts; set it there by hand."""
    decl = {
        "type": "object",
        "fields": [
            {"name": n, "type": "string"}
            for n in ("$session_id", "$current_url", "$browser", "$os", "$device_id")
        ],
    }
    table = ns.create_table(
        "variant_compact",
        pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                variant_field("properties", decl),
            ]
        ),
    )
    rows = [
        '{"$session_id": "s", "$browser": "Chrome", "$os": "Mac", "extra": [1, null]}',
        '{"$browser": 5, "$os": {"v": 1}}',
        '{"$current_url": "https://ex.am/ple?q=1"}',
        "{}",
        "null",
        None,
        '"text"',
        "[1, 2]",
    ]
    column = {c.name: c for c in table.columns}["properties"]
    schema = columns_to_arrow_schema(table.columns, variant="json")
    inputs: set[str] = set()
    # Six appends, over the server's default HOGLAKE_COMPACTION_MIN_INPUT_FILES=5.
    for index in range(6):
        ids = list(range(index * len(rows), (index + 1) * len(rows)))
        texts = rows[index:] + rows[:index]
        data = pa.table(
            {"id": ids, "properties": pa.array(texts, pa.string()).cast(pa.json_())},
            schema=schema,
        )
        inputs |= {f.path for f in table.append(data).files}

    def values() -> dict[int, object]:
        fs = s3config.filesystem()
        out: dict[int, object] = {}
        for f in table.files(snapshot=catalog.refresh().head_snapshot_id):
            body = fs.open_input_file(f.path[len("s3://") :]).read()
            back = pq.read_table(pa.BufferReader(body))
            props = variant.to_python(back.column("properties"), column)
            out.update(zip(back.column("id").to_pylist(), props, strict=True))
        return out

    before = values()
    assert len(before) == 6 * len(rows)
    for _ in range(5):
        result = catalog._client._request(
            "POST", catalog._path("/maintenance/compact"), params={"batch": 10}
        )
        if result["groups_compacted"] == 0:
            break

    files = table.files(snapshot=catalog.refresh().head_snapshot_id)
    assert not inputs & {f.path for f in files}
    assert len(files) < len(inputs)
    assert values() == before


def test_compaction_after_set_variant_shredding_compacts_each_layout_apart(
    catalog, ns, s3config
):
    """Writer, alter, writer, compaction: files ``Table.append`` wrote under
    one declaration (D1), ``ops.set_variant_shredding`` to D2, more files
    under D2 into the same partition, then the server's sweeps
    (HOGLAKE_COMPACTION_VARIANT on, as ci/live-python.sh sets it). The
    sweeps compact D1's files among themselves into D1 and D2's into D2,
    refuse nothing, and every row reads back as before; an equal
    re-declaration before the sweeps mints no snapshot."""
    from dataclasses import replace

    from pyhoglake._variant_codec import compile_plan
    from pyhoglake.parquet_schema import variant_layout_fault

    if "mutable-variant-shredding-v1" not in catalog.info.capabilities:
        pytest.skip("the server does not declare mutable-variant-shredding-v1")

    d1 = {
        "type": "object",
        "fields": [
            {"name": "$browser", "type": "string"},
            {"name": "$os", "type": "string"},
        ],
    }
    d2 = {
        "type": "object",
        "fields": [
            {"name": "$browser", "type": "string"},
            {"name": "price", "type": "decimal8", "precision": 18, "scale": 2},
            {"name": "tags", "type": "array", "element": {"type": "string"}},
        ],
    }
    table = ns.create_table(
        "variant_relayout_compact",
        pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                variant_field("properties", d1),
            ]
        ),
    )
    rows = [
        '{"$browser": "Chrome", "$os": "mac", "price": 9.5, "tags": ["a", "b"]}',
        '{"$browser": 5, "$os": {"v": 1}, "price": "free"}',
        '{"tags": [1, null], "extra": {"deep": [true]}}',
        "{}",
        "null",
        None,
        '"text"',
        "[1, 2]",
    ]
    schema = columns_to_arrow_schema(table.columns, variant="json")
    # Over the server's default HOGLAKE_COMPACTION_MIN_INPUT_FILES=5 for
    # EACH layout, so both have the files for a rewrite.
    per_layout = 6

    def append(index: int) -> tuple[str, set[int]]:
        ids = list(range(index * len(rows), (index + 1) * len(rows)))
        texts = rows[index % len(rows) :] + rows[: index % len(rows)]
        data = pa.table(
            {"id": ids, "properties": pa.array(texts, pa.string()).cast(pa.json_())},
            schema=schema,
        )
        (f,) = table.append(data).files
        return f.path, set(ids)

    d1_inputs = dict(append(i) for i in range(per_layout))
    d1_ids = set().union(*d1_inputs.values())

    info = table.alter([ops.set_variant_shredding("properties", d2)])
    column = next(c for c in info.columns if c.name == "properties")
    assert column.type_params == {"shredding": d2}
    d2_inputs = dict(append(i) for i in range(per_layout, 2 * per_layout))
    d2_ids = set().union(*d2_inputs.values())
    inputs = {**d1_inputs, **d2_inputs}
    assert len(inputs) == 2 * per_layout

    # An equal re-declaration, before the sweeps: no snapshot.
    head = catalog.refresh().head_snapshot_id
    same = table.alter([ops.set_variant_shredding("properties", dict(d2))])
    assert same.snapshot_id == head
    assert catalog.refresh().head_snapshot_id == head

    under = {
        "d1": (replace(column, type_params={"shredding": d1}), compile_plan(d1)),
        "d2": (column, compile_plan(d2)),
    }
    fs = s3config.filesystem()

    def layout_of(body: bytes) -> str:
        elements = _schema_elements(body)
        (start,) = [i for e, _, i in _top_level(elements) if e.get(4) == "properties"]
        held = [
            name
            for name, (col, plan) in under.items()
            if variant_layout_fault(elements, start, col, plan) is None
        ]
        assert len(held) == 1, held
        return held[0]

    def read_all() -> tuple[dict[int, object], dict[str, tuple[str, set[int]]]]:
        """Every row's value by id, and each live file's layout and ids."""
        values: dict[int, object] = {}
        files: dict[str, tuple[str, set[int]]] = {}
        for f in table.files(snapshot=catalog.refresh().head_snapshot_id):
            body = fs.open_input_file(f.path[len("s3://") :]).read()
            back = pq.read_table(pa.BufferReader(body))
            ids = back.column("id").to_pylist()
            # Neither column nor shredding: read whatever layout the file has.
            props = variant.to_python(back.column("properties"))
            values.update(zip(ids, props, strict=True))
            files[f.path] = (layout_of(body), set(ids))
        return values, files

    before, files_before = read_all()
    assert len(before) == 2 * per_layout * len(rows)
    assert {path: ids for path, (_, ids) in files_before.items()} == inputs
    assert {files_before[p][0] for p in d1_inputs} == {"d1"}
    assert {files_before[p][0] for p in d2_inputs} == {"d2"}

    compacted = 0
    for _ in range(5):
        result = catalog._client._request(
            "POST", catalog._path("/maintenance/compact"), params={"batch": 10}
        )
        assert result["unconvertible_schema"] == 0, result
        assert result["failed_groups"] == 0, result
        if result["groups_compacted"] == 0:
            break
        compacted += result["groups_compacted"]
    assert compacted >= 2

    after, files_after = read_all()
    assert after == before
    assert not set(files_after) & set(inputs), "every input was compacted away"
    assert len(files_after) < len(inputs)
    by_layout: dict[str, set[int]] = {"d1": set(), "d2": set()}
    for layout, ids in files_after.values():
        by_layout[layout] |= ids
    # D1's files compacted among themselves, into D1; D2's into D2, the
    # declared layout — no output mixes the two.
    assert by_layout == {"d1": d1_ids, "d2": d2_ids}


def test_drop_table(catalog, ns):
    table = ns.create_table("droppable", _events_schema())
    assert "droppable" in [t.name for t in ns.list_tables()]
    res = table.drop(author="pyhoglake-tests", message="drop test fixture")
    assert res.snapshot_id > 0
    assert "droppable" not in [t.name for t in ns.list_tables()]
    with pytest.raises(NotFoundError):
        ns.table("droppable")
