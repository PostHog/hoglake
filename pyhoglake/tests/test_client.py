"""Endpoint-wrapper unit tests against a mocked transport (pytest-httpx):
URL, method, body shape, error mapping, pagination."""

import json
import re
from datetime import UTC, datetime, timedelta, timezone

import httpx
import pyarrow as pa
import pytest

from pyhoglake import (
    AlreadyExistsError,
    CommitConflictError,
    ExpiredError,
    HoglakeClient,
    HoglakeError,
    IdlessFilesPresentError,
    MalformedResponseError,
    NotFoundError,
    OffsetRegressionError,
    ReconciliationRequiredError,
    UnsupportedTypeError,
    ValidationError,
    ops,
)

BASE = "http://hog.test"


@pytest.fixture
def client():
    with HoglakeClient(BASE) as c:
        yield c


TABLE_WIRE = {
    "name": "events",
    "namespace": "ns1",
    "table_uuid": "0b8ee9ba-79a1-4f3e-b7e5-6a0b6ab6f012",
    "columns": [
        {"name": "id", "type": "long", "field_id": 1, "ordinal": 0, "nullable": False},
        {
            "name": "name",
            "type": "string",
            "field_id": 2,
            "ordinal": 1,
            "nullable": True,
        },
    ],
    "record_count": 0,
    "file_count": 0,
    "file_size_bytes": 0,
}

CATALOG_WIRE = {
    "name": "cat",
    "data_path": "s3://bkt/lake/",
    "head_snapshot_id": 5,
    "schema_version": 2,
}

DATA_FILE_WIRE = {
    "data_file_id": 10,
    "path": "s3://bkt/lake/data/ns1/events/x.parquet",
    "file_format": "parquet",
    "record_count": 100,
    "file_size_bytes": 1234,
    "row_id_start": 0,
    "stats_state": "provided",
    "begin_snapshot": 6,
}


def _catalog(client, httpx_mock):
    httpx_mock.add_response(
        method="GET", url=f"{BASE}/v1/catalogs/cat", json=CATALOG_WIRE
    )
    return client.catalog("cat")


def _table(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=TABLE_WIRE,
    )
    from pyhoglake.client import Namespace

    return Namespace(cat, "ns1").table("events")


# -- catalogs ---------------------------------------------------------------


def test_create_catalog(client, httpx_mock):
    httpx_mock.add_response(
        method="POST", url=f"{BASE}/v1/catalogs", json=CATALOG_WIRE, status_code=201
    )
    cat = client.create_catalog("cat", "s3://bkt/lake/")
    req = httpx_mock.get_requests()[0]
    assert json.loads(req.content) == {"name": "cat", "data_path": "s3://bkt/lake/"}
    assert cat.name == "cat"
    assert cat.info.head_snapshot_id == 5


def test_create_catalog_conflict(client, httpx_mock):
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs",
        json={"error": "catalog exists", "detail": "cat"},
        status_code=409,
    )
    with pytest.raises(AlreadyExistsError) as ei:
        client.create_catalog("cat", "s3://x/")
    assert ei.value.status_code == 409
    assert ei.value.detail == "cat"
    assert not ei.value.retryable


def test_get_catalog_not_found(client, httpx_mock):
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/nope",
        json={"error": "no such catalog"},
        status_code=404,
    )
    with pytest.raises(NotFoundError):
        client.catalog("nope")


def test_list_catalogs(client, httpx_mock):
    httpx_mock.add_response(
        method="GET", url=f"{BASE}/v1/catalogs", json=[CATALOG_WIRE]
    )
    cats = client.list_catalogs()
    assert len(cats) == 1
    assert cats[0].data_path == "s3://bkt/lake/"


# -- namespaces -------------------------------------------------------------


def test_create_namespace(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces",
        json={"name": "ns1"},
        status_code=201,
    )
    ns = cat.create_namespace("ns1")
    assert json.loads(httpx_mock.get_requests()[-1].content) == {"name": "ns1"}
    assert ns.name == "ns1"


def test_namespace_lookup(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces",
        json=[{"name": "ns1"}, {"name": "ns2"}],
    )
    assert cat.namespace("ns1").name == "ns1"
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces",
        json=[{"name": "ns1"}],
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/missing",
        json={"error": "not_found"},
        status_code=404,
    )
    with pytest.raises(NotFoundError):
        cat.namespace("missing")


# -- identifier case (docs/identifier-case.md): names come from answers ------


def test_namespace_lookup_takes_the_stored_name_from_the_answer(client, httpx_mock):
    # The listing has no exact `analytics`; a server that resolves names
    # after folding ASCII case answers GET .../namespaces/analytics with
    # the stored `Analytics`, and every later URL is built from that.
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces",
        json=[{"name": "Analytics", "namespace_id": 1}],
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/analytics",
        json={"name": "Analytics", "namespace_id": 1},
    )
    ns = cat.namespace("analytics")
    assert ns.name == "Analytics"
    assert ns.remote is False
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/Analytics/tables",
        json=[],
    )
    assert ns.list_tables() == []


def test_a_view_answered_under_the_stored_namespace_drops_through_it(
    client, httpx_mock
):
    from pyhoglake.client import Namespace

    cat = _catalog(client, httpx_mock)
    view = {
        "name": "Daily",
        "namespace": "Ns1",
        "view_uuid": "6d1c2f34-0000-4000-8000-000000000001",
        "sql": "SELECT 1",
        "dialect": "trino",
    }
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/views/daily",
        json=view,
    )
    v = Namespace(cat, "ns1", remote=False).view("daily")
    httpx_mock.add_response(
        method="DELETE",
        url=re.compile(rf"{BASE}/v1/catalogs/cat/namespaces/Ns1/views/Daily\?.*"),
        json={"snapshot_id": 7, "schema_version": 3},
    )
    v.drop(author="a", message="m")


def test_ambiguous_name_is_its_own_validation_error(client, httpx_mock):
    from pyhoglake import AmbiguousNameError

    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json={
            "error": "ambiguous_name",
            "detail": "table name 'events' is ambiguous in namespace 'ns1': it "
            "matches 'Events' and 'EVENTS', which differ only by case",
        },
        status_code=422,
    )
    from pyhoglake.client import Namespace

    with pytest.raises(AmbiguousNameError) as err:
        Namespace(cat, "ns1", remote=False).table("events")
    # A ValidationError, never a NotFoundError: a caller that creates on
    # 404 must not create a third fold-equal name.
    assert isinstance(err.value, ValidationError)
    assert not isinstance(err.value, NotFoundError)
    assert err.value.status_code == 422
    assert "'Events' and 'EVENTS'" in (err.value.detail or "")


def test_an_answer_for_another_name_is_refused(client, httpx_mock):
    # The stored name is adopted only when it is the requested one after
    # folding: anything else answers another object, and building paths
    # from it would write there.
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET", url=f"{BASE}/v1/catalogs/cat/namespaces", json=[]
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/analytics",
        json={"name": "billing", "namespace_id": 1},
    )
    with pytest.raises(MalformedResponseError, match="'billing'"):
        cat.namespace("analytics")
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=dict(TABLE_WIRE, namespace="ns2"),
    )
    with pytest.raises(MalformedResponseError, match="'ns2'"):
        Namespace(cat, "ns1", remote=False).table("events")

    # A table or view answered under another name is refused too, on a
    # lookup and on a create: adopting it would commit to `billing` and
    # upload under data/ns1/billing/.
    ns = Namespace(cat, "ns1", remote=False)
    view_wire = {
        "name": "billing",
        "namespace": "ns1",
        "view_uuid": "9d2a2c40-58c8-45f2-8b39-8a8f5a4d9a01",
        "dialect": "trino",
        "sql": "SELECT 1",
    }
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=dict(TABLE_WIRE, name="billing"),
    )
    with pytest.raises(MalformedResponseError, match="'billing'"):
        ns.table("events")
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=dict(TABLE_WIRE, name="billing"),
        status_code=201,
    )
    with pytest.raises(MalformedResponseError, match="'billing'"):
        ns.create_table("events", pa.schema([pa.field("id", pa.int64())]))
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/views/v1",
        json=view_wire,
    )
    with pytest.raises(MalformedResponseError, match="'billing'"):
        ns.view("v1")
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/views",
        json=view_wire,
        status_code=201,
    )
    with pytest.raises(MalformedResponseError, match="'billing'"):
        ns.create_view("v1", "SELECT 1")

    # Fold-equal is the same name: adopted, in the stored spelling.
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/EVENTS",
        json=TABLE_WIRE,
    )
    t = ns.table("EVENTS")
    assert t.name == "events"
    # A head re-read adopts its answer as the table's shape, so it is held
    # to the same rule.
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=dict(TABLE_WIRE, name="billing"),
    )
    with pytest.raises(MalformedResponseError, match="'billing'"):
        t.info()
    assert t.name == "events"


def test_list_namespaces(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces",
        json=[{"name": "a"}, {"name": "b"}],
    )
    assert cat.list_namespaces() == ["a", "b"]


def test_list_namespaces_time_travel_params(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces?snapshot=3",
        json=[{"name": "a"}],
    )
    assert cat.list_namespaces(snapshot=3) == ["a"]
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces?at_timestamp=2026-09-04T12%3A00%3A00",
        json=[],
    )
    assert cat.list_namespaces(at_timestamp="2026-09-04T12:00:00") == []
    with pytest.raises(ValueError):
        cat.list_namespaces(snapshot=3, at_timestamp="2026-09-04T12:00:00")
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces?snapshot=1",
        json={"error": "expired", "detail": "earliest retained snapshot is 4"},
        status_code=410,
    )
    with pytest.raises(ExpiredError):
        cat.list_namespaces(snapshot=1)


# -- tables -----------------------------------------------------------------


def test_create_table_body_shape(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    # A create is a DDL commit: the response names the snapshot it made
    # (#35), so a post-create read can pin to it.
    created = dict(TABLE_WIRE, snapshot_id=7)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=created,
        status_code=201,
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string()),
            pa.field("amount", pa.decimal128(10, 2)),
        ]
    )
    t = Namespace(cat, "ns1").create_table("events", schema)
    assert t.snapshot_id == 7  # the create's own snapshot
    body = json.loads(httpx_mock.get_requests()[-1].content)
    assert body == {
        "name": "events",
        "columns": [
            {"name": "id", "type": "long", "nullable": False},
            {"name": "name", "type": "string", "nullable": True},
            {
                "name": "amount",
                "type": "decimal",
                "nullable": True,
                "type_params": {"precision": 10, "scale": 2},
            },
        ],
    }
    assert t.table_uuid == TABLE_WIRE["table_uuid"]
    assert t.columns[0].field_id == 1


def test_create_table_body_shape_for_nested_columns(client, httpx_mock):
    """The exact JSON a nested create-table sends.

    Pinned as a literal because this body is a CONTRACT with the server's
    ColumnDefDto: the key is `children`, the list child is named
    `element`, the map's are `key` (nullable false) and `value`, and a
    scalar carries no `children` key at all. Any of those wrong is a 400
    or a 422 from a server this client cannot see in a unit test.
    """
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    # The answer names the table created: a create answered under another
    # name is refused (test_an_answer_for_another_name_is_refused).
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=dict(TABLE_WIRE, name="nested"),
        status_code=201,
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("tags", pa.list_(pa.string())),
            pa.field("addr", pa.struct([("city", pa.string()), ("zip", pa.int32())])),
            pa.field("props", pa.map_(pa.string(), pa.int64())),
        ]
    )
    Namespace(cat, "ns1").create_table("nested", schema)
    body = json.loads(httpx_mock.get_requests()[-1].content)
    assert body == {
        "name": "nested",
        "columns": [
            {"name": "id", "type": "long", "nullable": False},
            {
                "name": "tags",
                "type": "list",
                "nullable": True,
                "children": [{"name": "element", "type": "string", "nullable": True}],
            },
            {
                "name": "addr",
                "type": "struct",
                "nullable": True,
                "children": [
                    {"name": "city", "type": "string", "nullable": True},
                    {"name": "zip", "type": "int", "nullable": True},
                ],
            },
            {
                "name": "props",
                "type": "map",
                "nullable": True,
                "children": [
                    {"name": "key", "type": "string", "nullable": False},
                    {"name": "value", "type": "long", "nullable": True},
                ],
            },
        ],
    }


CATALOG_WIRE_ATOMIC = dict(
    CATALOG_WIRE,
    capabilities=[
        "atomic-table-creation-v1",
        "atomic-partitioned-table-creation-v1",
        "atomic-sorted-table-creation-v1",
    ],
)

PART_TABLE_WIRE = dict(
    TABLE_WIRE,
    columns=[
        {
            "name": "team_id",
            "type": "long",
            "field_id": 1,
            "ordinal": 0,
            "nullable": True,
        },
        {
            "name": "ts",
            "type": "timestamptz",
            "field_id": 2,
            "ordinal": 1,
            "nullable": True,
        },
        {
            "name": "event",
            "type": "string",
            "field_id": 3,
            "ordinal": 2,
            "nullable": True,
        },
    ],
    partition_spec={
        "spec_id": 1,
        "fields": [
            {"source_field_id": 1, "transform": "identity"},
            {"source_field_id": 2, "transform": "day"},
        ],
    },
    sort_spec={
        "sort_id": 1,
        "fields": [
            {"source_field_id": 2, "direction": "asc", "null_order": "nulls_last"}
        ],
    },
)


def _part_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("team_id", pa.int64()),
            pa.field("ts", pa.timestamp("us", tz="UTC")),
            pa.field("event", pa.string()),
        ]
    )


def _receipt(state: str, reason: str | None = None) -> dict:
    out = {
        "operation_id": "11111111-2222-3333-4444-555555555555",
        "table_uuid": TABLE_WIRE["table_uuid"],
        "namespace": "ns1",
        "name": "events",
        "columns": PART_TABLE_WIRE["columns"],
        "write_path": "s3://bkt/lake/data/ns1/events/",
        "state": state,
        "expires_at": "2026-10-14T00:00:00Z",
    }
    if reason is not None:
        out["reason"] = reason
    return out


def _atomic_catalog(client, httpx_mock):
    httpx_mock.add_response(
        method="GET", url=f"{BASE}/v1/catalogs/cat", json=CATALOG_WIRE_ATOMIC
    )
    return client.catalog("cat")


def test_catalog_info_carries_the_advertised_capabilities(client, httpx_mock):
    cat = _atomic_catalog(client, httpx_mock)
    assert "atomic-partitioned-table-creation-v1" in cat.info.capabilities
    # A server too old to advertise any: empty, never a parse failure.
    assert _catalog(client, httpx_mock).info.capabilities == ()


def test_create_table_with_partition_and_sort_fields_is_one_atomic_operation(
    client, httpx_mock
):
    """Partition + sort fields at create go through the server's
    table-creations operation (`/sorted` takes both lists): the body
    names columns by the depth-first field ids the server will assign,
    the publish carries no files, and the Table comes from a read-back
    carrying the installed specs. No POST /tables, no /alter."""
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    creations = re.compile(
        re.escape(f"{BASE}/v1/catalogs/cat/table-creations/") + "[0-9a-f-]{36}/sorted"
    )
    commit = re.compile(
        re.escape(f"{BASE}/v1/catalogs/cat/table-creations/") + "[0-9a-f-]{36}/commit"
    )
    httpx_mock.add_response(method="PUT", url=creations, json=_receipt("prepared"))
    httpx_mock.add_response(method="POST", url=commit, json=_receipt("committed"))
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=PART_TABLE_WIRE,
    )
    t = Namespace(cat, "ns1").create_table(
        "events",
        _part_schema(),
        partition_fields=[
            ops.NamedPartitionField("team_id"),
            ops.NamedPartitionField("ts", "day"),
        ],
        sort_fields=[ops.NamedSortField("ts")],
    )
    put, post, get = httpx_mock.get_requests()[1:]
    assert put.method == "PUT" and post.method == "POST" and get.method == "GET"
    # Prepare and publish address the SAME operation.
    assert put.url.path.rsplit("/", 1)[0] == post.url.path.rsplit("/", 1)[0]
    assert json.loads(put.content) == {
        "namespace": "ns1",
        "name": "events",
        "columns": [
            {"name": "team_id", "type": "long", "nullable": True},
            {"name": "ts", "type": "timestamptz", "nullable": True},
            {"name": "event", "type": "string", "nullable": True},
        ],
        "partition_fields": [
            {"source_field_id": 1, "transform": "identity"},
            {"source_field_id": 2, "transform": "day"},
        ],
        "sort_fields": [
            {"source_field_id": 2, "direction": "asc", "null_order": "nulls_last"}
        ],
    }
    assert json.loads(post.content) == {"files": []}
    # The handle is the read-back: the server's ids, no further request.
    assert t.table_uuid == TABLE_WIRE["table_uuid"]
    assert [c.field_id for c in t.columns] == [1, 2, 3]
    assert len(httpx_mock.get_requests()) == 4


def test_create_table_with_partition_fields_only_uses_the_partitioned_endpoint(
    client, httpx_mock
):
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT",
        url=re.compile(r".*/table-creations/[0-9a-f-]{36}/partitioned$"),
        json=_receipt("prepared"),
    )
    httpx_mock.add_response(
        method="POST",
        url=re.compile(r".*/table-creations/[0-9a-f-]{36}/commit$"),
        json=_receipt("committed"),
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=PART_TABLE_WIRE,
    )
    Namespace(cat, "ns1").create_table(
        "events",
        _part_schema(),
        partition_fields=[ops.partition_field(1, "bucket", 16)],
    )
    put = httpx_mock.get_requests()[1]
    assert json.loads(put.content) == {
        "namespace": "ns1",
        "name": "events",
        "columns": [
            {"name": "team_id", "type": "long", "nullable": True},
            {"name": "ts", "type": "timestamptz", "nullable": True},
            {"name": "event", "type": "string", "nullable": True},
        ],
        "partition_fields": [
            {"source_field_id": 1, "transform": "bucket", "transform_param": 16}
        ],
    }


def test_create_table_atomic_target_exists_is_already_exists(client, httpx_mock):
    """The create race: a publish refused `target_exists` (HTTP 200, the
    receipt says so) surfaces as AlreadyExistsError — the same class a
    plain create's 409 raises, so a caller's race branch is one branch."""
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT", url=re.compile(r".*/partitioned$"), json=_receipt("prepared")
    )
    httpx_mock.add_response(
        method="POST",
        url=re.compile(r".*/commit$"),
        json=_receipt("rejected", "target_exists"),
    )
    with pytest.raises(AlreadyExistsError, match="target_exists"):
        Namespace(cat, "ns1").create_table(
            "events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("team_id")],
        )


def test_create_table_atomic_other_rejection_is_a_conflict(client, httpx_mock):
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT", url=re.compile(r".*/partitioned$"), json=_receipt("prepared")
    )
    httpx_mock.add_response(
        method="POST",
        url=re.compile(r".*/commit$"),
        json=_receipt("rejected", "namespace_changed"),
    )
    with pytest.raises(CommitConflictError, match="namespace_changed"):
        Namespace(cat, "ns1").create_table(
            "events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("team_id")],
        )


def test_create_table_atomic_definition_invalid_is_a_validation_error(
    client, httpx_mock
):
    """A definition the server no longer accepts is the request's fault,
    not the timing's: ValidationError, never a retryable conflict."""
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT", url=re.compile(r".*/partitioned$"), json=_receipt("prepared")
    )
    httpx_mock.add_response(
        method="POST",
        url=re.compile(r".*/commit$"),
        json=_receipt("rejected", "definition_invalid"),
    )
    with pytest.raises(ValidationError, match="definition_invalid") as ei:
        Namespace(cat, "ns1").create_table(
            "events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("team_id")],
        )
    assert not ei.value.retryable and not isinstance(ei.value, CommitConflictError)


@pytest.mark.parametrize("reason", ["namespace_changed", "target_changed"])
def test_create_table_atomic_timing_rejections_are_conflicts(
    client, httpx_mock, reason
):
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT", url=re.compile(r".*/partitioned$"), json=_receipt("prepared")
    )
    httpx_mock.add_response(
        method="POST", url=re.compile(r".*/commit$"), json=_receipt("rejected", reason)
    )
    with pytest.raises(CommitConflictError, match=reason):
        Namespace(cat, "ns1").create_table(
            "events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("team_id")],
        )


def test_create_table_atomic_aborted_receipt_is_a_conflict(client, httpx_mock):
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT", url=re.compile(r".*/partitioned$"), json=_receipt("prepared")
    )
    httpx_mock.add_response(
        method="POST",
        url=re.compile(r".*/commit$"),
        json=_receipt("aborted", "client_abort"),
    )
    with pytest.raises(CommitConflictError, match="aborted"):
        Namespace(cat, "ns1").create_table(
            "events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("team_id")],
        )


def test_create_table_resolves_a_struct_leaf_partition_source_by_path(
    client, httpx_mock
):
    """``addr.city`` names the struct's leaf; its id is the depth-first
    one the server assigns (addr=2, addr.city=3)."""
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="PUT", url=re.compile(r".*/partitioned$"), json=_receipt("prepared")
    )
    httpx_mock.add_response(
        method="POST", url=re.compile(r".*/commit$"), json=_receipt("committed")
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=PART_TABLE_WIRE,
    )
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("addr", pa.struct([("city", pa.string()), ("zip", pa.int32())])),
        ]
    )
    Namespace(cat, "ns1").create_table(
        "events", schema, partition_fields=[ops.NamedPartitionField("addr.city")]
    )
    put = httpx_mock.get_requests()[1]
    assert json.loads(put.content) == {
        "namespace": "ns1",
        "name": "events",
        "columns": [
            {"name": "id", "type": "long", "nullable": True},
            {
                "name": "addr",
                "type": "struct",
                "nullable": True,
                "children": [
                    {"name": "city", "type": "string", "nullable": True},
                    {"name": "zip", "type": "int", "nullable": True},
                ],
            },
        ],
        "partition_fields": [{"source_field_id": 3, "transform": "identity"}],
    }


def test_create_table_falls_back_to_create_plus_alter_without_the_capability(
    client, httpx_mock
):
    """A catalog that does not advertise atomic partitioned creation:
    plain POST /tables, then ONE alter carrying both specs."""
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=dict(PART_TABLE_WIRE, snapshot_id=7),
        status_code=201,
    )
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter",
        json=dict(PART_TABLE_WIRE, snapshot_id=8),
    )
    t = Namespace(cat, "ns1").create_table(
        "events",
        _part_schema(),
        partition_fields=[ops.NamedPartitionField("ts", "day")],
        sort_fields=[ops.NamedSortField("ts", "desc", "nulls_first")],
    )
    create, alter = httpx_mock.get_requests()[1:]
    assert json.loads(create.content)["name"] == "events"
    assert "partition_fields" not in json.loads(create.content)
    assert json.loads(alter.content) == {
        "ops": [
            {
                "op": "set_partition_spec",
                "fields": [{"source_field_id": 2, "transform": "day"}],
            },
            {
                "op": "set_sort_order",
                "sort_fields": [
                    {
                        "source_field_id": 2,
                        "direction": "desc",
                        "null_order": "nulls_first",
                    }
                ],
            },
        ]
    }
    assert t.snapshot_id == 8


def test_create_table_without_fields_is_the_plain_create(client, httpx_mock):
    """Backward compatibility: no fields (or empty lists) → the one POST,
    whatever the catalog advertises."""
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=TABLE_WIRE,
        status_code=201,
    )
    Namespace(cat, "ns1").create_table(
        "events", _part_schema(), partition_fields=[], sort_fields=[]
    )
    assert len(httpx_mock.get_requests()) == 2


def test_create_table_named_field_unknown_column_fails_before_any_request(
    client, httpx_mock
):
    cat = _atomic_catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    with pytest.raises(ValidationError, match="nope"):
        Namespace(cat, "ns1").create_table(
            "events",
            _part_schema(),
            partition_fields=[ops.NamedPartitionField("nope")],
        )
    assert len(httpx_mock.get_requests()) == 1  # the catalog read only


def test_reserved_prefix_message_matches_the_server_phrase():
    """The client's refusal uses the SERVER's phrase.

    Identifiers.validateColumn raises "column name '<path>' uses the
    reserved prefix '_hog': names starting with it belong to hoglake's
    own physical columns (compaction's _hog_row_id)". A user who trips
    the local check and a user who gets the 422 should be able to search
    for the same string, so the shared span is pinned here — the local
    one differs only in reporting every path at once.
    """
    from pyhoglake.client import _check_reserved_columns

    with pytest.raises(ValidationError) as ei:
        _check_reserved_columns(pa.schema([pa.field("_hog_row_id", pa.int64())]))
    msg = str(ei.value)
    # Plural here, singular on the server ('name(s) ... use' vs
    # 'name ... uses'); the searchable span is the same.
    assert "the reserved prefix '_hog':" in msg
    assert "hoglake's own physical columns (compaction's _hog_row_id)" in msg
    assert "_hog_row_id" in msg


def test_create_table_reserved_hog_column_fast_fails(client, httpx_mock):
    """`_hog*` column names are reserved for hoglake internals
    (_hog_row_id is compaction's row-id carrier). The server enforces
    the prefix too now, at every nesting level (hoglake#36); this check
    fast-fails BEFORE the POST leaves the building, and reports every
    offending path at once instead of one per round trip."""
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("_hog_row_id", pa.int64()),
        ]
    )
    with pytest.raises(ValidationError, match=r"_hog.*reserved|reserved.*_hog"):
        Namespace(cat, "ns1").create_table("events", schema)
    # Only the fixture's catalog GET happened — no create POST.
    assert [r.method for r in httpx_mock.get_requests()] == ["GET"]

    # Prefix match, not just the exact carrier name; plain leading
    # underscores stay valid (checked via the same helper).
    with pytest.raises(ValidationError, match="reserved"):
        Namespace(cat, "ns1").create_table(
            "events", pa.schema([pa.field("_hogx", pa.string())])
        )
    from pyhoglake.client import _check_reserved_columns

    _check_reserved_columns(pa.schema([pa.field("_leading", pa.string())]))


def test_get_table_time_travel_params(client, httpx_mock):
    t = _table(client, httpx_mock)
    # TABLE_WIRE carries no snapshot_id: a READ parses it to None, so a
    # client can tell a plain read apart from a fresh DDL pin (#35).
    assert t.snapshot_id is None
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events?snapshot=3",
        json=TABLE_WIRE,
    )
    assert t.info(snapshot=3).snapshot_id is None
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events?at_timestamp=2026-09-04T12%3A00%3A00",
        json=TABLE_WIRE,
    )
    t.info(at_timestamp="2026-09-04T12:00:00")
    with pytest.raises(ValueError):
        t.info(snapshot=3, at_timestamp="2026-09-04T12:00:00")


def test_list_tables(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=[
            {
                "name": "events",
                "table_uuid": TABLE_WIRE["table_uuid"],
                "comment": "raw pageview events",
                "record_count": 15,
                "file_count": 2,
                "file_size_bytes": 1500,
                "snapshot_count": 4,
                "earliest_snapshot_id": 2,
            },
            # The same row with every optional property ABSENT, which is
            # what the server sends for a table with no comment and no
            # retained history — absent, not null.
            {
                "name": "bare",
                "table_uuid": TABLE_WIRE["table_uuid"],
                "record_count": 0,
                "file_count": 0,
                "file_size_bytes": 0,
                "snapshot_count": 1,
            },
        ],
    )
    events, bare = Namespace(cat, "ns1").list_tables()
    assert events.name == "events"
    assert events.comment == "raw pageview events"
    assert events.record_count == 15
    assert events.file_count == 2
    assert events.file_size_bytes == 1500
    assert events.snapshot_count == 4
    assert events.earliest_snapshot_id == 2

    assert bare.comment is None
    assert bare.earliest_snapshot_id is None
    assert bare.record_count == 0


def test_list_tables_time_travel_params(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    ns = Namespace(cat, "ns1")
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables?snapshot=3",
        json=[],
    )
    assert ns.list_tables(snapshot=3) == []
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables?at_timestamp=2026-09-04T12%3A00%3A00",
        json=[],
    )
    assert ns.list_tables(at_timestamp="2026-09-04T12:00:00") == []
    with pytest.raises(ValueError):
        ns.list_tables(snapshot=3, at_timestamp="2026-09-04T12:00:00")
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables?snapshot=1",
        json={"error": "validation", "detail": "snapshot 1 out of range"},
        status_code=422,
    )
    with pytest.raises(ValidationError):
        ns.list_tables(snapshot=1)


def test_list_tables_tolerates_a_server_without_the_rollup(client, httpx_mock):
    """A pre-rollup server sends identity only; the client must not raise.

    None rather than 0 for every count: against such a server "no files"
    and "not told" are different facts, and only None can say the second.
    """
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables",
        json=[{"name": "events", "table_uuid": TABLE_WIRE["table_uuid"]}],
    )
    (t,) = Namespace(cat, "ns1").list_tables()
    assert t.name == "events"
    assert (
        t.comment,
        t.record_count,
        t.file_count,
        t.file_size_bytes,
        t.snapshot_count,
        t.earliest_snapshot_id,
    ) == (None, None, None, None, None, None)


def test_files_and_scan_plan(client, httpx_mock):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/files?snapshot=7",
        json=[DATA_FILE_WIRE],
    )
    files = t.files(snapshot=7)
    assert files[0].stats_state == "provided"
    assert files[0].row_id_start == 0

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/scan",
        json=[{"data_file": DATA_FILE_WIRE}],
    )
    plan = t.scan_plan()
    assert plan[0].data_file.data_file_id == 10
    assert plan[0].delete_file is None


PAGES_URL = f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/scan/pages"


def _page(ids, token, snapshot=7):
    return {
        "snapshot_id": snapshot,
        "table_uuid": TABLE_WIRE["table_uuid"],
        "files": [{"data_file": dict(DATA_FILE_WIRE, data_file_id=i)} for i in ids],
        "next_page_token": token,
    }


def test_scan_pages_follows_tokens_through_short_and_empty_pages(client, httpx_mock):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_size=2&snapshot=7", json=_page([1, 2], "a")
    )
    # A short page and an empty page that still carry a token are not the end.
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_token=a", json=_page([3], "b")
    )
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_token=b", json=_page([], "c")
    )
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_token=c", json=_page([4], None)
    )
    pages = list(t.scan_pages(snapshot=7, page_size=2))
    assert [[f.data_file.data_file_id for f in p.files] for p in pages] == [
        [1, 2],
        [3],
        [],
        [4],
    ]
    assert [p.next_page_token for p in pages] == ["a", "b", "c", None]
    assert {p.snapshot_id for p in pages} == {7}
    assert len(httpx_mock.get_requests()) == 2 + 4  # catalog + table, then 4 pages


def test_scan_pages_is_lazy_and_scan_files_flattens(client, httpx_mock):
    t = _table(client, httpx_mock)
    before = len(httpx_mock.get_requests())
    files = t.scan_files(page_size=1)
    assert len(httpx_mock.get_requests()) == before  # nothing sent until consumed
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_size=1", json=_page([5], "n")
    )
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_token=n", json=_page([6], None)
    )
    assert [f.data_file.data_file_id for f in files] == [5, 6]


@pytest.mark.parametrize("bad", [0, 50_001, -1, True, 2.0, "10", None])
def test_scan_pages_refuses_a_bad_page_size_before_any_request(client, httpx_mock, bad):
    t = _table(client, httpx_mock)
    before = len(httpx_mock.get_requests())
    with pytest.raises(ValueError, match="page_size"):
        t.scan_pages(page_size=bad)
    with pytest.raises(ValueError, match="page_size"):
        t.scan_files(page_size=bad)
    assert len(httpx_mock.get_requests()) == before


def test_scan_pages_accepts_the_page_size_bounds(client, httpx_mock):
    t = _table(client, httpx_mock)
    for size in (1, 50_000):
        httpx_mock.add_response(
            method="GET", url=f"{PAGES_URL}?page_size={size}", json=_page([], None)
        )
        assert [p.files for p in t.scan_pages(page_size=size)] == [()]


def test_scan_pages_expired_mid_iteration_raises_after_the_pages_read(
    client, httpx_mock
):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_size=1", json=_page([1], "a")
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{PAGES_URL}?page_token=a",
        json={"error": "snapshot 7 has expired", "detail": "replan"},
        status_code=410,
    )
    pages = t.scan_pages(page_size=1)
    assert [f.data_file.data_file_id for f in next(pages).files] == [1]
    with pytest.raises(ExpiredError):
        next(pages)


@pytest.mark.parametrize(
    "body",
    [
        {k: v for k, v in _page([1], None).items() if k != "next_page_token"},
        dict(_page([1], None), next_page_token=7),
        dict(_page([1], None), files=None),
        dict(_page([1], None), files={}),
    ],
    ids=["token-missing", "token-not-a-string", "files-null", "files-not-an-array"],
)
def test_scan_pages_malformed_page_is_refused(client, httpx_mock, body):
    # A missing token must not read as the last page: the plan would end silently short.
    t = _table(client, httpx_mock)
    httpx_mock.add_response(method="GET", url=f"{PAGES_URL}?page_size=1", json=body)
    with pytest.raises(MalformedResponseError, match="ScanPage"):
        list(t.scan_pages(page_size=1))


def test_scan_pages_an_empty_token_is_not_the_end(client, httpx_mock):
    # Only null ends the plan; an empty string is a token like any other.
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_size=1", json=_page([1], "")
    )
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_token=", json=_page([2], None)
    )
    assert [f.data_file.data_file_id for f in t.scan_files(page_size=1)] == [1, 2]


def test_scan_pages_refuses_a_token_that_repeats_the_one_sent(client, httpx_mock):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_size=1", json=_page([1], "a")
    )
    httpx_mock.add_response(
        method="GET", url=f"{PAGES_URL}?page_token=a", json=_page([2], "a")
    )
    pages = t.scan_pages(page_size=1)
    next(pages)
    with pytest.raises(MalformedResponseError, match="repeats"):
        next(pages)


def test_scan_pages_forwards_partition_filter_and_min_begin_snapshot_across_pages(
    client, httpx_mock
):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=(
            f"{PAGES_URL}?page_size=2&snapshot=9"
            "&partition=0%3A20698&partition=1%3Au2&min_begin_snapshot=4"
        ),
        json=_page([10, 11], "tok1", snapshot=9),
    )
    httpx_mock.add_response(
        method="GET",
        url=(
            f"{PAGES_URL}?page_token=tok1"
            "&partition=0%3A20698&partition=1%3Au2&min_begin_snapshot=4"
        ),
        json=_page([12], None, snapshot=9),
    )
    pages = list(
        t.scan_pages(
            snapshot=9,
            page_size=2,
            partition_filter={1: "u2", 0: "20698"},
            min_begin_snapshot=4,
        )
    )
    assert [[f.data_file.data_file_id for f in p.files] for p in pages] == [
        [10, 11],
        [12],
    ]
    first_req, second_req = httpx_mock.get_requests()[-2:]
    assert first_req.url.params.get_list("partition") == ["0:20698", "1:u2"]
    assert first_req.url.params["min_begin_snapshot"] == "4"
    assert second_req.url.params.get_list("partition") == ["0:20698", "1:u2"]
    assert second_req.url.params["min_begin_snapshot"] == "4"
    assert second_req.url.params["page_token"] == "tok1"


def test_scan_files_forwards_zero_min_begin_snapshot_and_empty_partition_filter(
    client, httpx_mock
):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{PAGES_URL}?page_size=1&min_begin_snapshot=0",
        json=_page([5], "tok0"),
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{PAGES_URL}?page_token=tok0&min_begin_snapshot=0",
        json=_page([6], None),
    )
    files = list(t.scan_files(page_size=1, partition_filter={}, min_begin_snapshot=0))
    assert [f.data_file.data_file_id for f in files] == [5, 6]
    for req in httpx_mock.get_requests()[-2:]:
        assert "partition" not in req.url.params
        assert req.url.params["min_begin_snapshot"] == "0"


@pytest.mark.parametrize("bad", [-1, True, False, 1.5, "5"])
def test_scan_pages_refuses_bad_min_begin_snapshot_before_any_request(
    client, httpx_mock, bad
):
    t = _table(client, httpx_mock)
    before = len(httpx_mock.get_requests())
    with pytest.raises(ValueError, match="min_begin_snapshot"):
        t.scan_pages(min_begin_snapshot=bad)
    with pytest.raises(ValueError, match="min_begin_snapshot"):
        t.scan_files(min_begin_snapshot=bad)
    assert len(httpx_mock.get_requests()) == before


@pytest.mark.parametrize(
    ("bad", "exc"),
    [
        ("0:20698", TypeError),
        ([("0", "20698")], TypeError),
        ({-1: "a"}, ValueError),
        ({True: "a"}, ValueError),
        ({"0": "a"}, ValueError),
        ({0: 42}, TypeError),
        ({0: None}, TypeError),
    ],
)
def test_scan_pages_refuses_bad_partition_filter_before_any_request(
    client, httpx_mock, bad, exc
):
    t = _table(client, httpx_mock)
    before = len(httpx_mock.get_requests())
    with pytest.raises(exc, match="partition_filter"):
        t.scan_pages(partition_filter=bad)
    with pytest.raises(exc, match="partition_filter"):
        t.scan_files(partition_filter=bad)
    assert len(httpx_mock.get_requests()) == before


def test_changes_params_and_expired(client, httpx_mock):
    t = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/changes?from_snapshot=3&to_snapshot=9",
        json={
            "table_uuid": TABLE_WIRE["table_uuid"],
            "from_snapshot": 3,
            "to_snapshot": 9,
            "files": [DATA_FILE_WIRE],
            "delete_files": [],
        },
    )
    plan = t.changes(3, 9)
    assert plan.from_snapshot == 3
    assert plan.files[0].path.endswith("x.parquet")

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/changes?from_snapshot=1",
        json={"error": "range expired", "detail": "earliest is 4"},
        status_code=410,
    )
    with pytest.raises(ExpiredError) as ei:
        t.changes(1)
    assert ei.value.status_code == 410


def test_alter_wire_shape_and_errors(client, httpx_mock):
    t = _table(client, httpx_mock)
    url = f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter"
    altered = dict(TABLE_WIRE)
    altered["columns"] = TABLE_WIRE["columns"] + [
        {
            "name": "score",
            "type": "double",
            "field_id": 3,
            "ordinal": 2,
            "nullable": True,
        }
    ]
    # An alter is a DDL commit: the response names the snapshot it made
    # (#35), so a post-alter read can pin to it.
    altered["snapshot_id"] = 11
    httpx_mock.add_response(method="POST", url=url, json=altered)
    info = t.alter(
        [
            ops.add_column("score", pa.float64()),
            ops.rename_column("old", "new"),
            ops.promote_column("id", "long"),
            ops.rename_table("events2"),
            ops.drop_column("junk"),
            ops.set_partition_spec([ops.partition_field(1, "bucket", 16)]),
        ]
    )
    body = json.loads(httpx_mock.get_requests()[-1].content)
    assert body == {
        "ops": [
            {
                "op": "add_column",
                "column": {"name": "score", "type": "double", "nullable": True},
            },
            {"op": "rename_column", "from": "old", "to": "new"},
            {"op": "promote_column", "name": "id", "to": "long"},
            {"op": "rename_table", "new_name": "events2"},
            {"op": "drop_column", "name": "junk"},
            {
                "op": "set_partition_spec",
                "fields": [
                    {"source_field_id": 1, "transform": "bucket", "transform_param": 16}
                ],
            },
        ]
    }
    assert len(info.columns) == 3
    assert t.columns[2].name == "score"  # cached info updated
    assert info.snapshot_id == 11  # the alter's own snapshot
    assert t.snapshot_id == 11  # cached TableInfo refreshed by alter()

    # A later info() refresh carries no snapshot_id, but the pin is sticky:
    # a pin to an earlier snapshot stays valid after a read, so the refresh
    # must not silently drop it back to a racy head read.
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=TABLE_WIRE,  # no snapshot_id — a plain read
    )
    t.info()
    assert t.snapshot_id == 11  # still pinned, not None

    httpx_mock.add_response(
        method="POST", url=url, json={"error": "conflict"}, status_code=409
    )
    with pytest.raises(CommitConflictError) as ei:
        t.alter([ops.drop_column("id")])
    assert ei.value.retryable is True

    httpx_mock.add_response(
        method="POST", url=url, json={"error": "unknown column"}, status_code=422
    )
    with pytest.raises(ValidationError):
        t.alter([ops.drop_column("ghost")])


@pytest.mark.parametrize("type_", ["int", pa.int32(), "variant"])
def test_add_column_refuses_a_required_column_before_the_round_trip(
    client, httpx_mock, type_
):
    """hoglake has no column defaults, so a column added after files exist
    reads NULL from every one of them; the server refuses nullable=false
    anywhere in an added column (#446) and the builder refuses the one
    node it can express, in the server's words and without a request."""
    with pytest.raises(ValidationError, match="hoglake has no column defaults") as ei:
        ops.add_column("team_id", type_, nullable=False)
    assert ei.value.status_code is None
    assert "cannot add column 'team_id'" in str(ei.value)
    assert httpx_mock.get_requests() == []
    # Positional, as test_variant_ddl once spelt it.
    with pytest.raises(ValidationError):
        ops.add_column("team_id", type_, False)
    # The type mapping answers first: an unsupported type is still its
    # own error, required or not.
    with pytest.raises(UnsupportedTypeError):
        ops.add_column("team_id", pa.float16(), nullable=False)
    # Both legal spellings still build the op.
    assert ops.add_column("team_id", type_).to_wire()["column"]["nullable"] is True
    assert (
        ops.add_column("team_id", type_, nullable=True).to_wire()["column"]["nullable"]
        is True
    )


def test_drop_table(client, httpx_mock):
    t = _table(client, httpx_mock)
    # Give the table a DDL pin (via alter), so drop() has something to clear.
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter",
        json=dict(TABLE_WIRE, snapshot_id=8),
    )
    t.alter([ops.rename_column("name", "name2")])
    assert t.snapshot_id == 8

    httpx_mock.add_response(
        method="DELETE",
        url=(
            f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events"
            + "?author=pyhoglake-tests&message=drop+test+fixture"
        ),
        json={"snapshot_id": 9, "schema_version": 3},
    )
    res = t.drop(author="pyhoglake-tests", message="drop test fixture")
    assert res.snapshot_id == 9
    # The table is gone; a pin to one of its snapshots would resolve a dead
    # incarnation. drop() clears it.
    assert t.snapshot_id is None


def test_reads_auto_pin_to_the_ddl_snapshot(client, httpx_mock):
    t = _table(client, httpx_mock)
    # A DDL pin from an alter.
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter",
        json=dict(TABLE_WIRE, snapshot_id=8),
    )
    t.alter([ops.rename_column("name", "name2")])

    # files() with no explicit snapshot pins to the DDL snapshot (#35), so
    # a create/alter followed by a read sees that DDL, not a racing head.
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/files?snapshot=8",
        json=[DATA_FILE_WIRE],
    )
    assert t.files()[0].data_file_id == 10

    # scan_plan() pins the same way.
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/scan?snapshot=8",
        json=[{"data_file": DATA_FILE_WIRE}],
    )
    assert t.scan_plan()[0].data_file.data_file_id == 10

    # scan_pages() pins its first page the same way.
    httpx_mock.add_response(
        method="GET",
        url=f"{PAGES_URL}?page_size=3&snapshot=8",
        json=_page([], None, snapshot=8),
    )
    assert [p.snapshot_id for p in t.scan_pages(page_size=3)] == [8]

    # An explicit snapshot still wins over the pin.
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/files?snapshot=3",
        json=[DATA_FILE_WIRE],
    )
    assert t.files(snapshot=3)[0].data_file_id == 10


# -- views ------------------------------------------------------------------


def test_views(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    from pyhoglake.client import Namespace

    ns = Namespace(cat, "ns1")
    view_wire = {
        "name": "v1",
        "namespace": "ns1",
        "view_uuid": "9d2a2c40-58c8-45f2-8b39-8a8f5a4d9a01",
        "dialect": "trino",
        "sql": "SELECT 1",
    }
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/views",
        json=view_wire,
        status_code=201,
    )
    v = ns.create_view("v1", "SELECT 1")
    assert json.loads(httpx_mock.get_requests()[-1].content) == {
        "name": "v1",
        "sql": "SELECT 1",
        "dialect": "trino",
    }
    assert v.sql == "SELECT 1"

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/views/v1",
        json=view_wire,
    )
    assert ns.view("v1").view_uuid == view_wire["view_uuid"]

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/views",
        json=[view_wire],
    )
    assert [x.name for x in ns.list_views()] == ["v1"]

    httpx_mock.add_response(
        method="DELETE",
        url=(
            f"{BASE}/v1/catalogs/cat/namespaces/ns1/views/v1"
            + "?author=pyhoglake-tests&message=drop+test+fixture"
        ),
        json={"snapshot_id": 11},
    )
    assert (
        v.drop(author="pyhoglake-tests", message="drop test fixture").snapshot_id == 11
    )


# -- snapshots pagination ---------------------------------------------------


@pytest.mark.parametrize(
    ("timestamp", "expected_timestamp"),
    [
        ("2026-02-01T00:01:00+00:00", "2026-02-01T00:01:00+00:00"),
        (datetime(2026, 2, 1, 0, 1), "2026-02-01T00:01:00+00:00"),
        (datetime(2026, 2, 1, 0, 1, tzinfo=UTC), "2026-02-01T00:01:00+00:00"),
        (
            datetime(2026, 2, 1, 2, 1, tzinfo=timezone(timedelta(hours=2))),
            "2026-02-01T02:01:00+02:00",
        ),
    ],
)
@pytest.mark.parametrize("snapshot_id", [0, 9007199254740993, 2**63 - 1])
def test_resolve_snapshot(
    client, httpx_mock, timestamp, expected_timestamp, snapshot_id
):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=httpx.URL(
            f"{BASE}/v1/catalogs/cat/snapshots/resolve",
            params={"at_timestamp": expected_timestamp},
        ),
        json={"snapshot_id": snapshot_id, "snapshot_time": "2026-02-01T00:01:00Z"},
    )
    resolved = cat.resolve_snapshot(timestamp)
    assert resolved.snapshot_id == snapshot_id
    assert resolved.snapshot_time == datetime(2026, 2, 1, 0, 1, tzinfo=UTC)
    sent = httpx_mock.get_requests()[-1]
    assert sent.url.params["at_timestamp"] == expected_timestamp


def test_resolve_snapshot_expired(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        status_code=410,
        json={"error": "expired", "detail": "before retained history"},
    )
    with pytest.raises(ExpiredError):
        cat.resolve_snapshot("1900-01-01T00:00:00Z")


@pytest.mark.parametrize(
    "body", [{"snapshot_id": 1}, {"snapshot_time": "2026-02-01T00:00:00Z"}]
)
def test_resolve_snapshot_requires_identity_and_time(client, httpx_mock, body):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(json=body)
    with pytest.raises(MalformedResponseError):
        cat.resolve_snapshot("2026-02-01T00:00:00Z")


@pytest.mark.parametrize("snapshot_id", [None, True, 1.5, "1", -1, 2**63])
def test_resolve_snapshot_rejects_invalid_identity(client, httpx_mock, snapshot_id):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        json={"snapshot_id": snapshot_id, "snapshot_time": "2026-02-01T00:00:00Z"},
    )
    with pytest.raises(MalformedResponseError, match="snapshot_id"):
        cat.resolve_snapshot("2026-02-01T00:00:00Z")


@pytest.mark.parametrize("snapshot_time", [None, "invalid", "2026-02-01T00:00:00"])
def test_resolve_snapshot_rejects_invalid_time(client, httpx_mock, snapshot_time):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(json={"snapshot_id": 1, "snapshot_time": snapshot_time})
    with pytest.raises(MalformedResponseError):
        cat.resolve_snapshot("2026-02-01T00:00:00Z")


def test_snapshots_pagination(client, httpx_mock):
    cat = _catalog(client, httpx_mock)

    def snap(i):
        return {
            "snapshot_id": i,
            "snapshot_time": "2026-09-04T12:00:00Z",
            "schema_version": 1,
        }

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/snapshots?after=0&limit=2",
        json={"snapshots": [snap(1), snap(2)], "has_more": True},
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/snapshots?after=2&limit=2",
        json={"snapshots": [snap(3)], "has_more": False},
    )
    got = list(cat.snapshots(limit=2))
    assert [s.snapshot_id for s in got] == [1, 2, 3]
    assert got[0].snapshot_time.year == 2026


def test_snapshots_before_pagination_descending(client, httpx_mock):
    cat = _catalog(client, httpx_mock)

    def snap(i):
        return {
            "snapshot_id": i,
            "snapshot_time": "2026-09-04T12:00:00Z",
            "schema_version": 1,
        }

    # descending walk from head+1: newest first, cursor = last (lowest)
    # id of each page
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/snapshots?before=6&limit=2",
        json={"snapshots": [snap(5), snap(4)], "has_more": True},
    )
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/snapshots?before=4&limit=2",
        json={"snapshots": [snap(3)], "has_more": False},
    )
    got = list(cat.snapshots(before=6, limit=2))
    assert [s.snapshot_id for s in got] == [5, 4, 3]
    # descending requests never carry the 'after' cursor
    for r in httpx_mock.get_requests()[-2:]:
        assert "after" not in dict(r.url.params)


def test_snapshots_before_and_after_mutually_exclusive(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    n_before = len(httpx_mock.get_requests())
    with pytest.raises(ValueError, match="mutually exclusive"):
        cat.snapshots(after=3, before=9)  # eager: no iteration needed
    # enforced client-side: no request ever left the building
    assert len(httpx_mock.get_requests()) == n_before
    # after=0 (the ascending default) is NOT a cursor: before alone is fine
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/snapshots?before=1&limit=1000",
        json={"snapshots": [], "has_more": False},
    )
    assert list(cat.snapshots(before=1)) == []


# -- options / maintenance --------------------------------------------------


def test_options_and_set_retention(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    url = f"{BASE}/v1/catalogs/cat/options"
    httpx_mock.add_response(
        method="GET",
        url=url,
        json={
            "snapshot_retention_seconds": 3600,
            "consumer_floor": True,
            "earliest_snapshot_id": 2,
        },
    )
    opts = cat.options()
    assert opts.snapshot_retention_seconds == 3600
    assert opts.earliest_snapshot_id == 2

    httpx_mock.add_response(
        method="PATCH",
        url=url,
        json={
            "snapshot_retention_seconds": None,
            "consumer_floor": False,
            "earliest_snapshot_id": 2,
        },
    )
    opts = cat.set_retention(None, consumer_floor=False)
    body = json.loads(httpx_mock.get_requests()[-1].content)
    assert body == {"snapshot_retention_seconds": None, "consumer_floor": False}
    assert opts.snapshot_retention_seconds is None


def test_expire_and_cleanup(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/maintenance/expire?batch=10",
        json={
            "snapshots_expired": 3,
            "data_files_queued": 1,
            "delete_files_queued": 0,
            "new_earliest_snapshot_id": 4,
            "floored_by_consumer": "cdc-1",
        },
    )
    res = cat.expire(batch=10)
    assert res.snapshots_expired == 3
    assert res.floored_by_consumer == "cdc-1"

    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/maintenance/cleanup",
        json={"removed": 1, "missing": 0, "still_referenced": 0},
    )
    res = cat.cleanup()
    assert res.removed == 1


# -- consumer offsets -------------------------------------------------------


def test_offsets(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    uuid = TABLE_WIRE["table_uuid"]
    offset_wire = {
        "consumer_id": "cdc-1",
        "table_uuid": uuid,
        "committed_snapshot": 7,
        "updated_at": "2026-09-04T12:00:00Z",
    }
    httpx_mock.add_response(
        method="PUT",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets/{uuid}",
        json=offset_wire,
    )
    off = cat.commit_offset("cdc-1", uuid, 7)
    assert json.loads(httpx_mock.get_requests()[-1].content) == {"snapshot_id": 7}
    assert off.committed_snapshot == 7

    httpx_mock.add_response(
        method="PUT",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets/{uuid}",
        json={"error": "offset regression", "detail": "stored 7 > 3"},
        status_code=409,
    )
    with pytest.raises(OffsetRegressionError):
        cat.commit_offset("cdc-1", uuid, 3)

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets",
        json=[offset_wire],
    )
    assert cat.offsets("cdc-1")[0].table_uuid == uuid


def test_single_offset_get(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    uuid = TABLE_WIRE["table_uuid"]
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets/{uuid}",
        json={
            "consumer_id": "cdc-1",
            "table_uuid": uuid,
            "committed_snapshot": 7,
            "updated_at": "2026-09-04T12:00:00Z",
        },
    )
    off = cat.offset("cdc-1", uuid)
    assert off is not None
    assert off.committed_snapshot == 7
    assert off.table_uuid == uuid


def test_offset_routes_percent_encode_table_uuid(client, httpx_mock):
    # bugs.md #23 regression: table_uuid was the ONE path segment not
    # routed through _seg. A hostile/corrupt uuid-shaped value must stay
    # inside its segment (the server will 4xx it, but the URL itself has
    # to be well-formed) — assert the exact encoded request target.
    cat = _catalog(client, httpx_mock)
    evil = "0b8ee9ba-79a1-4f3e-b7e5-6a0b6ab6f012?x=1"
    encoded = "0b8ee9ba-79a1-4f3e-b7e5-6a0b6ab6f012%3Fx%3D1"

    httpx_mock.add_response(
        method="PUT",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets/{encoded}",
        json={
            "consumer_id": "cdc-1",
            "table_uuid": evil,
            "committed_snapshot": 7,
            "updated_at": "2026-09-04T12:00:00Z",
        },
    )
    cat.commit_offset("cdc-1", evil, 7)
    req = httpx_mock.get_requests()[-1]
    assert dict(req.url.params) == {}  # nothing leaked into the query
    assert req.url.raw_path == (
        f"/v1/catalogs/cat/consumers/cdc-1/offsets/{encoded}".encode()
    )

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets/{encoded}",
        json={"error": "no such table"},
        status_code=404,
    )
    assert cat.offset("cdc-1", evil) is None
    req = httpx_mock.get_requests()[-1]
    assert dict(req.url.params) == {}
    assert req.url.raw_path == (
        f"/v1/catalogs/cat/consumers/cdc-1/offsets/{encoded}".encode()
    )


def test_single_offset_get_absent_returns_none(client, httpx_mock):
    # absence is a routine consumer state: None, not NotFoundError (a
    # deliberate divergence from the raise-on-404 idiom)
    cat = _catalog(client, httpx_mock)
    uuid = TABLE_WIRE["table_uuid"]
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/consumers/cdc-1/offsets/{uuid}",
        json={"error": "no offset stored"},
        status_code=404,
    )
    assert cat.offset("cdc-1", uuid) is None


# -- commit conflict on the append path ------------------------------------


def test_commit_conflict_is_retryable(client, httpx_mock):
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json={"error": "commit conflict", "detail": "table altered"},
        status_code=409,
    )
    with pytest.raises(CommitConflictError) as ei:
        cat._commit({"appends": []})
    assert ei.value.retryable is True


@pytest.mark.parametrize(
    "body,expected,table",
    [
        (
            {
                "error": "table_recreated",
                "detail": "uuid x != y",
                "tables": ["ns1.events"],
                "retry": "re-prepare",
            },
            "IncarnationChangedError",
            "ns1.events",
        ),
        # A body carrying only the code: the TYPE must still be right,
        # because the type is what stops a retry loop.
        ({"error": "table_recreated"}, "IncarnationChangedError", None),
    ],
    ids=["full-body", "code-only"],
)
def test_commit_409_recreation_maps_to_incarnation_changed(
    client, httpx_mock, body, expected, table
):
    # The discriminator is the CODE. It used to be the phrase "the table
    # was recreated" found in the message or detail — prose the server
    # never promised, which is why the server now sends
    # `table_recreated` with `retry: re-prepare`. Any other 409 stays
    # CommitConflictError (see above).
    from pyhoglake import IncarnationChangedError

    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json=body,
        status_code=409,
    )
    with pytest.raises(IncarnationChangedError) as ei:
        cat._commit({"appends": []})
    assert type(ei.value).__name__ == expected
    assert ei.value.status_code == 409
    assert ei.value.retryable is False
    assert ei.value.re_prepare is True
    assert ei.value.table == table


def test_commit_409_ddl_since_read_snapshot_is_typed_and_not_retryable(
    client, httpx_mock
):
    # The other half of the split: pure DDL since read_snapshot. Not
    # retryable and not a replay — the payload's own read_snapshot can
    # never satisfy the check again — so the recovery is to re-prepare.
    from pyhoglake import DdlSinceReadSnapshotError

    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json={
            "error": "ddl_since_read_snapshot",
            "detail": "concurrent DDL since snapshot 7 on table(s): ns1.events",
            "tables": ["ns1.events"],
            "read_snapshot": 7,
            "retry": "re-prepare",
        },
        status_code=409,
    )
    with pytest.raises(DdlSinceReadSnapshotError) as ei:
        cat._commit({"appends": []})
    assert ei.value.status_code == 409
    assert ei.value.retryable is False
    assert ei.value.re_prepare is True
    assert ei.value.tables == ("ns1.events",)
    assert ei.value.read_snapshot == 7
    # A SUBCLASS of CommitConflictError, deliberately: callers
    # discriminate with isinstance ladders (millpond's retry budget does,
    # and its CommitConflictError arm already recovers by resetting its
    # cached table and re-preparing). A sibling class would have dropped
    # through to its "any other 4xx" arm and turned that into a hard
    # re-raise. The wire code is what changed.
    from pyhoglake import CommitConflictError

    assert isinstance(ei.value, CommitConflictError)


def test_commit_410_below_the_floor_is_re_prepare_not_a_reconcile(client, httpx_mock):
    # A COMMIT's 410 is its own read_snapshot below the expiry floor,
    # which is a different fact from a changefeed 410 ("reconcile from a
    # full scan"): the floor only moves forward, so replaying is futile
    # and re-preparing is the answer. Still an ExpiredError, so existing
    # handlers keep working.
    from pyhoglake import ExpiredError, ReadSnapshotExpiredError

    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json={"error": "expired", "detail": "read_snapshot 3 is below the floor 10"},
        status_code=410,
    )
    with pytest.raises(ReadSnapshotExpiredError) as ei:
        cat._commit({"appends": []})
    assert isinstance(ei.value, ExpiredError)
    assert ei.value.retryable is False
    assert ei.value.re_prepare is True


@pytest.mark.parametrize(
    "body,table",
    [
        (
            {
                "error": "object_prefix_violation",
                "detail": "expected under s3://b/lake/data/ns1/events/team_id=4/",
                "tables": ["ns1.events"],
                "retry": "re-prepare",
            },
            "ns1.events",
        ),
        ({"error": "object_prefix_violation"}, None),
    ],
    ids=["full-body", "code-only"],
)
def test_commit_422_object_prefix_violation_is_re_prepare(
    client, httpx_mock, body, table
):
    """The server's `retry: re-prepare`: a file outside the layout cannot
    land on replay. Still a ValidationError, so `except ValidationError`
    keeps catching it, and a plain 422 stays a plain ValidationError."""
    from pyhoglake import ObjectPrefixViolationError, ValidationError

    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json=body,
        status_code=422,
    )
    with pytest.raises(ObjectPrefixViolationError) as ei:
        cat._commit({"appends": []})
    assert isinstance(ei.value, ValidationError)
    assert ei.value.status_code == 422
    assert (ei.value.retryable, ei.value.re_prepare) == (False, True)
    assert ei.value.table == table
    assert ei.value.detail == body.get("detail")

    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json={"error": "validation", "detail": "bad stats"},
        status_code=422,
    )
    with pytest.raises(ValidationError) as plain:
        cat._commit({"appends": []})
    assert type(plain.value) is ValidationError
    assert not plain.value.re_prepare


def test_a_re_prepare_code_is_typed_only_at_its_own_status(client, httpx_mock):
    """A code is the contract only with its status: `object_prefix_violation`
    on a 409 is the caller's conflict class, not the 422 refusal."""
    from pyhoglake import ObjectPrefixViolationError

    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json={"error": "object_prefix_violation"},
        status_code=409,
    )
    with pytest.raises(CommitConflictError) as ei:
        cat._commit({"appends": []})
    assert not isinstance(ei.value, ObjectPrefixViolationError)


@pytest.mark.parametrize("status", [409, 422, 503])
def test_an_error_code_that_is_not_a_string_stays_in_the_taxonomy(
    client, httpx_mock, status
):
    """A gateway's body can carry anything under `error`; a dict does
    not hash, and looking it up must not leak a TypeError past
    `except HoglakeError` on any status."""
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/commit",
        json={"error": {"code": "upstream"}},
        status_code=status,
    )
    with pytest.raises(HoglakeError) as ei:
        cat._commit({"appends": []})
    assert ei.value.status_code == status
    assert not ei.value.re_prepare


def test_object_prefix_violation_is_exported():
    import pyhoglake
    from pyhoglake.errors import ObjectPrefixViolationError

    assert pyhoglake.ObjectPrefixViolationError is ObjectPrefixViolationError
    assert "ObjectPrefixViolationError" in pyhoglake.__all__


def test_every_request_identifies_the_client(client, httpx_mock):
    """`User-Agent: pyhoglake/<version>` on every request.

    The SERVER reads it: its transition warnings name the client that has
    to change, and without this they said `python-httpx/<version>` —
    true, useless, and identical for every other httpx caller in the
    fleet. Version from the installed metadata, the same source as
    `pyhoglake.__version__`.
    """
    import pyhoglake

    httpx_mock.add_response(
        method="GET", url=f"{BASE}/v1/catalogs/cat", json=CATALOG_WIRE
    )
    client.catalog("cat")
    agent = httpx_mock.get_requests()[-1].headers["user-agent"]
    assert agent == f"pyhoglake/{pyhoglake.__version__}"
    assert "httpx" not in agent


def test_non_json_error_body(client, httpx_mock):
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat",
        content=b"gateway exploded",
        status_code=502,
    )
    from pyhoglake import HoglakeError

    with pytest.raises(HoglakeError) as ei:
        client.catalog("cat")
    assert ei.value.status_code == 502


def test_3xx_is_a_typed_error_never_success(client, httpx_mock):
    # bugs.md #19 regression: redirects are not followed (httpx default)
    # and a 3xx used to fall into the success branch, leaking a raw
    # JSONDecodeError from resp.json() outside the error taxonomy. It
    # must surface as a typed HoglakeError naming the unexpected status.
    from pyhoglake import HoglakeError

    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat",
        status_code=302,
        headers={"Location": "http://elsewhere.test/v1/catalogs/cat"},
        content=b"",
    )
    with pytest.raises(HoglakeError) as ei:
        client.catalog("cat")
    assert type(ei.value) is HoglakeError  # base type: not a 4xx mapping
    assert ei.value.status_code == 302
    assert "302" in str(ei.value)
    assert "redirect" in ei.value.message
    assert "elsewhere.test" in (ei.value.detail or "")


def test_changes_truncate_requires_reconciliation(client, httpx_mock):
    table = _table(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/changes?from_snapshot=3",
        status_code=409,
        json={"error": "reconciliation_required", "detail": "Reconcile after truncate"},
    )
    with pytest.raises(ReconciliationRequiredError, match="Reconcile") as failure:
        table.changes(3)
    assert failure.value.retryable is False


_IDLESS_DETAIL = (
    "cannot add column 'extra': 1 id-less live data file(s) bind columns by name; "
    "rewrite (compact) or retire them first"
)


def _alter_answers(httpx_mock, status, body):
    httpx_mock.add_response(
        method="POST",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter",
        status_code=status,
        json=body,
    )


def test_alter_idless_files_present_is_its_own_error_not_a_conflict(client, httpx_mock):
    """A file the hydrator proved id-less blocks add/rename until it is
    rewritten or retired; no retry clears it. Classified as
    CommitConflictError (retryable) it read as concurrent DDL, and a
    writer that drops the column on a conflict dropped it here."""
    table = _table(client, httpx_mock)
    _alter_answers(
        httpx_mock, 409, {"error": "idless_files_present", "detail": _IDLESS_DETAIL}
    )
    with pytest.raises(IdlessFilesPresentError) as failure:
        table.alter([ops.add_column("extra", pa.int64())])
    error = failure.value
    assert type(error) is IdlessFilesPresentError
    assert isinstance(error, HoglakeError)
    assert not isinstance(error, CommitConflictError)
    assert (error.retryable, error.re_prepare) == (False, False)
    assert error.status_code == 409
    assert error.message == "idless_files_present"
    assert error.detail == _IDLESS_DETAIL


def test_alter_other_409s_still_raise_commit_conflict(client, httpx_mock):
    table = _table(client, httpx_mock)
    _alter_answers(
        httpx_mock, 409, {"error": "commit_conflict", "detail": "concurrent DDL"}
    )
    with pytest.raises(CommitConflictError) as failure:
        table.alter([ops.rename_column("name", "label")])
    assert type(failure.value) is CommitConflictError
    assert failure.value.retryable is True


def test_idless_files_present_is_exported():
    import pyhoglake

    assert pyhoglake.IdlessFilesPresentError is IdlessFilesPresentError
    assert "IdlessFilesPresentError" in pyhoglake.__all__


# -- table/column comments and properties (#169) ----------------------------


def test_comment_and_properties_ops_wire_shape(client, httpx_mock):
    t = _table(client, httpx_mock)
    url = f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter"
    httpx_mock.add_response(
        method="POST", url=url, json=dict(TABLE_WIRE, snapshot_id=12)
    )
    t.alter(
        [
            ops.set_table_comment("page views"),
            ops.set_column_comment("id", "surrogate key"),
            ops.set_column_comment("name", None),  # None removes
            ops.set_properties({"owner": "web-analytics", "quality.tier": "gold"}),
        ]
    )
    body = json.loads(httpx_mock.get_requests()[-1].content)
    assert body == {
        "ops": [
            {"op": "set_table_comment", "comment": "page views"},
            {"op": "set_column_comment", "name": "id", "comment": "surrogate key"},
            {"op": "set_column_comment", "name": "name", "comment": None},
            {
                "op": "set_properties",
                "properties": {"owner": "web-analytics", "quality.tier": "gold"},
            },
        ]
    }


def test_set_variant_shredding_wire_shape(client, httpx_mock):
    """The op carries the name and the declaration as plain JSON, a copy
    of the caller's; ``None`` goes as an explicit null, which clears."""
    t = _table(client, httpx_mock)
    url = f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events/alter"
    httpx_mock.add_response(
        method="POST", url=url, json=dict(TABLE_WIRE, snapshot_id=12)
    )
    decl = {
        "type": "object",
        "fields": (
            {"name": "$browser", "type": "string"},
            {"name": "price", "type": "decimal8", "precision": 18, "scale": 2},
        ),
    }
    op = ops.set_variant_shredding("properties", decl)
    decl["fields"] = ()  # the op holds a copy
    t.alter([op, ops.set_variant_shredding("raw", None)])
    body = json.loads(httpx_mock.get_requests()[-1].content)
    assert body == {
        "ops": [
            {
                "op": "set_variant_shredding",
                "name": "properties",
                "shredding": {
                    "type": "object",
                    "fields": [
                        {"name": "$browser", "type": "string"},
                        {
                            "name": "price",
                            "type": "decimal8",
                            "precision": 18,
                            "scale": 2,
                        },
                    ],
                },
            },
            {"op": "set_variant_shredding", "name": "raw", "shredding": None},
        ]
    }


def test_set_variant_shredding_checks_the_declaration_locally():
    """The server's grammar and limits, in its words, before any request;
    whether the column is a top-level variant is left to the server."""
    with pytest.raises(ValidationError) as unknown:
        ops.set_variant_shredding("properties", {"type": "text"})
    assert str(unknown.value) == (
        "variant column 'properties' has an invalid type_params.shredding: "
        "$ has an unknown type 'text'"
    )
    assert unknown.value.status_code is None
    with pytest.raises(ValidationError, match=r"\$\.price has precision 18"):
        ops.set_variant_shredding(
            "properties",
            {
                "type": "object",
                "fields": [
                    {"name": "price", "type": "decimal4", "precision": 18, "scale": 2}
                ],
            },
        )
    with pytest.raises(ValidationError, match="more than 1000 fields and arrays"):
        ops.set_variant_shredding(
            "properties",
            {
                "type": "object",
                "fields": [{"name": f"f{i}", "type": "string"} for i in range(1001)],
            },
        )
    # The argument has ONE spelling for "none". The two forms a stored
    # type_params may take for it are declarations here, and invalid ones:
    # a reconcile script clears a declaration with None, never with these.
    for stored_form in ({}, {"shredding": None}):
        with pytest.raises(ValidationError) as empty:
            ops.set_variant_shredding("properties", stored_form)
        assert str(empty.value) == (
            "variant column 'properties' has an invalid type_params.shredding: $ has no type"
        )
    # A dotted path and a non-variant name pass: the server resolves them.
    assert ops.set_variant_shredding("r.x", {"type": "string"}).to_wire() == {
        "op": "set_variant_shredding",
        "name": "r.x",
        "shredding": {"type": "string"},
    }
    assert ops.set_variant_shredding("id", None).to_wire() == {
        "op": "set_variant_shredding",
        "name": "id",
        "shredding": None,
    }


def test_table_comment_and_properties_parse_from_wire(client, httpx_mock):
    commented = dict(
        TABLE_WIRE,
        comment="page views",
        properties={"owner": "web-analytics"},
        columns=[
            dict(TABLE_WIRE["columns"][0], comment="surrogate key"),
            TABLE_WIRE["columns"][1],  # no comment
        ],
    )
    cat = _catalog(client, httpx_mock)
    httpx_mock.add_response(
        method="GET",
        url=f"{BASE}/v1/catalogs/cat/namespaces/ns1/tables/events",
        json=commented,
    )
    from pyhoglake.client import Namespace

    t = Namespace(cat, "ns1").table("events")
    assert t.comment == "page views"
    assert t.properties == {"owner": "web-analytics"}
    assert t.columns[0].comment == "surrogate key"
    assert t.columns[1].comment is None  # absent, not ""


def test_table_without_metadata_parses_to_none(client, httpx_mock):
    t = _table(client, httpx_mock)  # TABLE_WIRE has no comment/properties
    assert t.comment is None
    assert t.properties is None
    assert all(c.comment is None for c in t.columns)


def test_comment_ops_client_side_validation():
    # Over the length cap or containing NUL fails before the round trip.
    with pytest.raises(ValueError, match="16384"):
        ops.set_table_comment("x" * 16385)
    with pytest.raises(ValueError, match="no NUL"):
        ops.set_table_comment("a\x00b")
    with pytest.raises(ValueError, match="16384"):
        ops.set_column_comment("c", "x" * 16385)
    # Exactly at the cap is fine, and None (remove) skips validation.
    ops.set_table_comment("x" * 16384)
    ops.set_table_comment(None)
    ops.set_column_comment("c", None)


def test_set_properties_client_side_validation():
    with pytest.raises(ValueError, match="at most 100"):
        ops.set_properties({f"k{i}": "v" for i in range(101)})
    with pytest.raises(ValueError, match="reserved"):
        ops.set_properties({"hoglake.internal": "v"})
    with pytest.raises(ValueError, match="reserved"):
        ops.set_properties({"comment": "v"})
    with pytest.raises(ValueError, match="invalid or reserved"):
        ops.set_properties({"Bad Key": "v"})
    with pytest.raises(ValueError, match="4096"):
        ops.set_properties({"k": "v" * 4097})
    with pytest.raises(ValueError, match="no NUL"):
        ops.set_properties({"k": "a\x00b"})
    # A valid set passes, and an empty dict (clear) is valid.
    ops.set_properties({"owner": "web-analytics", "quality.tier": "gold"})
    ops.set_properties({})
