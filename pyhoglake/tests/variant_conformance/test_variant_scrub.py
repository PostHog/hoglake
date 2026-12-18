"""Tests for VARIANT key-path scrubbing: native Rust vs pure-Python parity,
round-trip decode equivalence, shredded + residual + fallback scrubbing,
nested structs/arrays, metadata hygiene, and fail-closed malformed inputs.
"""

from __future__ import annotations

import copy
import json
import os
import random
import struct
import subprocess
import sys
import uuid
from collections import Counter
from datetime import UTC, date, datetime, time
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from variant_helpers import same, storage_slots, unshredded

from pyhoglake import VariantEncodingError, _variant_backend, variant
from pyhoglake import _variant_codec as codec
from pyhoglake import _variant_scrub as _scrub
from pyhoglake.models import Column
from pyhoglake.parquet_schema import write_variant_parquet
from pyhoglake.variant import VARIANT_NULL

NATIVE, WHY = _variant_backend.native()
REAL_DECODE_FALL_BACK = _variant_backend._decode_fall_back


def _python_minus_paths(value: object, paths: list[tuple[str, ...]]) -> object:
    """Reference semantics: remove object key paths from a decoded Python value."""
    if value is None or value is VARIANT_NULL:
        return value
    out = copy.deepcopy(value)
    for path in paths:
        _remove_path(out, path)
    return out


def _remove_path(obj: object, path: tuple[str, ...]) -> None:
    if type(obj) is not dict:
        return
    head, *rest = path
    if head not in obj:
        return
    if not rest:
        del obj[head]
        return
    _remove_path(obj[head], tuple(rest))


def _assert_parity_storage(
    array: pa.Array | pa.ChunkedArray,
    paths: list[str | tuple[str, ...]],
    *,
    column: Column | None = None,
    shredding: dict | None = None,
    check_canonical: bool = True,
    check_verify: bool = True,
) -> variant.ScrubbedVariant:
    """Runs scrub under both python and native (when installed) backends,
    asserting byte-for-byte storage parity, exact mask/count parity,
    zero structure faults, canonical validity, and round-trip decode
    equivalence against ``decode(before) - paths``."""
    before = variant.to_python(array, column, shredding=shredding)
    normalized = _scrub.normalize_paths(paths)
    expected = [_python_minus_paths(row, normalized) for row in before]

    name, plan = variant._reader_target(column, shredding)
    nullable = column is None or column.nullable

    py_chunks, py_masks, py_changed = _variant_backend.scrub_storage(
        array, normalized, plan, column=name, nullable=nullable, backend="python"
    )
    if isinstance(array, pa.ChunkedArray):
        py_arr: pa.StructArray | pa.ChunkedArray = (
            array if py_changed == 0 else pa.chunked_array(py_chunks, array.type)
        )
        py_mask: pa.BooleanArray | pa.ChunkedArray = pa.chunked_array(
            py_masks, pa.bool_()
        )
    else:
        py_arr = array if py_changed == 0 else py_chunks[0]
        py_mask = py_masks[0]

    # Validate Python output round-trip and structure.
    after_py = variant.to_python(py_arr, column, shredding=shredding)
    assert len(after_py) == len(expected)
    for idx, (got, want) in enumerate(zip(after_py, expected, strict=True)):
        assert same(got, want), f"row {idx}: got {got!r}, want {want!r}"
    for chunk in py_arr.chunks if isinstance(py_arr, pa.ChunkedArray) else [py_arr]:
        assert _variant_backend.structure_fault(chunk) is None
    if check_verify:
        variant.verify(py_arr, column, shredding=shredding, canonical=check_canonical)

    # Check native parity when the extension is installed.
    if NATIVE is not None:
        nat_chunks, nat_masks, nat_changed = _variant_backend.scrub_storage(
            array, normalized, plan, column=name, nullable=nullable, backend="native"
        )
        assert nat_changed == py_changed
        assert [m.to_pylist() for m in nat_masks] == [m.to_pylist() for m in py_masks]
        assert len(nat_chunks) == len(py_chunks)
        for nc, pc_chunk in zip(nat_chunks, py_chunks, strict=True):
            assert nc.type == pc_chunk.type
            assert storage_slots(nc) == storage_slots(pc_chunk)

    # Also verify public variant.scrub() matches.
    public = variant.scrub(array, paths, column, shredding=shredding)
    assert public.changed_rows == py_changed
    assert public.changed == (py_changed > 0)
    assert public.changed_mask.to_pylist() == py_mask.to_pylist()
    if py_changed == 0:
        assert public.array is array
    return public


def _assert_parity_blobs(
    metadata: list[bytes | None],
    value: list[bytes | None],
    paths: list[str | tuple[str, ...]],
) -> variant.ScrubbedBlobs:
    normalized = _scrub.normalize_paths(paths)
    py_m, py_v, py_ch = _variant_backend.scrub_blobs(
        metadata, value, normalized, backend="python"
    )
    if NATIVE is not None:
        nat_m, nat_v, nat_ch = _variant_backend.scrub_blobs(
            metadata, value, normalized, backend="native"
        )
        assert (nat_m, nat_v, nat_ch) == (py_m, py_v, py_ch)
    public = variant.scrub_blobs(metadata, value, paths)
    assert (public.metadata, public.value, public.changed) == (py_m, py_v, py_ch)
    assert public.changed_rows == sum(py_ch)
    return public


# -- path validation ----------------------------------------------------------


def test_path_normalization_and_validation():
    assert _scrub.normalize_paths(["email", ("nested", "secret"), ["a", "b", "c"]]) == [
        ("email",),
        ("nested", "secret"),
        ("a", "b", "c"),
    ]
    # Literal dots are never split.
    assert _scrub.normalize_paths(["a.b", ("a.b",), ("a", "b")]) == [
        ("a.b",),
        ("a.b",),
        ("a", "b"),
    ]
    assert _scrub.normalize_paths([]) == []
    # Bare str / bytes / Mapping refused (prevents str-as-Sequence footgun).
    for bad in ("email", b"email", {"email": 1}):
        with pytest.raises(TypeError):
            _scrub.normalize_paths(bad)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="empty"):
        _scrub.normalize_paths([()])
    with pytest.raises(ValueError, match="empty"):
        _scrub.normalize_paths([[]])
    with pytest.raises(TypeError):
        _scrub.normalize_paths([b"email"])  # type: ignore[list-item]
    with pytest.raises(TypeError):
        _scrub.normalize_paths([(123,)])  # type: ignore[list-item]
    with pytest.raises(ValueError, match="UTF-8"):
        _scrub.normalize_paths(["\ud800"])


# -- blob API -----------------------------------------------------------------


def test_scrub_blob_top_level_nested_literal_dots_and_unicode():
    rows = [
        {
            "email": "a@example.com",
            "keep": 1,
            "nested": {"secret": "s1", "ok": True, "deep": {"drop": 2, "stay": 3}},
            "a.b": "literal_dot",
            "a": {"b": "nested_b", "c": "nested_c"},
            "": "empty_key",
            "café": {"日本語": "drop_u", "ok": "yes"},
        },
        {"keep": 2},
        None,
        VARIANT_NULL,
        [1, {"email": "in_array_untouched"}],
    ]
    storage = variant.encode_python(rows).array
    metas = storage.field("metadata").to_pylist()
    vals = storage.field("value").to_pylist()
    # SQL NULL row has empty placeholder in required storage; pass None to scrub_blobs.
    metas[2] = None
    vals[2] = None

    paths: list[str | tuple[str, ...]] = [
        "email",
        ("nested", "secret"),
        ("nested", "deep", "drop"),
        "a.b",
        "",
        ("café", "日本語"),
    ]
    res = _assert_parity_blobs(metas, vals, paths)
    assert res.changed == [True, False, False, False, False]
    assert res.changed_rows == 1
    assert res.metadata[0] is not None and res.value[0] is not None
    # Scrubbed key names must not remain in rebuilt metadata.
    assert b"email" not in res.metadata[0]
    assert b"secret" not in res.metadata[0]
    assert b"a.b" not in res.metadata[0]
    # Single-blob helper matches row 0.
    single = variant.scrub_blob(metas[0], vals[0], paths)  # type: ignore[arg-type]
    assert single.changed is True
    assert (single.metadata, single.value) == (res.metadata[0], res.value[0])
    # Single-blob type validation.
    with pytest.raises(TypeError):
        variant.scrub_blob("not-bytes", vals[0], paths)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        variant.scrub_blob(metas[0], "not-bytes", paths)  # type: ignore[arg-type]
    # Batch length mismatch.
    with pytest.raises(ValueError, match="same length"):
        variant.scrub_blobs(metas[:2], vals[:1], paths)


def test_scrub_blob_preserves_all_variant_primitive_types():
    row = {
        "drop": "bye",
        "null_v": None,
        "b_t": True,
        "b_f": False,
        "i8": -7,
        "i16": 1000,
        "i32": 100_000,
        "i64": 2**50,
        "neg_zero": -0.0,
        "dec4": Decimal("12.34"),
        "dec8": Decimal("1234567890.1234"),
        "dec16": Decimal(123456789012345678901234567890),
        "dt": date(2026, 6, 15),
        "tm": time(12, 34, 56, 789012),
        "ts_ntz": datetime(2026, 6, 15, 12, 34, 56, 123456),
        "ts_utc": datetime(2026, 6, 15, 12, 34, 56, 123456, tzinfo=UTC),
        "raw": b"\x00\x01\xff",
        "long_str": "x" * 100,
        "uid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
    }
    storage = variant.encode_python([row]).array
    _assert_parity_storage(storage, ["drop"])


# -- shredded storage: leaves, residuals, fallbacks, nested structs, arrays ---


SHREDDED_DECL = {
    "type": "object",
    "fields": [
        {"name": "email", "type": "string"},
        {"name": "count", "type": "int64"},
        {"name": "score", "type": "double"},
        {"name": "flag", "type": "boolean"},
        {"name": "uid", "type": "uuid"},
        {"name": "amount", "type": "decimal8", "precision": 18, "scale": 2},
        {"name": "when", "type": "timestamptz"},
        {
            "name": "nested",
            "type": "object",
            "fields": [
                {"name": "token", "type": "string"},
                {"name": "keep", "type": "int64"},
                {
                    "name": "inner",
                    "type": "object",
                    "fields": [{"name": "pin", "type": "string"}],
                },
            ],
        },
        {
            "name": "items",
            "type": "array",
            "element": {
                "type": "object",
                "fields": [{"name": "id", "type": "int64"}],
            },
        },
        {"name": "dyn", "type": "variant"},
    ],
}


def test_scrub_shredded_leaves_residuals_fallbacks_nested_and_lists():
    u1 = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
    u2 = uuid.UUID("ffeeddcc-bbaa-9988-7766-554433221100")
    ts = datetime(2026, 12, 16, 10, 20, 30, tzinfo=UTC)
    rows = [
        # Row 0: shredded email + uid + nested shredded token + nested residual + list with residual + dyn + root residual
        {
            "email": "alice@example.com",
            "count": 10,
            "score": -0.0,
            "flag": True,
            "uid": u1,
            "amount": Decimal("42.50"),
            "when": ts,
            "nested": {
                "token": "tok-1",
                "keep": 7,
                "inner": {"pin": "9999", "extra_drop": "x", "extra_keep": "y"},
                "sub_secret": "s1",
            },
            "items": [{"id": 1, "extra_in_list": "keep_me"}],
            "dyn": {"secret": "d1", "ok": 123},
            "root_secret": "r1",
            "root_keep": "rk",
        },
        # Row 1: declared shredded field "email" holding type-mismatched int in email.value!
        {
            "email": 999,
            "uid": u2,
            "nested": {"keep": 20},
            "root_secret": "r2",
        },
        # Row 2: declared shredded field "email" holding nested object in email.value!
        {
            "email": {"sub": "drop_sub", "stay": "keep_sub"},
            "nested": "not_an_object",
        },
        # Row 3: declared shredded field "email" holding Variant null in email.value!
        {
            "email": None,
            "nested": {"token": None, "keep": 30},
        },
        # Row 4: clean row (nothing matches)
        {
            "count": 5,
            "nested": {"keep": 40},
            "items": [{"id": 2, "tag": "ok"}],
        },
        # Row 5: SQL NULL
        None,
        # Row 6: top-level non-object (array) in shredded object storage
        [1, 2, {"email": "not_targeted"}],
        # Row 7: all fields removed -> empty object {}
        {
            "email": "gone@example.com",
            "root_secret": "gone",
        },
    ]
    storage = variant.encode_python(rows, shredding=SHREDDED_DECL).array

    # Scrub nested paths first (keeps email where scalar, scrubs email.sub where object).
    res1 = _assert_parity_storage(
        storage,
        [
            ("email", "sub"),
            ("nested", "token"),
            ("nested", "sub_secret"),
            ("nested", "inner", "pin"),
            ("nested", "inner", "extra_drop"),
            ("dyn", "secret"),
            "root_secret",
        ],
        shredding=SHREDDED_DECL,
    )
    assert res1.changed_mask.to_pylist() == [
        True,
        True,
        True,
        True,
        False,
        False,
        False,
        True,
    ]

    # Now scrub whole top-level shredded fields: email, uid, items!
    res2 = _assert_parity_storage(
        res1.array,
        ["email", "uid", "items"],
        shredding=SHREDDED_DECL,
    )
    assert res2.changed_rows == 6  # rows 0, 1, 2, 3, 4, 7
    assert res2.changed_mask.to_pylist() == [
        True,
        True,
        True,
        True,
        True,
        False,
        False,
        True,
    ]

    # Confirm scrubbed string bytes do NOT remain in Arrow buffers!
    email_typed = res2.array.field("typed_value").field("email").field("typed_value")
    assert email_typed.null_count == len(rows)
    assert b"alice@example.com" not in email_typed.buffers()[2].to_pybytes()
    assert b"gone@example.com" not in email_typed.buffers()[2].to_pybytes()

    # Confirm clean re-scrub is a no-op returning original array.
    res3 = _assert_parity_storage(
        res2.array,
        ["email", "uid", "items", ("nested", "token"), "root_secret"],
        shredding=SHREDDED_DECL,
    )
    assert res3.changed is False
    assert res3.changed_rows == 0
    assert res3.array is res2.array


def test_scrub_chunked_and_sliced_and_alternate_arrow_layouts():
    decl = {
        "type": "object",
        "fields": [
            {"name": "s", "type": "string"},
            {
                "name": "l",
                "type": "array",
                "element": {
                    "type": "object",
                    "fields": [{"name": "x", "type": "int64"}],
                },
            },
        ],
    }
    rows = [
        json.dumps({"s": f"v{i}", "drop": i, "keep": i * 2, "l": [{"x": i, "z": "k"}]})
        for i in range(10)
    ]
    storage = variant.encode_json(rows, shredding=decl).array

    # ChunkedArray (including sliced chunks with non-zero Arrow offsets).
    chunked = pa.chunked_array([storage[:3], storage[3:7], storage[7:]])
    res = _assert_parity_storage(chunked, ["drop", "s"], shredding=decl)
    assert isinstance(res.array, pa.ChunkedArray)
    assert isinstance(res.changed_mask, pa.ChunkedArray)
    assert res.changed_rows == 10

    # Empty ChunkedArray (0 chunks).
    empty_chunked = pa.chunked_array([], type=storage.type)
    res_empty = _assert_parity_storage(empty_chunked, ["drop"], shredding=decl)
    assert res_empty.changed_rows == 0
    assert res_empty.array is empty_chunked

    # LargeBinary / BinaryView / LargeString / LargeList read options.
    alt_type = pa.struct(
        [
            pa.field("metadata", pa.large_binary(), nullable=False),
            pa.field("value", pa.binary_view(), nullable=True),
            pa.field(
                "typed_value",
                pa.struct(
                    [
                        pa.field(
                            "s",
                            pa.struct(
                                [
                                    pa.field("value", pa.binary_view(), nullable=True),
                                    pa.field(
                                        "typed_value", pa.large_string(), nullable=True
                                    ),
                                ]
                            ),
                            nullable=False,
                        ),
                        pa.field(
                            "l",
                            pa.struct(
                                [
                                    pa.field("value", pa.large_binary(), nullable=True),
                                    pa.field(
                                        "typed_value",
                                        pa.large_list(
                                            pa.field(
                                                "element",
                                                storage.type.field("typed_value")
                                                .type.field("l")
                                                .type.field("typed_value")
                                                .type.value_type,
                                                nullable=False,
                                            )
                                        ),
                                        nullable=True,
                                    ),
                                ]
                            ),
                            nullable=False,
                        ),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    alt = storage.cast(alt_type)
    res_alt = _assert_parity_storage(alt, ["drop"], shredding=decl)
    assert res_alt.array.type == alt_type
    assert res_alt.changed_rows == 10


def test_scrub_randomized_differential_native_vs_python():
    rng = random.Random(20261216)
    keys = ["a", "b", "c", "a.b", "email", "secret", "nested", "x", "y", "café", ""]
    decl = {
        "type": "object",
        "fields": [
            {"name": "email", "type": "string"},
            {"name": "a", "type": "int64"},
            {
                "name": "nested",
                "type": "object",
                "fields": [
                    {"name": "secret", "type": "string"},
                    {"name": "b", "type": "double"},
                ],
            },
            {"name": "x", "type": "variant"},
        ],
    }

    def rand_val(depth: int) -> object:
        r = rng.random()
        if depth >= 3 or r < 0.55:
            return rng.choice([None, True, False, 0, -1, 42, 1.5, -0.0, "hi", "s" * 70])
        if r < 0.7:
            return [rand_val(depth + 1) for _ in range(rng.randrange(3))]
        return {rng.choice(keys): rand_val(depth + 1) for _ in range(rng.randrange(5))}

    rows = [None if rng.random() < 0.1 else rand_val(0) for _ in range(300)]
    paths: list[str | tuple[str, ...]] = [
        "email",
        "a.b",
        ("nested", "secret"),
        ("nested", "c"),
        ("x", "secret"),
        ("a", "b"),
        "",
    ]
    for shredding in (None, decl):
        storage = variant.encode_python(rows, shredding=shredding).array
        _assert_parity_storage(storage, paths, shredding=shredding)


# -- fail-closed malformed input tests ----------------------------------------


@pytest.mark.parametrize(
    ("meta", "val", "reason"),
    [
        (b"", b"\x00", "malformed_variant"),
        (b"\x02\x00\x00", b"\x00", "malformed_variant"),
        (b"\x01\x05\x00", b"\x00", "malformed_variant"),
        (b"\x01\x01\x01\x00a", b"\x00", "malformed_variant"),
        (b"\x01\x01\x00\x01\xff", b"\x00", "malformed_variant"),
        (b"\x01\x00\x00", b"", "malformed_variant"),
        (b"\x01\x00\x00", b"\x00\x00", "malformed_variant"),
        (b"\x01\x00\x00", b"\x0c", "malformed_variant"),
        (b"\x01\x00\x00", b"\x54", "malformed_variant"),
        (b"\x01\x00\x00", b"\x05\xff", "malformed_variant"),
        (b"\x01\x00\x00", b"\x20\x27\x01\x00\x00\x00", "malformed_variant"),
        (b"\x01\x00\x00", b"\x20\x00\x00\xca\x9a\x3b", "malformed_variant"),
        (
            b"\x01\x00\x00",
            b"\x44" + struct.pack("<q", 86_400_000_000),
            "malformed_variant",
        ),
        (b"\x01\x00\x00", b"\x02\x01\x00\x00\x01\x00", "malformed_variant"),
        # Duplicate object keys:
        (
            b"\x01\x01\x00\x01a",
            b"\x02\x02\x00\x00\x00\x01\x02\x00\x00",
            "malformed_variant",
        ),
        # Corrupted value INSIDE the exact targeted key being scrubbed:
        (
            b"\x11\x02\x00\x01\x07ksecret",
            b"\x02\x02\x00\x01\x00\x02\x03\x0c\x01\x0c",
            "malformed_variant",
        ),
    ],
)
def test_fail_closed_on_malformed_blobs_and_storage(meta, val, reason):
    backends = ["python", "native"] if NATIVE is not None else ["python"]
    for paths in ([("secret",)], []):
        blob_errors = []
        storage_errors = []
        for backend in backends:
            with pytest.raises(VariantEncodingError) as raised:
                _variant_backend.scrub_blobs([meta], [val], paths, backend=backend)
            err = raised.value
            assert err.reason == reason
            blob_errors.append((err.row, err.reason, err.path, str(err)))

            with pytest.raises(VariantEncodingError) as raised2:
                _variant_backend.scrub_storage(
                    unshredded(meta, val),
                    paths,
                    None,
                    column="c",
                    nullable=True,
                    backend=backend,
                )
            err2 = raised2.value
            assert err2.reason == reason
            storage_errors.append((err2.row, err2.reason, err2.path, str(err2)))
        if len(backends) == 2:
            assert blob_errors[0] == blob_errors[1]
            assert storage_errors[0] == storage_errors[1]


def test_fail_closed_on_shredding_and_column_constraints():
    backends = ["python", "native"] if NATIVE is not None else ["python"]
    # NOT NULL column refuses SQL NULL row.
    col = Column("props", "variant", 1, 0, False)
    storage = variant.encode_json(['{"a":1}', None]).array
    for backend in backends:
        with pytest.raises(VariantEncodingError) as raised:
            _variant_backend.scrub_storage(
                storage,
                [("a",)],
                codec.UNSHREDDED_PLAN,
                column="props",
                nullable=False,
                backend=backend,
            )
        assert (raised.value.row, raised.value.reason) == (1, "sql_null_in_not_null")
    with pytest.raises(VariantEncodingError) as raised:
        variant.scrub(storage, ["a"], col)
    assert (raised.value.row, raised.value.reason) == (1, "sql_null_in_not_null")

    # Shredded field duplicated in residual fails closed even when scrubbing that field.
    a_group = pa.StructArray.from_arrays(
        [pa.array([None], pa.binary()), pa.array([1], pa.int64())],
        fields=[pa.field("value", pa.binary()), pa.field("typed_value", pa.int64())],
    )
    typed = pa.StructArray.from_arrays(
        [a_group], fields=[pa.field("a", a_group.type, nullable=False)]
    )
    bad_dup = pa.StructArray.from_arrays(
        [
            pa.array([b"\x11\x01\x00\x01a"], pa.binary()),
            pa.array([b"\x02\x01\x00\x00\x02\x0c\x02"], pa.binary()),
            typed,
        ],
        fields=[
            pa.field("metadata", pa.binary(), nullable=False),
            pa.field("value", pa.binary()),
            pa.field("typed_value", typed.type),
        ],
    )
    errs = []
    for backend in backends:
        with pytest.raises(VariantEncodingError) as raised:
            _variant_backend.scrub_storage(
                bad_dup, [("a",)], None, column=None, nullable=True, backend=backend
            )
        errs.append((raised.value.row, raised.value.reason, str(raised.value)))
        assert raised.value.reason == "invalid_shredding"
    if len(backends) == 2:
        assert errs[0] == errs[1]

    # Half-null blob pair fails closed.
    for backend in backends:
        with pytest.raises(VariantEncodingError) as raised:
            _variant_backend.scrub_blobs([None], [b"\x00"], [("a",)], backend=backend)
        assert (raised.value.row, raised.value.reason) == (0, "invalid_shredding")
        with pytest.raises(VariantEncodingError) as raised:
            _variant_backend.scrub_blobs(
                [b"\x01\x00\x00"], [None], [("a",)], backend=backend
            )
        assert (raised.value.row, raised.value.reason) == (0, "invalid_shredding")


# -- backend switching & fallback ---------------------------------------------


def test_scrub_backend_switching_and_panic_fallback(monkeypatch):
    storage = variant.encode_json(['{"a":1,"b":2}']).array
    meta = storage.field("metadata").to_pylist()
    val = storage.field("value").to_pylist()

    # Missing native module: auto routes to python, native raises RuntimeError.
    monkeypatch.setattr(_variant_backend, "native", lambda: (None, "not installed"))
    monkeypatch.setattr(_variant_backend, "MODE", "auto")
    monkeypatch.setattr(_variant_backend, "ROUTED", Counter())
    res = variant.scrub(storage, ["a"])
    assert res.changed_rows == 1
    assert variant.to_python(res.array) == [{"b": 2}]
    assert _variant_backend.ROUTED == Counter({("scrub", "unavailable"): 1})

    res_blob = variant.scrub_blobs(meta, val, ["a"])
    assert res_blob.changed == [True]
    assert _variant_backend.ROUTED == Counter({("scrub", "unavailable"): 2})

    monkeypatch.setattr(_variant_backend, "MODE", "native")
    with pytest.raises(RuntimeError, match="not installed"):
        variant.scrub(storage, ["a"])
    with pytest.raises(RuntimeError, match="not installed"):
        variant.scrub_blobs(meta, val, ["a"])

    if NATIVE is None:
        return

    # Panic in native falls back cleanly to Python and counts DECODE_FALLBACKS.
    monkeypatch.undo()
    monkeypatch.setattr(_variant_backend, "_decode_fall_back", REAL_DECODE_FALL_BACK)
    monkeypatch.setattr(_variant_backend, "DECODE_FALLBACKS", Counter())

    def boom(*args, **kwargs):
        raise NATIVE.PanicException("boom")

    monkeypatch.setattr(NATIVE, "scrub_storage", boom)
    monkeypatch.setattr(NATIVE, "scrub_blobs", boom)
    res2 = variant.scrub(storage, ["a"])
    assert res2.changed_rows == 1
    assert variant.to_python(res2.array) == [{"b": 2}]
    res_b2 = variant.scrub_blobs(meta, val, ["a"])
    assert res_b2.changed == [True]
    assert _variant_backend.DECODE_FALLBACKS == Counter(panic=2)


def test_scrub_env_var_modes_and_parquet_roundtrip():
    # Verify PYHOGLAKE_VARIANT_CODEC=auto|native|python all work identically in fresh processes.
    script = (
        "import pyhoglake.variant as v; "
        "decl = {'type': 'object', 'fields': [{'name': 'email', 'type': 'string'}]}; "
        'arr = v.encode_json([\'{"email":"a@b.com","n":{"s":1,"k":2}}\'], shredding=decl).array; '
        "res = v.scrub(arr, ['email', ('n', 's')], shredding=decl); "
        "assert res.changed_rows == 1; "
        "assert v.to_python(res.array, shredding=decl) == [{'n': {'k': 2}}]; "
        "v.verify(res.array, shredding=decl)"
    )
    modes = ["auto", "python"] + (["native"] if NATIVE is not None else [])
    for mode in modes:
        proc = subprocess.run(
            [sys.executable, "-c", script],
            check=False,
            capture_output=True,
            text=True,
            env={**os.environ, _variant_backend.ENV: mode},
        )
        assert proc.returncode == 0, f"mode={mode}: {proc.stderr}"

    # Verify scrubbed shredded storage writes to Parquet and reads back cleanly.
    col = Column(
        "props", "variant", 1, 0, True, type_params={"shredding": SHREDDED_DECL}
    )
    rows = [
        {
            "email": "drop@example.com",
            "count": 7,
            "score": 1.25,
            "flag": False,
            "uid": uuid.UUID("11223344-5566-7788-99aa-bbccddeeff00"),
            "amount": Decimal("19.99"),
            "when": datetime(2026, 12, 16, 0, 0, 0, tzinfo=UTC),
            "nested": {"token": "t-drop", "keep": 1},
            "items": [{"id": 9, "note": "keep"}],
            "dyn": {"secret": "s-drop", "ok": True},
            "extra_drop": "x",
        },
        {
            "nested": {"token": "only_token"},
        },
    ]
    storage = variant.encode_python(rows, col).array
    scrubbed = _assert_parity_storage(
        storage,
        ["email", ("nested", "token"), ("dyn", "secret"), "extra_drop"],
        column=col,
    )
    field = pa.field("props", scrubbed.array.type, metadata={b"PARQUET:field_id": b"1"})
    table = pa.Table.from_arrays([scrubbed.array], schema=pa.schema([field]))
    written = write_variant_parquet(table, [col])
    read_back = pq.read_table(pa.BufferReader(written.body)).column("props")
    variant.verify(read_back, col, canonical=True)
    decoded = variant.to_python(read_back, col)
    assert decoded[1] == {"nested": {}}
    assert "email" not in decoded[0]
    assert "token" not in decoded[0]["nested"]
    assert decoded[0]["nested"]["keep"] == 1
    assert decoded[0]["dyn"] == {"ok": True}
    assert decoded[0]["items"] == [{"id": 9, "note": "keep"}]


def test_scrub_all_shredded_leaf_types_and_optional_field_groups():
    decl = {
        "type": "object",
        "fields": [
            {"name": "b", "type": "boolean"},
            {"name": "i8", "type": "int8"},
            {"name": "i16", "type": "int16"},
            {"name": "i32", "type": "int32"},
            {"name": "i64", "type": "int64"},
            {"name": "f64", "type": "double"},
            {"name": "s", "type": "string"},
            {"name": "bin", "type": "binary"},
            {"name": "d4", "type": "decimal4", "precision": 9, "scale": 2},
            {"name": "d8", "type": "decimal8", "precision": 18, "scale": 4},
            {"name": "d16", "type": "decimal16", "precision": 38, "scale": 0},
            {"name": "dt", "type": "date"},
            {"name": "tm", "type": "time"},
            {"name": "ts", "type": "timestamp"},
            {"name": "tsz", "type": "timestamptz"},
            {"name": "u", "type": "uuid"},
        ],
    }
    full = {
        "b": True,
        "i8": 5,
        "i16": 500,
        "i32": 50000,
        "i64": 2**40,
        "f64": -0.0,
        "s": "secret",
        "bin": b"\xde\xad",
        "d4": Decimal("12.34"),
        "d8": Decimal("123456.7890"),
        "d16": Decimal(1234567890123456789012345),
        "dt": date(2026, 1, 2),
        "tm": time(1, 2, 3, 4),
        "ts": datetime(2026, 1, 2, 3, 4, 5),
        "tsz": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        "u": uuid.UUID("abcdef01-2345-6789-abcd-ef0123456789"),
    }
    storage = variant.encode_python([full, full], shredding=decl).array
    # Remove half the leaf types, keep the other half (exercises both cleared and kept paths for every type family).
    _assert_parity_storage(
        storage,
        ["b", "i8", "i32", "f64", "s", "d4", "d16", "tm", "tsz", "u"],
        shredding=decl,
    )
    _assert_parity_storage(
        storage,
        ["i16", "i64", "bin", "d8", "dt", "ts"],
        shredding=decl,
    )

    # Optional field group (DuckDB-style nullable field struct where row 0's group is null).
    opt_a = pa.StructArray.from_arrays(
        [pa.array([None, None], pa.binary()), pa.array([None, "drop"], pa.string())],
        fields=[pa.field("value", pa.binary()), pa.field("typed_value", pa.string())],
        mask=pa.array([True, False]),
    )
    opt_typed = pa.StructArray.from_arrays(
        [opt_a], fields=[pa.field("a", opt_a.type, nullable=True)]
    )
    opt_storage = pa.StructArray.from_arrays(
        [
            pa.array([b"\x11\x01\x00\x01b", b"\x11\x02\x00\x01\x02ab"], pa.binary()),
            pa.array(
                [b"\x02\x01\x00\x00\x02\x0c\x01", b"\x02\x01\x01\x00\x02\x0c\x02"],
                pa.binary(),
            ),
            opt_typed,
        ],
        fields=[
            pa.field("metadata", pa.binary(), nullable=False),
            pa.field("value", pa.binary()),
            pa.field("typed_value", opt_typed.type),
        ],
    )
    res_opt = _assert_parity_storage(opt_storage, ["a"], check_verify=False)
    assert res_opt.changed_mask.to_pylist() == [False, True]
    assert variant.to_python(res_opt.array) == [{"b": 1}, {"b": 2}]
