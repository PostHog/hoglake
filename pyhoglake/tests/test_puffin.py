"""Unit, property, and cross-implementation conformance tests for ``pyhoglake.puffin``."""

from __future__ import annotations

import enum
import importlib.util
import json
import struct
import zlib
from pathlib import Path

import pyarrow as pa
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from pyhoglake import puffin
from pyhoglake.errors import HoglakeError
from pyhoglake.puffin import (
    DELETION_VECTOR_BLOB_TYPE,
    DELETION_VECTOR_MAGIC,
    MAX_POSITION,
    PUFFIN_MAGIC,
    DeletionVector,
    DeletionVectorSupersetError,
    PuffinFormatError,
    assert_superset,
    decode_blob,
    encode_blob,
    read_puffin,
    union_deletion_vectors,
    write_puffin,
)

VECTORS_DIR = Path(__file__).parent / "vectors"
VECTOR_PATH = VECTORS_DIR / "puffin_dv_vectors.json"
DOC = json.loads(VECTOR_PATH.read_text(encoding="utf-8"))

#: Pinned exactly so a vector lost to a bad merge fails instead of shrinking
#: coverage silently. Keep in step with PuffinDvVectorFile.EXPECTED_COUNT on
#: the Kotlin side.
EXPECTED_VECTOR_COUNT = 31

FUZZ_CORPUS_DIR = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "src"
    / "test"
    / "resources"
    / "com"
    / "posthog"
    / "hoglake"
    / "fuzz"
    / "PuffinDeletionVectorFuzzTestInputs"
    / "readRefusesLoudlyOrDecodesDeterministically"
)


def _generator():
    spec = importlib.util.spec_from_file_location(
        "regen_puffin_dv_vectors", VECTORS_DIR / "regen_puffin_dv_vectors.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _expand_case_positions(case: dict) -> list[int]:
    out = list(case["positions"])
    for r in case["ranges"]:
        out.extend(range(r["start"], r["stop"], r["step"]))
    return sorted(set(out))


def _wrap_raw_vector(
    vector: bytes,
    *,
    cardinality: int | str | None = 0,
    referenced_data_file: object = None,
    include_ref: bool = False,
    compression_codec: object = None,
    blobs_override: object = None,
    footer_flags: int = 0,
) -> bytes:
    checksummed = DELETION_VECTOR_MAGIC + vector
    crc = zlib.crc32(checksummed) & 0xFFFF_FFFF
    blob = struct.pack(">I", len(checksummed)) + checksummed + struct.pack(">I", crc)

    props: dict[str, object] = {}
    if cardinality is not None:
        props["cardinality"] = (
            str(cardinality) if isinstance(cardinality, int) else cardinality
        )
    if include_ref:
        props["referenced-data-file"] = referenced_data_file

    dv_entry: dict[str, object] = {
        "type": DELETION_VECTOR_BLOB_TYPE,
        "fields": [],
        "snapshot-id": -1,
        "sequence-number": -1,
        "offset": 4,
        "length": len(blob),
        "properties": props,
    }
    if compression_codec is not None:
        dv_entry["compression-codec"] = compression_codec

    footer_obj: dict[str, object] = {
        "blobs": [dv_entry] if blobs_override is None else blobs_override,
        "properties": {"created-by": "test"},
    }
    payload = json.dumps(footer_obj, separators=(",", ":")).encode("utf-8")
    return (
        PUFFIN_MAGIC
        + blob
        + PUFFIN_MAGIC
        + payload
        + struct.pack("<II", len(payload), footer_flags)
        + PUFFIN_MAGIC
    )


# -- shared cross-implementation vectors ------------------------------------


def test_vector_file_matches_generator():
    on_disk = json.loads(VECTOR_PATH.read_text(encoding="utf-8"))
    assert on_disk == json.loads(json.dumps(_generator().build()))


def test_vector_file_header_and_count():
    assert DOC["format"] == "hoglake-puffin-dv-vectors"
    assert DOC["version"] == 1
    assert _generator().vector_count(DOC) == EXPECTED_VECTOR_COUNT
    valid_ids = [c["id"] for c in DOC["valid_cases"]]
    invalid_ids = [c["id"] for c in DOC["invalid_cases"]]
    assert len(set(valid_ids)) == len(valid_ids)
    assert len(set(invalid_ids)) == len(invalid_ids)


@pytest.mark.parametrize("case", DOC["valid_cases"], ids=lambda c: c["id"])
def test_shared_valid_vector_roundtrips(case):
    raw = bytes.fromhex(case["puffin_hex"])
    expected_positions = _expand_case_positions(case)

    dv = read_puffin(raw)
    assert dv.cardinality == case["cardinality"] == len(expected_positions)
    assert dv.referenced_data_file == case["referenced_data_file"]
    assert list(dv) == expected_positions
    for pos in expected_positions:
        assert pos in dv
    for absent in case["absent_samples"]:
        assert absent not in dv

    reencoded = write_puffin(
        dv,
        referenced_data_file=case["referenced_data_file"],
        snapshot_id=case["snapshot_id"],
        sequence_number=case["sequence_number"],
        run_optimize=case["run_optimize"],
    )
    assert reencoded == raw


@pytest.mark.parametrize("case", DOC["invalid_cases"], ids=lambda c: c["id"])
def test_shared_invalid_vector_fails_closed(case):
    raw = bytes.fromhex(case["puffin_hex"])
    with pytest.raises(PuffinFormatError):
        read_puffin(raw)


# -- real JVM RoaringBitmap fuzz corpus conformance -------------------------


def test_jvm_fuzz_corpus_valid_files_decode_and_match_blob_bytes():
    """Verify real Puffin files written by Java RoaringBitmap in the server
    test corpus decode identically and produce identical 64-bit roaring blobs."""
    expected = {
        "dv_empty": [],
        "dv_small": [0, 1, 2, 41],
        "dv_high_buckets": [7, (1 << 32) + 3, (5 << 32) + 9],
    }
    for name, positions in expected.items():
        raw = (FUZZ_CORPUS_DIR / name).read_bytes()
        dv = read_puffin(raw)
        assert dv.cardinality == len(positions)
        assert list(dv) == positions
        assert dv.referenced_data_file is None

        # Compare raw deletion-vector-v1 blob byte-for-byte with our encoder.
        payload_size = struct.unpack_from("<i", raw, len(raw) - 12)[0]
        blob_end = len(raw) - 12 - payload_size - 4
        jvm_blob = raw[4:blob_end]
        assert encode_blob(positions, run_optimize=False) == jvm_blob
        # For these sparse inputs, run_optimize=True chooses array too -> exact match.
        assert encode_blob(positions, run_optimize=True) == jvm_blob


def test_jvm_fuzz_corpus_corrupt_and_crash_files_are_refused():
    corrupt = (FUZZ_CORPUS_DIR / "dv_corrupt_crc").read_bytes()
    # FuzzSeedGenerator flips byte 10 (inside the 4-byte DV magic at offset 8..11).
    with pytest.raises(PuffinFormatError, match="magic"):
        read_puffin(corrupt)

    crash_83 = (FUZZ_CORPUS_DIR / "crash-1c1d87ae").read_bytes()
    with pytest.raises(PuffinFormatError, match="container count -50331647"):
        read_puffin(crash_83)


# -- container representations & encoding boundaries ------------------------


def test_empty_deletion_vector_behavior():
    dv = DeletionVector.empty(referenced_data_file="s3://b/f.parquet")
    assert dv.cardinality == 0
    assert len(dv) == 0
    assert not dv
    assert list(dv) == []
    assert 0 not in dv
    assert dv.referenced_data_file == "s3://b/f.parquet"

    raw = dv.to_puffin()
    decoded = DeletionVector.from_puffin(raw)
    assert decoded == dv
    assert decoded.referenced_data_file == "s3://b/f.parquet"
    assert decoded.cardinality == 0


def test_array_bitmap_threshold_4096_vs_4097():
    # 4096 non-contiguous elements -> array container (8192 bytes payload, cookie 12346)
    arr_positions = [2 * i for i in range(4096)]
    dv_arr = DeletionVector.from_positions(arr_positions)
    assert isinstance(dv_arr._chunks[0], frozenset)
    blob_arr = encode_blob(dv_arr, run_optimize=True)
    # 4(len) + 4(magic) + 8(buckets) + 4(key) + 4(cookie=12346) + 4(size=1) + 4(desc) + 4(offset) + 8192(array) + 4(crc)
    assert len(blob_arr) == 4 + 4 + 8 + 4 + 4 + 4 + 4 + 4 + 8192 + 4
    assert struct.unpack_from("<I", blob_arr, 20)[0] == 12346
    assert decode_blob(blob_arr) == dv_arr

    # 4097 non-contiguous elements -> bitmap container (8192 bytes payload, cookie 12346)
    bmp_positions = [2 * i for i in range(4097)]
    dv_bmp = DeletionVector.from_positions(bmp_positions)
    assert isinstance(dv_bmp._chunks[0], int)
    blob_bmp = encode_blob(dv_bmp, run_optimize=True)
    assert len(blob_bmp) == 4 + 4 + 8 + 4 + 4 + 4 + 4 + 4 + 8192 + 4
    assert struct.unpack_from("<I", blob_bmp, 20)[0] == 12346
    assert decode_blob(blob_bmp) == dv_bmp
    assert 8192 in decode_blob(blob_bmp)
    assert 8193 not in decode_blob(blob_bmp)


def test_run_container_encoding_threshold_and_offset_header_switch():
    # 3 contiguous ints: array is 6 bytes, run is 2+4=6 bytes -> stays array (cookie 12346)
    blob_3 = encode_blob([10, 11, 12], run_optimize=True)
    assert struct.unpack_from("<I", blob_3, 20)[0] == 12346

    # 4 contiguous ints: array is 8 bytes, run is 6 bytes -> switches to run (cookie 12347, no offset header)
    blob_4 = encode_blob([10, 11, 12, 13], run_optimize=True)
    cookie_4 = struct.unpack_from("<I", blob_4, 20)[0]
    assert (cookie_4 & 0xFFFF) == 12347
    assert (cookie_4 >> 16) == 0  # 1 container
    # 4(len) + 4(magic) + 8(buckets) + 4(key) + 4(cookie) + 1(bitset) + 4(desc) + 6(run) + 4(crc) = 39
    assert len(blob_4) == 39
    assert list(decode_blob(blob_4)) == [10, 11, 12, 13]

    # 3 containers with runs (< 4): no offset header
    pos_3c = list(range(10)) + list(range(65536, 65546)) + list(range(131072, 131082))
    blob_3c = encode_blob(pos_3c, run_optimize=True)
    # 4(len)+4(magic)+8(buckets)+4(key)+4(cookie)+1(bitset)+12(desc)+18(3*6 runs)+4(crc) = 59
    assert len(blob_3c) == 59
    assert list(decode_blob(blob_3c)) == pos_3c

    # 4 containers with runs (>= 4): includes 16-byte offset header
    pos_4c = pos_3c + list(range(196608, 196618))
    blob_4c = encode_blob(pos_4c, run_optimize=True)
    # 4(len)+4(magic)+8(buckets)+4(key)+4(cookie)+1(bitset)+16(desc)+16(offsets)+24(4*6 runs)+4(crc) = 85
    assert len(blob_4c) == 85
    assert list(decode_blob(blob_4c)) == pos_4c


def test_full_16bit_container_bitmap_and_run_roundtrip():
    full = list(range(65536))
    dv = DeletionVector.from_positions(full)
    assert dv.cardinality == 65536

    # Run-optimized: 1 run (0, 65535) -> tiny!
    puffin_run = write_puffin(dv, run_optimize=True)
    assert len(puffin_run) <= 256
    decoded_run = read_puffin(puffin_run)
    assert decoded_run == dv
    assert 0 in decoded_run
    assert 65535 in decoded_run
    assert 65536 not in decoded_run

    # Unoptimized: full 8192-byte bitmap container
    puffin_bmp = write_puffin(dv, run_optimize=False)
    assert len(puffin_bmp) > 8192
    decoded_bmp = read_puffin(puffin_bmp)
    assert decoded_bmp == dv


def test_multi_key_high32_boundaries_and_sorted_order():
    positions = [
        MAX_POSITION,
        (1 << 32) + 0xFFFF_FFFF,
        (1 << 32),
        0xFFFF_FFFF,
        0x8000_0000,
        0x7FFF_FFFF,
        65536,
        65535,
        0,
    ]
    dv = DeletionVector.from_positions(positions)
    assert list(dv) == sorted(positions)
    raw = write_puffin(dv, referenced_data_file="s3://bucket/data.parquet")
    decoded = read_puffin(raw)
    assert decoded == dv
    assert list(decoded) == sorted(positions)
    assert decoded.referenced_data_file == "s3://bucket/data.parquet"


def test_accepts_bytes_bytearray_memoryview_and_integer_likes():
    class _NumpyLike:
        def __index__(self) -> int:
            return 7

    class _RowEnum(enum.IntEnum):
        TEN = 10

    dv = DeletionVector.from_positions(
        [0, _NumpyLike(), _RowEnum.TEN, pa.scalar(42, pa.int64())]
    )
    assert list(dv) == [0, 7, 10, 42]
    assert _NumpyLike() in dv
    assert _RowEnum.TEN in dv
    assert pa.scalar(42, pa.int64()) in dv
    assert True not in dv
    assert False not in dv
    assert -1 not in dv
    assert (MAX_POSITION + 1) not in dv
    assert "7" not in dv

    raw = write_puffin(dv)
    assert read_puffin(bytearray(raw)) == dv
    assert read_puffin(memoryview(raw)) == dv
    blob = encode_blob(dv)
    assert decode_blob(bytearray(blob)) == dv
    assert decode_blob(memoryview(blob)) == dv


def test_invalid_position_and_argument_types_refused():
    for bad_pos in (-1, -100, MAX_POSITION + 1, 1 << 64):
        with pytest.raises(ValueError, match="outside valid range"):
            DeletionVector.from_positions([bad_pos])

    for bad_type in (True, False, 1.0, "1", None):
        with pytest.raises(TypeError, match="must be an int"):
            DeletionVector.from_positions([bad_type])  # type: ignore[list-item]

    with pytest.raises(TypeError, match="expected bytes"):
        read_puffin("not-bytes")  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="expected bytes"):
        decode_blob("not-bytes")  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="referenced_data_file"):
        write_puffin([1], referenced_data_file=123)  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="snapshot_id"):
        write_puffin([1], snapshot_id=True)

    with pytest.raises(TypeError, match="sequence_number"):
        write_puffin([1], sequence_number="0")  # type: ignore[arg-type]


# -- union & assert_superset ------------------------------------------------


def test_union_across_array_bitmap_promotion_and_buckets():
    # Exact 4096 boundary: union stays frozenset and equals from_positions
    half1 = DeletionVector.from_positions(range(2048))
    half2 = DeletionVector.from_positions(range(2048, 4096))
    at_4096 = union_deletion_vectors(half1, half2)
    assert isinstance(at_4096._chunks[0], frozenset)
    assert at_4096 == DeletionVector.from_positions(range(4096))

    # 4097 crosses threshold -> promotes to dense int bitmask and equals from_positions
    at_4097 = union_deletion_vectors(at_4096, [4096])
    assert isinstance(at_4097._chunks[0], int)
    assert at_4097 == DeletionVector.from_positions(range(4097))

    # Two sparse arrays whose union crosses 4096 -> promotes to dense bitmap!
    a = DeletionVector.from_positions(range(4000))
    b = DeletionVector.from_positions(range(2000, 6000))
    assert isinstance(a._chunks[0], frozenset)
    assert isinstance(b._chunks[0], frozenset)

    u = union_deletion_vectors(a, b)
    assert u.cardinality == 6000
    assert isinstance(u._chunks[0], int)
    assert list(u) == list(range(6000))
    assert (a | b) == u

    # Union dense bitmap + sparse array across multiple high-32 buckets
    c = DeletionVector.from_positions([65535, (1 << 32) + 5])
    u2 = union_deletion_vectors(u, c)
    assert u2.cardinality == 6002
    assert 65535 in u2
    assert (1 << 32) + 5 in u2
    assert_superset(u2, a)
    assert_superset(u2, b)
    assert_superset(u2, c)
    assert_superset(u2, u)


def test_union_preserves_or_rejects_conflicting_referenced_data_file():
    a = DeletionVector.from_positions(
        [1, 2], referenced_data_file="s3://b/file1.parquet"
    )
    b = DeletionVector.from_positions([2, 3])
    c = DeletionVector.from_positions(
        [3, 4], referenced_data_file="s3://b/file1.parquet"
    )
    d = DeletionVector.from_positions([5], referenced_data_file="s3://b/file2.parquet")

    assert a.union(b).referenced_data_file == "s3://b/file1.parquet"
    assert a.union(c).referenced_data_file == "s3://b/file1.parquet"
    assert (
        b.union(b, referenced_data_file="s3://b/out.parquet").referenced_data_file
        == "s3://b/out.parquet"
    )

    with pytest.raises(ValueError, match="different data files"):
        a.union(d)


def test_assert_superset_passes_and_fails_with_diagnostics():
    existing = DeletionVector.from_positions([0, 5, 10, (1 << 32) + 7])
    added = DeletionVector.from_positions([5, 11, (2 << 32) + 1])
    merged = union_deletion_vectors(existing, added)

    # Exact pass cases
    assert_superset(merged, existing)
    assert_superset(merged, added)
    assert_superset(existing, existing)
    assert_superset(existing, [])
    assert_superset([], [])
    assert merged.issuperset(existing)
    assert not existing.issuperset(merged)

    # Missing positions across array + missing chunk -> rich diagnostics
    with pytest.raises(DeletionVectorSupersetError) as exc_info:
        assert_superset(existing, merged)
    err = exc_info.value
    assert isinstance(err, HoglakeError)
    assert err.missing_count == 2
    assert err.superset_cardinality == 4
    assert err.subset_cardinality == 6
    assert err.sample_missing == (11, (2 << 32) + 1)
    assert "2 of 6" in str(err)

    # Same cardinality or larger cardinality but missing a required position MUST still fail!
    # (Server checks only delete_count >= old_delete_count; client must catch dropped positions.)
    larger_but_missing = DeletionVector.from_positions(
        [0, 5, 100, 101, 102, (1 << 32) + 7]
    )
    assert larger_but_missing.cardinality > existing.cardinality
    with pytest.raises(DeletionVectorSupersetError) as exc_info2:
        assert_superset(larger_but_missing, existing)
    assert exc_info2.value.missing_count == 1
    assert exc_info2.value.sample_missing == (10,)


def test_assert_superset_dense_bitmap_combinations():
    dense_full = DeletionVector.from_positions(range(5000))
    dense_missing_three = DeletionVector.from_positions(
        [i for i in range(5000) if i not in (10, 2500, 4999)]
    )
    sparse_inside = DeletionVector.from_positions([0, 10, 4999])
    sparse_outside = DeletionVector.from_positions([0, 10, 5000])

    assert_superset(dense_full, sparse_inside)
    assert_superset(dense_full, dense_missing_three)

    # Dense superset missing sparse element
    with pytest.raises(DeletionVectorSupersetError) as e1:
        assert_superset(dense_full, sparse_outside)
    assert e1.value.missing_count == 1
    assert e1.value.sample_missing == (5000,)

    # Dense superset missing dense elements
    with pytest.raises(DeletionVectorSupersetError) as e2:
        assert_superset(dense_missing_three, dense_full)
    assert e2.value.missing_count == 3
    assert e2.value.sample_missing == (10, 2500, 4999)

    # Sparse superset vs dense subset (more than 5 missing -> sample capped at 5)
    with pytest.raises(DeletionVectorSupersetError) as e3:
        assert_superset(sparse_inside, dense_full)
    assert e3.value.missing_count == 4997
    assert e3.value.sample_missing == (1, 2, 3, 4, 5)


# -- exhaustive fail-closed corruption tests --------------------------------


def test_puffin_container_fail_closed_cases():
    valid = write_puffin([1, 2, 3], referenced_data_file="s3://b/f.parquet")

    # max_bytes ceiling
    with pytest.raises(PuffinFormatError, match="exceeding limit"):
        read_puffin(valid, max_bytes=len(valid) - 1)

    # Compressed footer flag gives explicit compressed refusal (not generic unknown flag)
    compressed_flag = bytearray(valid)
    compressed_flag[-8] = 1
    with pytest.raises(PuffinFormatError, match="compressed"):
        read_puffin(compressed_flag)

    # Silent value-bit flip and CRC-bit flip keep roaring structurally valid;
    # only the CRC-32 check catches them.
    valid_blob = bytearray(encode_blob([1, 2, 3]))
    bad_crc_byte = bytearray(valid_blob)
    bad_crc_byte[-1] ^= 0x01
    with pytest.raises(PuffinFormatError, match="CRC"):
        decode_blob(bad_crc_byte)

    flipped_value = bytearray(valid_blob)
    # Last 2 bytes before trailing 4-byte CRC hold value 3 (0x0003 LE) -> flip to 7
    flipped_value[-6] ^= 0x04
    with pytest.raises(PuffinFormatError, match="CRC"):
        decode_blob(flipped_value)

    # Truncated at every prefix length
    for cut in (0, 3, 4, 19, len(valid) - 1, len(valid) - 12):
        with pytest.raises(PuffinFormatError):
            read_puffin(valid[:cut])

    # Non-UTF8 / non-JSON / non-object footer
    for bad_payload in (b"\xff\xfe", b"{not json", b"[]", b'{"properties":{}}'):
        raw = (
            PUFFIN_MAGIC
            + PUFFIN_MAGIC
            + bad_payload
            + struct.pack("<II", len(bad_payload), 0)
            + PUFFIN_MAGIC
        )
        with pytest.raises(PuffinFormatError):
            read_puffin(raw)

    # Blob entry shape errors
    for bad_blobs in (
        ["not-an-object"],
        [{"offset": 4, "length": 20}],  # missing type
        [{"type": 123, "offset": 4, "length": 20}],  # non-string type
        [
            {"type": "apache-datasketches-theta-v1", "offset": 4, "length": 20}
        ],  # wrong blob type
        [
            {"type": DELETION_VECTOR_BLOB_TYPE, "offset": True, "length": 20}
        ],  # bool offset
        [
            {"type": DELETION_VECTOR_BLOB_TYPE, "offset": 4, "length": False}
        ],  # bool length
        [{"type": DELETION_VECTOR_BLOB_TYPE, "offset": 3, "length": 20}],  # offset < 4
        [{"type": DELETION_VECTOR_BLOB_TYPE, "offset": 4, "length": 11}],  # length < 12
        [
            {"type": DELETION_VECTOR_BLOB_TYPE, "offset": 4, "length": 9999}
        ],  # past blob section
        [
            {
                "type": DELETION_VECTOR_BLOB_TYPE,
                "offset": 4,
                "length": 20,
                "properties": [],
            }
        ],
    ):
        with pytest.raises(PuffinFormatError):
            read_puffin(_wrap_raw_vector(b"\x00" * 8, blobs_override=bad_blobs))

    # Footer cardinality mismatch or invalid cardinality string
    with pytest.raises(PuffinFormatError, match="cardinality mismatch"):
        read_puffin(_wrap_raw_vector(b"\x00" * 8, cardinality=5))
    for bad_card in ("-1", "01", " 0", "abc"):
        with pytest.raises(PuffinFormatError, match="cardinality"):
            read_puffin(_wrap_raw_vector(b"\x00" * 8, cardinality=bad_card))

    # Non-string referenced-data-file property
    with pytest.raises(PuffinFormatError, match="referenced-data-file"):
        read_puffin(
            _wrap_raw_vector(
                b"\x00" * 8,
                cardinality=0,
                referenced_data_file=42,
                include_ref=True,
            )
        )

    # Extra non-DV blob alongside one valid DV blob IS permitted by Iceberg Puffin v1
    valid_vec = b"\x00" * 8
    checksummed = DELETION_VECTOR_MAGIC + valid_vec
    blob_len = 4 + len(checksummed) + 4
    with_extra_other_blob = _wrap_raw_vector(
        valid_vec,
        blobs_override=[
            {
                "type": "other-stat-v1",
                "fields": [],
                "snapshot-id": 0,
                "sequence-number": 0,
                "offset": 4,
                "length": 0,
            },
            {
                "type": DELETION_VECTOR_BLOB_TYPE,
                "fields": [],
                "snapshot-id": 0,
                "sequence-number": 0,
                "offset": 4,
                "length": blob_len,
                "properties": {"cardinality": "0"},
            },
        ],
    )
    assert read_puffin(with_extra_other_blob).cardinality == 0


def test_blob_and_roaring_fail_closed_cases():
    # Blob too small
    with pytest.raises(PuffinFormatError, match="too small"):
        decode_blob(b"\x00" * 11)

    # Truncated bucket count (valid length & CRC around <8 bytes vector)
    with pytest.raises(PuffinFormatError, match="bucket count"):
        read_puffin(_wrap_raw_vector(b"\x00" * 7, cardinality=None))

    # Huge bucket count DoS check (exceeds remaining bytes and int32 ceiling)
    with pytest.raises(PuffinFormatError, match="implausible"):
        read_puffin(_wrap_raw_vector(struct.pack("<Q", (1 << 31)), cardinality=None))
    with pytest.raises(PuffinFormatError, match="exceeds remaining"):
        read_puffin(_wrap_raw_vector(struct.pack("<Q", 100), cardinality=None))

    # Negative high-32 bucket key
    empty_r32 = struct.pack("<II", 12346, 0)
    with pytest.raises(PuffinFormatError, match="negative"):
        read_puffin(
            _wrap_raw_vector(struct.pack("<Qi", 1, -1) + empty_r32, cardinality=None)
        )

    # Empty 32-bit bucket (cookie 12346, size 0) is valid and yields cardinality 0
    empty_bucket_dv = read_puffin(
        _wrap_raw_vector(struct.pack("<Qi", 1, 0) + empty_r32, cardinality=0)
    )
    assert empty_bucket_dv.cardinality == 0

    # Non-ascending 16-bit container keys
    bad_keys = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<II", 12346, 2)
        + struct.pack("<HHHH", 5, 0, 5, 0)  # duplicate key 5
        + struct.pack("<II", 24, 26)
        + struct.pack("<HH", 1, 2)
    )
    with pytest.raises(PuffinFormatError, match="strictly ascending"):
        read_puffin(_wrap_raw_vector(bad_keys, cardinality=None))

    # Bad offset header
    bad_offset = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<II", 12346, 1)
        + struct.pack("<HH", 0, 0)
        + struct.pack("<I", 99)  # should be 16
        + struct.pack("<H", 1)
    )
    with pytest.raises(PuffinFormatError, match="offset"):
        read_puffin(_wrap_raw_vector(bad_offset, cardinality=None))

    # Unsorted / duplicate values in array container
    bad_array = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<II", 12346, 1)
        + struct.pack("<HH", 0, 1)  # card = 2
        + struct.pack("<I", 16)
        + struct.pack("<HH", 5, 5)  # duplicate!
    )
    with pytest.raises(PuffinFormatError, match="strictly ascending"):
        read_puffin(_wrap_raw_vector(bad_array, cardinality=None))

    # Bitmap container popcount mismatch (declares 4097 bits, supplies all zeros)
    bad_bitmap = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<II", 12346, 1)
        + struct.pack("<HH", 0, 4096)  # card = 4097
        + struct.pack("<I", 16)
        + (b"\x00" * 8192)
    )
    with pytest.raises(PuffinFormatError, match="bitmap container 0 cardinality"):
        read_puffin(_wrap_raw_vector(bad_bitmap, cardinality=None))

    # Run container: 0 runs
    zero_runs = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<I", 12347)  # 1 container, run bitset follows
        + b"\x01"
        + struct.pack("<HH", 0, 0)
        + struct.pack("<H", 0)  # 0 runs!
    )
    with pytest.raises(PuffinFormatError, match="zero runs"):
        read_puffin(_wrap_raw_vector(zero_runs, cardinality=None))

    # Run container: run exceeds 65535
    overflow_run = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<I", 12347)
        + b"\x01"
        + struct.pack("<HH", 0, 10)
        + struct.pack("<HHH", 1, 65530, 10)  # 65530 + 10 > 65535
    )
    with pytest.raises(PuffinFormatError, match="exceeds 16-bit"):
        read_puffin(_wrap_raw_vector(overflow_run, cardinality=None))

    # Run container: overlapping runs
    overlap_run = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<I", 12347)
        + b"\x01"
        + struct.pack("<HH", 0, 5)  # card = 6
        + struct.pack("<HHHHH", 2, 10, 2, 12, 2)  # [10..12] overlaps [12..14]
    )
    with pytest.raises(PuffinFormatError, match="overlapping or unsorted"):
        read_puffin(_wrap_raw_vector(overlap_run, cardinality=None))

    # Run container: cardinality mismatch with header
    mismatch_run = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<I", 12347)
        + b"\x01"
        + struct.pack("<HH", 0, 9)  # declares 10
        + struct.pack("<HHH", 1, 0, 4)  # actually 5
    )
    with pytest.raises(PuffinFormatError, match="run container 0 cardinality"):
        read_puffin(_wrap_raw_vector(mismatch_run, cardinality=None))

    # Truncated container payloads (array, bitmap, run)
    trunc_array = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<II", 12346, 1)
        + struct.pack("<HH", 0, 2)  # card = 3 -> needs 6 bytes
        + struct.pack("<I", 16)
        + struct.pack("<HH", 1, 2)  # only 4 bytes
    )
    with pytest.raises(PuffinFormatError, match="truncated array"):
        read_puffin(_wrap_raw_vector(trunc_array, cardinality=None))

    trunc_bitmap = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<II", 12346, 1)
        + struct.pack("<HH", 0, 4096)
        + struct.pack("<I", 16)
        + (b"\xff" * 100)
    )
    with pytest.raises(PuffinFormatError, match="truncated bitmap"):
        read_puffin(_wrap_raw_vector(trunc_bitmap, cardinality=None))

    trunc_run = (
        struct.pack("<Qi", 1, 0)
        + struct.pack("<I", 12347)
        + b"\x01"
        + struct.pack("<HH", 0, 3)
        + struct.pack("<HH", 2, 0)  # missing rest of runs
    )
    with pytest.raises(PuffinFormatError, match="truncated run"):
        read_puffin(_wrap_raw_vector(trunc_run, cardinality=None))


# -- Hypothesis property tests ----------------------------------------------


_POSITION_STRATEGY = st.one_of(
    st.integers(min_value=0, max_value=200),
    st.integers(min_value=65500, max_value=65600),
    st.integers(min_value=0xFFFF_FFF0, max_value=0x1_0000_0020),
    st.integers(min_value=0, max_value=MAX_POSITION),
)

_POSITIONS_SET = st.frozensets(_POSITION_STRATEGY, max_size=80)


@given(
    positions=_POSITIONS_SET,
    run_optimize=st.booleans(),
    ref=st.one_of(st.none(), st.text(min_size=1, max_size=64)),
)
@settings(max_examples=100, deadline=None)
def test_prop_roundtrip_exact(
    positions: frozenset[int], run_optimize: bool, ref: str | None
):
    dv = DeletionVector.from_positions(positions, referenced_data_file=ref)
    assert dv.cardinality == len(positions)
    assert list(dv) == sorted(positions)

    raw = write_puffin(dv, run_optimize=run_optimize)
    decoded = read_puffin(raw)
    assert decoded == dv
    assert decoded.cardinality == len(positions)
    assert decoded.referenced_data_file == ref
    assert list(decoded) == sorted(positions)


@given(a=_POSITIONS_SET, b=_POSITIONS_SET, c=_POSITIONS_SET)
@settings(max_examples=100, deadline=None)
def test_prop_union_algebra_and_superset(
    a: frozenset[int], b: frozenset[int], c: frozenset[int]
):
    dv_a = DeletionVector.from_positions(a)
    dv_b = DeletionVector.from_positions(b)
    dv_c = DeletionVector.from_positions(c)

    # Commutativity
    ab = union_deletion_vectors(dv_a, dv_b)
    ba = union_deletion_vectors(dv_b, dv_a)
    assert ab == ba
    assert set(ab) == (a | b)

    # Associativity
    assert union_deletion_vectors(ab, dv_c) == union_deletion_vectors(
        dv_a, union_deletion_vectors(dv_b, dv_c)
    )

    # Idempotency
    assert union_deletion_vectors(dv_a, dv_a) == dv_a

    # Superset law
    assert_superset(ab, dv_a)
    assert_superset(ab, dv_b)
    if a <= b:
        assert_superset(dv_b, dv_a)
        assert dv_b.issuperset(dv_a)
    else:
        assert not dv_b.issuperset(dv_a)
        with pytest.raises(DeletionVectorSupersetError) as exc_info:
            assert_superset(dv_b, dv_a)
        assert exc_info.value.missing_count == len(a - b)


@given(
    # Exercise dense/run containers across multiple keys in bucket 0 and high buckets
    ranges=st.lists(
        st.tuples(
            st.sampled_from([0, 1, 2, 3, 4, 5, 1 << 16]),
            st.integers(min_value=0, max_value=60000),
            st.integers(min_value=1, max_value=5500),
            st.sampled_from([1, 2, 3]),
        ),
        min_size=1,
        max_size=6,
    ),
    run_optimize=st.booleans(),
)
@settings(max_examples=40, deadline=None)
def test_prop_dense_and_run_containers_roundtrip(ranges, run_optimize: bool):
    expected: set[int] = set()
    for chunk, start, length, step in ranges:
        stop = min(start + length, 65536)
        base = chunk << 16
        expected.update(range(base + start, base + stop, step))

    dv = DeletionVector.from_positions(expected)
    raw = write_puffin(dv, run_optimize=run_optimize)
    decoded = read_puffin(raw)
    assert decoded == dv
    assert decoded.cardinality == len(expected)
    # Check both encoded forms agree on the decoded set
    other = read_puffin(write_puffin(dv, run_optimize=not run_optimize))
    assert decoded == other


def test_public_module_export():
    import pyhoglake

    assert pyhoglake.puffin is puffin
    assert "puffin" in pyhoglake.__all__


def test_wire_constants_match_server_and_duckdb_implementations():
    """Verify the wire constants in puffin.py stay pinned to both the Kotlin
    server reader (PuffinDeletionVector.kt) and the C++ DuckDB extension
    (hoglake_puffin.cpp)."""
    repo_root = Path(__file__).resolve().parents[2]
    kt = (
        repo_root
        / "server"
        / "src"
        / "main"
        / "kotlin"
        / "com"
        / "posthog"
        / "hoglake"
        / "compaction"
        / "PuffinDeletionVector.kt"
    ).read_text(encoding="utf-8")
    cpp = (
        repo_root / "duckdb-client" / "src" / "storage" / "hoglake_puffin.cpp"
    ).read_text(encoding="utf-8")

    assert f'BLOB_TYPE = "{DELETION_VECTOR_BLOB_TYPE}"' in kt
    assert f'DELETION_VECTOR_BLOB_TYPE = "{DELETION_VECTOR_BLOB_TYPE}"' in cpp
    assert "0x50, 0x46, 0x41, 0x31" in kt
    assert "{'P', 'F', 'A', '1'}" in cpp
    assert "0xD1.toByte(), 0xD3.toByte(), 0x39, 0x64" in kt
    assert "{0xD1, 0xD3, 0x39, 0x64}" in cpp
    assert f"ROARING_COOKIE = {puffin._ROARING_COOKIE}" in kt
    assert f"ROARING_COOKIE_NO_RUN = {puffin._ROARING_COOKIE_NO_RUN}" in kt
    assert "MAX_DELETION_VECTOR_BYTES = 256ULL * 1024 * 1024" in cpp
    assert puffin.MAX_PUFFIN_BYTES == 256 * 1024 * 1024

    # Footer shape written by write_puffin matches hoglake_puffin.cpp's exact JSON keys.
    raw = write_puffin([0, 1, 2, 3, 4], referenced_data_file="s3://b/data.parquet")
    payload_size = struct.unpack_from("<i", raw, len(raw) - 12)[0]
    footer = json.loads(
        raw[len(raw) - 12 - payload_size : len(raw) - 12].decode("utf-8")
    )
    assert list(footer.keys()) == ["blobs", "properties"]
    assert footer["properties"] == {"created-by": "pyhoglake"}
    (blob_meta,) = footer["blobs"]
    assert list(blob_meta.keys()) == [
        "type",
        "fields",
        "snapshot-id",
        "sequence-number",
        "offset",
        "length",
        "properties",
    ]
    assert blob_meta["properties"] == {
        "referenced-data-file": "s3://b/data.parquet",
        "cardinality": "5",
    }
