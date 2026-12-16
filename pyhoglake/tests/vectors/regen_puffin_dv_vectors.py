"""Writes puffin_dv_vectors.json: the Puffin ``deletion-vector-v1`` binary
conformance cases shared between ``pyhoglake.puffin`` and the server's
``PuffinDeletionVector.kt`` (``PuffinDeletionVectorVectorsTest``).

    cd pyhoglake && uv run python tests/vectors/regen_puffin_dv_vectors.py

``test_puffin.py`` regenerates the file in memory and fails when it differs,
so a change to a case reds until the file moves with it.
"""

from __future__ import annotations

import json
import struct
import zlib
from pathlib import Path
from typing import Any

from pyhoglake.puffin import (
    DELETION_VECTOR_BLOB_TYPE,
    DELETION_VECTOR_MAGIC,
    PUFFIN_MAGIC,
    DeletionVector,
    write_puffin,
)

OUT = Path(__file__).parent / "puffin_dv_vectors.json"


def _wrap_raw_vector(
    vector: bytes,
    *,
    cardinality: int = 0,
    extra_blobs: list[dict[str, Any]] | None = None,
    compression_codec: str | None = None,
) -> bytes:
    """Build a valid Puffin container (magic + lengths + CRC) around arbitrary vector bytes."""
    checksummed = DELETION_VECTOR_MAGIC + vector
    crc = zlib.crc32(checksummed) & 0xFFFF_FFFF
    blob = struct.pack(">I", len(checksummed)) + checksummed + struct.pack(">I", crc)

    dv_entry: dict[str, Any] = {
        "type": DELETION_VECTOR_BLOB_TYPE,
        "fields": [],
        "snapshot-id": 0,
        "sequence-number": 0,
        "offset": 4,
        "length": len(blob),
        "properties": {"cardinality": str(cardinality)},
    }
    if compression_codec is not None:
        dv_entry["compression-codec"] = compression_codec

    blobs = [dv_entry] if extra_blobs is None else extra_blobs
    payload = json.dumps(
        {"blobs": blobs, "properties": {}}, separators=(",", ":")
    ).encode("utf-8")
    return (
        PUFFIN_MAGIC
        + blob
        + PUFFIN_MAGIC
        + payload
        + struct.pack("<II", len(payload), 0)
        + PUFFIN_MAGIC
    )


def _expand_ranges(ranges: list[dict[str, int]]) -> list[int]:
    out: list[int] = []
    for r in ranges:
        out.extend(range(r["start"], r["stop"], r["step"]))
    return out


def _valid_case(
    case_id: str,
    *,
    positions: list[int] | None = None,
    ranges: list[dict[str, int]] | None = None,
    absent_samples: list[int],
    referenced_data_file: str | None = None,
    snapshot_id: int = -1,
    sequence_number: int = -1,
    run_optimize: bool = True,
    note: str,
) -> dict[str, Any]:
    all_positions: list[int] = []
    if positions is not None:
        all_positions.extend(positions)
    if ranges is not None:
        all_positions.extend(_expand_ranges(ranges))
    dv = DeletionVector.from_positions(
        all_positions, referenced_data_file=referenced_data_file
    )
    raw = write_puffin(
        dv,
        referenced_data_file=referenced_data_file,
        snapshot_id=snapshot_id,
        sequence_number=sequence_number,
        run_optimize=run_optimize,
    )
    case: dict[str, Any] = {
        "id": case_id,
        "cardinality": dv.cardinality,
        "positions": positions or [],
        "ranges": ranges or [],
        "absent_samples": absent_samples,
        "referenced_data_file": referenced_data_file,
        "snapshot_id": snapshot_id,
        "sequence_number": sequence_number,
        "run_optimize": run_optimize,
        "puffin_hex": raw.hex(),
        "note": note,
    }
    return case


def _invalid_case(case_id: str, raw: bytes, note: str) -> dict[str, Any]:
    return {
        "id": case_id,
        "puffin_hex": raw.hex(),
        "note": note,
    }


def _build_valid_cases() -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = [
        _valid_case(
            "empty",
            positions=[],
            absent_samples=[0, 1, 65535, 1 << 32],
            note="empty 64-bit roaring bitmap (0 buckets)",
        ),
        _valid_case(
            "small_array",
            positions=[0, 1, 2, 41],
            absent_samples=[3, 40, 42, 65535, 65536],
            note="single array container matching fuzz seed dv_small",
        ),
        _valid_case(
            "high_buckets",
            positions=[7, (1 << 32) + 3, (5 << 32) + 9],
            absent_samples=[0, 6, 8, (1 << 32) + 2, (5 << 32) + 8, 6 << 32],
            note="multiple high-32 buckets matching fuzz seed dv_high_buckets",
        ),
        _valid_case(
            "uint32_high_bit_and_max_int64",
            positions=[
                0x7FFF_FFFF,
                0x8000_0000,
                0xFFFF_FFFF,
                (1 << 32) + 0x8000_0000,
                (1 << 63) - 1,
            ],
            absent_samples=[
                0x7FFF_FFFE,
                0x8000_0001,
                0xFFFF_FFFE,
                (1 << 32) + 0x7FFF_FFFF,
                (1 << 63) - 2,
            ],
            note="unsigned low-32 bit 31 set and signed int64 ceiling",
        ),
        _valid_case(
            "array_boundary_4096",
            ranges=[{"start": 0, "stop": 8192, "step": 2}],
            absent_samples=[1, 3, 8191, 8192, 65536],
            note="4096 sparse values: exact maximum cardinality for an array container",
        ),
        _valid_case(
            "bitmap_boundary_4097",
            ranges=[{"start": 0, "stop": 8194, "step": 2}],
            absent_samples=[1, 3, 8193, 8194, 65536],
            note="4097 sparse values: exact minimum cardinality for a bitmap container (not run-compressible)",
        ),
        _valid_case(
            "bitmap_no_run_opt",
            ranges=[{"start": 0, "stop": 5000, "step": 1}],
            absent_samples=[5000, 65535, 65536],
            run_optimize=False,
            note="contiguous 5000 values forced to bitmap container (cookie 12346)",
        ),
        _valid_case(
            "run_single_container_no_offsets",
            ranges=[{"start": 10, "stop": 5010, "step": 1}],
            absent_samples=[0, 9, 5010, 65535, 65536],
            run_optimize=True,
            note="single run container: cookie 12347 with size < 4 (no offset header)",
        ),
        _valid_case(
            "run_three_containers_no_offsets",
            ranges=[
                {"start": 100, "stop": 200, "step": 1},
                {"start": 65536, "stop": 65636, "step": 1},
                {"start": 131072, "stop": 131172, "step": 1},
            ],
            absent_samples=[99, 200, 65535, 65636, 131071, 131172],
            run_optimize=True,
            note="3 run containers: cookie 12347 with size == 3 (boundary below NO_OFFSET_THRESHOLD)",
        ),
        _valid_case(
            "mixed_five_containers_with_offsets",
            positions=[1, 10, 100, 196608, 196610],
            ranges=[
                {"start": 65536, "stop": 65536 + 8194, "step": 2},
                {"start": 131072, "stop": 131572, "step": 1},
                {"start": 262144, "stop": 262200, "step": 1},
            ],
            absent_samples=[
                0,
                2,
                65537,
                65536 + 8194,
                131071,
                131572,
                196609,
                262143,
                262200,
            ],
            run_optimize=True,
            note="5 mixed containers (array + bitmap + run + array + run): cookie 12347 with offset header",
        ),
        _valid_case(
            "nine_containers_two_byte_run_bitset",
            positions=[
                65536 * 1 + 5,
                65536 * 2 + 5,
                65536 * 3 + 5,
                65536 * 4 + 5,
                65536 * 5 + 5,
                65536 * 6 + 5,
                65536 * 7 + 5,
            ],
            ranges=[
                {"start": 0, "stop": 32, "step": 1},
                {"start": 65536 * 8, "stop": 65536 * 8 + 32, "step": 1},
            ],
            absent_samples=[32, 65536 + 4, 65536 * 8 - 1, 65536 * 8 + 32],
            run_optimize=True,
            note="9 containers with runs at indices 0 and 8 (2-byte run bitset)",
        ),
        _valid_case(
            "full_container_run",
            ranges=[{"start": 0, "stop": 65536, "step": 1}],
            absent_samples=[65536, 1 << 32],
            run_optimize=True,
            note="all 65536 positions in one 16-bit container as a single run [0, 65535]",
        ),
        _valid_case(
            "with_referenced_data_file",
            positions=[0, 42, 65536, (2 << 32) + 5],
            absent_samples=[1, 41, 43, 65535, (2 << 32) + 4],
            referenced_data_file="s3://bucket/lake/data/ns/tbl/part-000.parquet",
            snapshot_id=7,
            sequence_number=3,
            note="complete footer metadata with referenced-data-file and snapshot/sequence ids",
        ),
    ]
    return cases


def _build_invalid_cases() -> list[dict[str, Any]]:
    base = bytearray(write_puffin([1, 2, 3]))

    bad_header = bytearray(base)
    bad_header[0] = ord("X")

    bad_trailer = bytearray(base)
    bad_trailer[-1] = ord("2")

    payload_size = struct.unpack_from("<i", base, len(base) - 12)[0]
    footer_magic_offset = len(base) - 12 - payload_size - 4
    bad_footer_magic = bytearray(base)
    bad_footer_magic[footer_magic_offset] = ord("Z")

    compressed_footer = bytearray(base)
    compressed_footer[-8] = 1

    unknown_flags = bytearray(base)
    unknown_flags[-8] = 2

    bad_footer_size = bytearray(base)
    struct.pack_into("<i", bad_footer_size, len(bad_footer_size) - 12, len(base))

    # Flip the last byte of the stored CRC-32 so the roaring payload remains
    # structurally valid and ONLY the CRC check catches the corruption.
    corrupt_crc = bytearray(base)
    corrupt_crc[footer_magic_offset - 1] ^= 0x40

    bad_dv_magic = bytearray(base)
    bad_dv_magic[8] ^= 0xFF

    # Recompute valid CRC after altering blob length prefix (length prefix is not CRC'd)
    bad_blob_len = bytearray(base)
    struct.pack_into(">I", bad_blob_len, 4, 999)

    zero_dv_blobs = _wrap_raw_vector(b"\x00" * 8, extra_blobs=[])

    one_blob_entry = {
        "type": DELETION_VECTOR_BLOB_TYPE,
        "fields": [],
        "snapshot-id": 0,
        "sequence-number": 0,
        "offset": 4,
        "length": 20,
        "properties": {"cardinality": "0"},
    }
    two_dv_blobs = _wrap_raw_vector(
        b"\x00" * 8, extra_blobs=[one_blob_entry, one_blob_entry]
    )

    compressed_dv = _wrap_raw_vector(b"\x00" * 8, compression_codec="zstd")

    def _single_bucket_header(*ints: int) -> bytes:
        return struct.pack(f"<Qi{len(ints)}i", 1, 0, *ints)

    bad_cookie = _wrap_raw_vector(_single_bucket_header(12345, 1))
    oversized_containers = _wrap_raw_vector(_single_bucket_header(12346, 65537))
    negative_containers = _wrap_raw_vector(_single_bucket_header(12346, -1))

    # Two buckets both with key 0, each containing an empty 32-bit roaring bitmap
    empty_roaring32 = struct.pack("<II", 12346, 0)
    dup_key_vec = (
        struct.pack("<Q", 2)
        + struct.pack("<i", 0)
        + empty_roaring32
        + struct.pack("<i", 0)
        + empty_roaring32
    )
    duplicate_bucket_key = _wrap_raw_vector(dup_key_vec)

    trailing_bytes = _wrap_raw_vector(b"\x00" * 8 + b"\x99")

    return [
        _invalid_case("too_small", b"PFA1short", "file smaller than 20-byte minimum"),
        _invalid_case("bad_header_magic", bytes(bad_header), "corrupt header magic"),
        _invalid_case(
            "bad_trailing_magic", bytes(bad_trailer), "corrupt trailing magic"
        ),
        _invalid_case(
            "bad_footer_magic", bytes(bad_footer_magic), "corrupt footer start magic"
        ),
        _invalid_case(
            "compressed_footer_flag",
            bytes(compressed_footer),
            "compressed footer flag bit 0 set",
        ),
        _invalid_case(
            "unknown_footer_flags", bytes(unknown_flags), "unknown footer flag bit set"
        ),
        _invalid_case(
            "footer_size_out_of_bounds",
            bytes(bad_footer_size),
            "footer payload size exceeds container bounds",
        ),
        _invalid_case(
            "corrupt_crc", bytes(corrupt_crc), "flipped vector byte fails CRC-32"
        ),
        _invalid_case(
            "bad_dv_magic", bytes(bad_dv_magic), "corrupt deletion-vector-v1 magic"
        ),
        _invalid_case(
            "blob_length_mismatch",
            bytes(bad_blob_len),
            "blob BE length prefix disagrees with footer length",
        ),
        _invalid_case(
            "zero_dv_blobs",
            zero_dv_blobs,
            "footer declares zero deletion-vector-v1 blobs",
        ),
        _invalid_case(
            "two_dv_blobs", two_dv_blobs, "footer declares two deletion-vector-v1 blobs"
        ),
        _invalid_case(
            "compressed_dv_blob",
            compressed_dv,
            "deletion-vector-v1 blob declares unsupported compression-codec",
        ),
        _invalid_case(
            "bad_roaring_cookie",
            bad_cookie,
            "unknown 32-bit roaring cookie 12345 with valid CRC",
        ),
        _invalid_case(
            "oversized_roaring_container_count",
            oversized_containers,
            "roaring container count 65537 exceeds 65536",
        ),
        _invalid_case(
            "negative_roaring_container_count",
            negative_containers,
            "negative roaring container count -1",
        ),
        _invalid_case(
            "duplicate_bucket_key",
            duplicate_bucket_key,
            "two 64-bit roaring buckets share key 0",
        ),
        _invalid_case(
            "trailing_bytes",
            trailing_bytes,
            "extra trailing byte after the 64-bit roaring bitmap",
        ),
    ]


def vector_count(doc: dict[str, Any]) -> int:
    return len(doc["valid_cases"]) + len(doc["invalid_cases"])


def build() -> dict[str, Any]:
    return {
        "format": "hoglake-puffin-dv-vectors",
        "version": 1,
        "valid_cases": _build_valid_cases(),
        "invalid_cases": _build_invalid_cases(),
    }


def main() -> None:
    doc = build()
    OUT.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {vector_count(doc)} vectors to {OUT}")


if __name__ == "__main__":
    main()
