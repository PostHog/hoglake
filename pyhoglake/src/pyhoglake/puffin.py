"""Iceberg v3 Puffin ``deletion-vector-v1`` codec and set-operation helpers.

Implements the binary format shared by the catalog server's compaction reader
(``PuffinDeletionVector.kt``) and the DuckDB extension
(``hoglake_puffin.cpp``):

- **Puffin v1 container:** ``"PFA1"`` header magic, one uncompressed
  ``deletion-vector-v1`` blob, ``"PFA1"`` footer magic, UTF-8 JSON footer
  payload, 4-byte little-endian payload length, 4-byte little-endian flags
  (must be ``0``), and trailing ``"PFA1"`` magic.
- **``deletion-vector-v1`` blob:** 4-byte big-endian length of
  ``magic + vector``, 4-byte magic ``D1 D3 39 64``, a portable 64-bit Roaring
  bitmap (8-byte little-endian bucket count, then per bucket a 4-byte
  little-endian non-negative high-32-bit key followed by a portable 32-bit
  Roaring bitmap supporting array, bitmap, and run containers), and a 4-byte
  big-endian IEEE CRC-32 checksum over ``magic + vector``.

Positions are 0-based physical row ordinals within a single data file
(``0 <= pos < 2**63``). Every structural or integrity failure raises
:class:`PuffinFormatError` (fail-closed; never a partial decode).
"""

from __future__ import annotations

import json
import operator
import re
import struct
import zlib
from collections.abc import Iterable, Iterator, Mapping
from typing import Final, SupportsIndex

from .errors import HoglakeError

#: Puffin v1 container magic bytes (header, footer start, and file trailer).
PUFFIN_MAGIC: Final[bytes] = b"PFA1"
#: Blob type identifier for Iceberg v3 deletion vectors.
DELETION_VECTOR_BLOB_TYPE: Final[str] = "deletion-vector-v1"
#: Leading magic inside a ``deletion-vector-v1`` blob (covered by CRC-32).
DELETION_VECTOR_MAGIC: Final[bytes] = b"\xd1\xd3\x39\x64"
#: Maximum valid 0-based row ordinal (signed 64-bit integer ceiling).
MAX_POSITION: Final[int] = (1 << 63) - 1
#: Default safety ceiling on Puffin container size when reading untrusted bytes.
MAX_PUFFIN_BYTES: Final[int] = 256 * 1024 * 1024

_PUFFIN_MAGIC_SIZE: Final[int] = 4
_PUFFIN_FOOTER_TAIL_SIZE: Final[int] = 12  # size (4 LE) + flags (4 LE) + magic (4)
_PUFFIN_MIN_FILE_SIZE: Final[int] = _PUFFIN_MAGIC_SIZE * 3 + 8  # 20 bytes
_PUFFIN_FOOTER_COMPRESSED_FLAG: Final[int] = 1
_MAX_INT32: Final[int] = 0x7FFF_FFFF
_MAX_UINT32: Final[int] = 0xFFFF_FFFF

_ROARING_COOKIE_NO_RUN: Final[int] = 12346
_ROARING_COOKIE: Final[int] = 12347
_NO_OFFSET_THRESHOLD: Final[int] = 4
_MAX_ROARING_CONTAINERS: Final[int] = 1 << 16
_ARRAY_MAX_SIZE: Final[int] = 4096
_BITMAP_BYTES: Final[int] = 8192  # 65536 bits = 1024 uint64 LE words
_MIN_BUCKET_BYTES: Final[int] = 12  # 4-byte key + 8-byte minimal 32-bit roaring header
_SAMPLE_MISSING_LIMIT: Final[int] = 5

_CANONICAL_UINT: Final[re.Pattern[str]] = re.compile(r"0|[1-9][0-9]*")

# A non-empty 16-bit roaring container: sparse frozenset[int] when cardinality <= 4096,
# or dense 65536-bit integer bitmask when cardinality > 4096.
_Container = frozenset[int] | int


class PuffinFormatError(HoglakeError):
    """Malformed, corrupt, or unsupported Puffin ``deletion-vector-v1`` data.

    Raised client-side whenever container framing, footer JSON, blob bounds,
    magic bytes, CRC-32 checksum, cardinality metadata, or Roaring bitmap
    structure violates the contract. Never retries.
    """


class DeletionVectorSupersetError(HoglakeError):
    """A deletion vector failed a required superset invariant check.

    Raised by :func:`assert_superset` when one or more row positions from the
    required subset are missing from the candidate superset. Carries diagnostic
    counts and a small sample of missing positions.
    """

    def __init__(
        self,
        message: str,
        *,
        missing_count: int,
        superset_cardinality: int,
        subset_cardinality: int,
        sample_missing: tuple[int, ...] = (),
    ) -> None:
        super().__init__(message)
        self.missing_count = missing_count
        self.superset_cardinality = superset_cardinality
        self.subset_cardinality = subset_cardinality
        self.sample_missing = sample_missing


def _as_position(value: SupportsIndex) -> int:
    if not isinstance(value, bool):
        try:
            pos = operator.index(value)
        except TypeError:
            pass
        else:
            if not 0 <= pos <= MAX_POSITION:
                raise ValueError(
                    f"row position {pos} is outside valid range [0, {MAX_POSITION}]"
                )
            return pos
    raise TypeError(f"row position must be an int, not {value!r}")


def _as_bytes_view(data: bytes | bytearray | memoryview) -> memoryview:
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError(
            f"expected bytes, bytearray, or memoryview, got {type(data).__name__}"
        )
    return memoryview(data).cast("B")


def _set_to_mask(values: Iterable[int]) -> int:
    buf = bytearray(_BITMAP_BYTES)
    for v in values:
        buf[v >> 3] |= 1 << (v & 7)
    return int.from_bytes(buf, "little")


def _container_cardinality(container: _Container) -> int:
    return len(container) if isinstance(container, frozenset) else container.bit_count()


def _container_contains(container: _Container, low16: int) -> bool:
    if isinstance(container, frozenset):
        return low16 in container
    return bool((container >> low16) & 1)


def _union_containers(left: _Container, right: _Container) -> _Container:
    if isinstance(left, frozenset) and isinstance(right, frozenset):
        merged = left | right
        if len(merged) > _ARRAY_MAX_SIZE:
            return _set_to_mask(merged)
        return merged
    left_mask = left if isinstance(left, int) else _set_to_mask(left)
    right_mask = right if isinstance(right, int) else _set_to_mask(right)
    return left_mask | right_mask


def _smallest_bits(mask: int, limit: int) -> list[int]:
    out: list[int] = []
    cur = mask
    while cur and len(out) < limit:
        lsb = cur & -cur
        out.append(lsb.bit_length() - 1)
        cur ^= lsb
    return out


def _missing_in_container(
    sup: _Container | None, sub: _Container, sample_limit: int
) -> tuple[int, list[int]]:
    if sup is None:
        if isinstance(sub, frozenset):
            samples = sorted(sub)[:sample_limit] if sample_limit > 0 else []
            return len(sub), samples
        samples = _smallest_bits(sub, sample_limit) if sample_limit > 0 else []
        return sub.bit_count(), samples
    if isinstance(sup, frozenset) and isinstance(sub, frozenset):
        diff = sub - sup
        if not diff:
            return 0, []
        samples = sorted(diff)[:sample_limit] if sample_limit > 0 else []
        return len(diff), samples
    if isinstance(sup, int) and isinstance(sub, frozenset):
        missing = [v for v in sub if not ((sup >> v) & 1)]
        if not missing:
            return 0, []
        if sample_limit > 0:
            missing.sort()
            return len(missing), missing[:sample_limit]
        return len(missing), []
    assert isinstance(sub, int)
    sup_mask = sup if isinstance(sup, int) else _set_to_mask(sup)
    diff_mask = sub & ~sup_mask
    if diff_mask == 0:
        return 0, []
    samples = _smallest_bits(diff_mask, sample_limit) if sample_limit > 0 else []
    return diff_mask.bit_count(), samples


def _mask_to_runs(mask: int) -> list[tuple[int, int]]:
    starts = mask & ~(mask << 1)
    ends = mask & ~(mask >> 1)
    runs: list[tuple[int, int]] = []
    while starts:
        lsb_s = starts & -starts
        s = lsb_s.bit_length() - 1
        starts ^= lsb_s
        lsb_e = ends & -ends
        e = lsb_e.bit_length() - 1
        ends ^= lsb_e
        runs.append((s, e - s))
    return runs


def _sorted_values_to_runs(values: list[int]) -> list[tuple[int, int]]:
    runs: list[tuple[int, int]] = []
    start = prev = values[0]
    for v in values[1:]:
        if v == prev + 1:
            prev = v
        else:
            runs.append((start, prev - start))
            start = prev = v
    runs.append((start, prev - start))
    return runs


def _pack_runs(runs: list[tuple[int, int]]) -> bytes:
    buf = bytearray(2 + 4 * len(runs))
    struct.pack_into("<H", buf, 0, len(runs))
    offset = 2
    for start, length_minus_1 in runs:
        struct.pack_into("<HH", buf, offset, start, length_minus_1)
        offset += 4
    return bytes(buf)


def _encode_container(
    container: _Container, *, run_optimize: bool
) -> tuple[bool, int, bytes]:
    if isinstance(container, frozenset):
        card = len(container)
        values = sorted(container)
        if run_optimize:
            runs = _sorted_values_to_runs(values)
            if 2 + 4 * len(runs) < 2 * card:
                return True, card, _pack_runs(runs)
        return False, card, struct.pack(f"<{card}H", *values)
    card = container.bit_count()
    if run_optimize:
        num_runs = (container & ~(container << 1)).bit_count()
        if 2 + 4 * num_runs < _BITMAP_BYTES:
            return True, card, _pack_runs(_mask_to_runs(container))
    return False, card, container.to_bytes(_BITMAP_BYTES, "little")


def _encode_roaring32(
    containers: list[tuple[int, _Container]], *, run_optimize: bool
) -> bytes:
    encoded = [
        (mid16, *_encode_container(container, run_optimize=run_optimize))
        for mid16, container in containers
    ]
    size = len(encoded)
    has_run = any(is_run for _, is_run, _, _ in encoded)

    parts: list[bytes] = []
    if has_run:
        cookie = _ROARING_COOKIE | ((size - 1) << 16)
        parts.append(struct.pack("<I", cookie))
        bitset = bytearray((size + 7) // 8)
        for i, (_, is_run, _, _) in enumerate(encoded):
            if is_run:
                bitset[i >> 3] |= 1 << (i & 7)
        parts.append(bytes(bitset))
        has_offsets = size >= _NO_OFFSET_THRESHOLD
        header_len = 4 + len(bitset) + 4 * size + (4 * size if has_offsets else 0)
    else:
        parts.append(struct.pack("<II", _ROARING_COOKIE_NO_RUN, size))
        has_offsets = True
        header_len = 8 + 4 * size + 4 * size

    desc = bytearray(4 * size)
    for i, (mid16, _, card, _) in enumerate(encoded):
        struct.pack_into("<HH", desc, 4 * i, mid16, card - 1)
    parts.append(bytes(desc))

    if has_offsets:
        offsets = bytearray(4 * size)
        cur = header_len
        for i, (_, _, _, payload) in enumerate(encoded):
            struct.pack_into("<I", offsets, 4 * i, cur)
            cur += len(payload)
        parts.append(bytes(offsets))

    for _, _, _, payload in encoded:
        parts.append(payload)

    return b"".join(parts)


def _decode_roaring32(
    view: memoryview, pos: int, bucket_idx: int, bucket_key: int
) -> tuple[dict[int, _Container], int]:
    bitmap_start = pos
    end = len(view)
    where = (
        f"corrupt {DELETION_VECTOR_BLOB_TYPE} roaring bitmap in bucket {bucket_idx} "
        f"(key {bucket_key})"
    )
    if pos + 4 > end:
        raise PuffinFormatError(f"{where}: truncated cookie")
    cookie = struct.unpack_from("<I", view, pos)[0]
    pos += 4

    if (cookie & 0xFFFF) == _ROARING_COOKIE:
        has_run = True
        size = (cookie >> 16) + 1
        bitset_len = (size + 7) // 8
        if pos + bitset_len > end:
            raise PuffinFormatError(f"{where}: truncated run-container bitset")
        run_bitset = view[pos : pos + bitset_len]
        pos += bitset_len
        has_offsets = size >= _NO_OFFSET_THRESHOLD
    elif cookie == _ROARING_COOKIE_NO_RUN:
        has_run = False
        if pos + 4 > end:
            raise PuffinFormatError(f"{where}: truncated container count")
        size = struct.unpack_from("<i", view, pos)[0]
        pos += 4
        if not 0 <= size <= _MAX_ROARING_CONTAINERS:
            raise PuffinFormatError(
                f"{where}: container count {size} is outside [0, {_MAX_ROARING_CONTAINERS}]"
            )
        run_bitset = memoryview(b"")
        has_offsets = True
    else:
        raise PuffinFormatError(f"{where}: bad cookie 0x{cookie:x}")

    if size == 0:
        return {}, pos

    if pos + 4 * size > end:
        raise PuffinFormatError(f"{where}: truncated descriptive header")
    desc: list[tuple[int, int]] = []
    prev_key = -1
    for _ in range(size):
        key16, card_minus_1 = struct.unpack_from("<HH", view, pos)
        pos += 4
        if key16 <= prev_key:
            raise PuffinFormatError(
                f"{where}: container key {key16} is not strictly ascending (after {prev_key})"
            )
        prev_key = key16
        desc.append((key16, card_minus_1 + 1))

    offsets: tuple[int, ...] | None = None
    if has_offsets:
        if pos + 4 * size > end:
            raise PuffinFormatError(f"{where}: truncated offset header")
        offsets = struct.unpack_from(f"<{size}I", view, pos)
        pos += 4 * size

    containers: dict[int, _Container] = {}
    for i, (key16, card) in enumerate(desc):
        if offsets is not None and offsets[i] != pos - bitmap_start:
            raise PuffinFormatError(
                f"{where}: container {i} offset {offsets[i]} does not match "
                f"expected offset {pos - bitmap_start}"
            )
        is_run = has_run and bool((run_bitset[i >> 3] >> (i & 7)) & 1)
        if is_run:
            if pos + 2 > end:
                raise PuffinFormatError(
                    f"{where}: truncated run count in container {i}"
                )
            num_runs = struct.unpack_from("<H", view, pos)[0]
            pos += 2
            if num_runs == 0:
                raise PuffinFormatError(f"{where}: run container {i} has zero runs")
            if pos + 4 * num_runs > end:
                raise PuffinFormatError(f"{where}: truncated run container {i}")
            runs: list[tuple[int, int]] = []
            prev_end = -1
            total_card = 0
            for _ in range(num_runs):
                start, length_minus_1 = struct.unpack_from("<HH", view, pos)
                pos += 4
                run_end = start + length_minus_1
                if run_end > 0xFFFF:
                    raise PuffinFormatError(
                        f"{where}: run [{start}, {run_end}] exceeds 16-bit container range"
                    )
                if start <= prev_end:
                    raise PuffinFormatError(
                        f"{where}: overlapping or unsorted runs in container {i}"
                    )
                prev_end = run_end
                total_card += length_minus_1 + 1
                runs.append((start, length_minus_1))
            if total_card != card:
                raise PuffinFormatError(
                    f"{where}: run container {i} cardinality {total_card} does not match header {card}"
                )
            if card <= _ARRAY_MAX_SIZE:
                values_set: set[int] = set()
                for start, length_minus_1 in runs:
                    values_set.update(range(start, start + length_minus_1 + 1))
                containers[key16] = frozenset(values_set)
            else:
                mask = 0
                for start, length_minus_1 in runs:
                    mask |= ((1 << (length_minus_1 + 1)) - 1) << start
                containers[key16] = mask
        elif card <= _ARRAY_MAX_SIZE:
            byte_len = 2 * card
            if pos + byte_len > end:
                raise PuffinFormatError(f"{where}: truncated array container {i}")
            vals = struct.unpack_from(f"<{card}H", view, pos)
            pos += byte_len
            prev_val = -1
            for v in vals:
                if v <= prev_val:
                    raise PuffinFormatError(
                        f"{where}: array container {i} values are not strictly ascending"
                    )
                prev_val = v
            containers[key16] = frozenset(vals)
        else:
            if pos + _BITMAP_BYTES > end:
                raise PuffinFormatError(f"{where}: truncated bitmap container {i}")
            mask = int.from_bytes(view[pos : pos + _BITMAP_BYTES], "little")
            pos += _BITMAP_BYTES
            actual_card = mask.bit_count()
            if actual_card != card:
                raise PuffinFormatError(
                    f"{where}: bitmap container {i} cardinality {actual_card} does not match header {card}"
                )
            containers[key16] = mask

    return containers, pos


def _merge_referenced_data_file(
    dvs: Iterable[DeletionVector], explicit: str | None
) -> str | None:
    seen: set[str] = set()
    for dv in dvs:
        if dv.referenced_data_file is not None:
            seen.add(dv.referenced_data_file)
    if len(seen) > 1:
        names = ", ".join(sorted(repr(s) for s in seen))
        raise ValueError(
            f"cannot union deletion vectors for different data files: {names}"
        )
    if explicit is not None:
        return explicit
    return next(iter(seen), None)


class DeletionVector:
    """Immutable set of 0-based physical row ordinals deleted from one data file.

    Backed by a two-tier 16-bit container map (sparse ``frozenset`` up to 4096
    elements per 64 Ki-row block, dense 65536-bit integer bitmask above that),
    matching the 64-bit Roaring Bitmap layout without external native
    dependencies.

    Equality compares the deleted position sets; :attr:`referenced_data_file`
    is optional Puffin container metadata.
    """

    __slots__ = ("_cardinality", "_chunks", "_referenced_data_file")

    def __init__(
        self,
        _chunks: Mapping[int, _Container],
        *,
        referenced_data_file: str | None = None,
        _cardinality: int | None = None,
    ) -> None:
        # Internal constructor; callers should use from_positions / empty / read_puffin.
        self._chunks: dict[int, _Container] = dict(_chunks)
        self._referenced_data_file = referenced_data_file
        if _cardinality is None:
            self._cardinality = sum(
                _container_cardinality(c) for c in self._chunks.values()
            )
        else:
            self._cardinality = _cardinality

    @classmethod
    def empty(cls, *, referenced_data_file: str | None = None) -> DeletionVector:
        """Return an empty deletion vector with cardinality 0."""
        return cls({}, referenced_data_file=referenced_data_file, _cardinality=0)

    @classmethod
    def from_positions(
        cls,
        positions: Iterable[SupportsIndex],
        *,
        referenced_data_file: str | None = None,
    ) -> DeletionVector:
        """Build a :class:`DeletionVector` from an iterable of row ordinals.

        Duplicates are collapsed. Raises :class:`TypeError` for non-integers
        (including ``bool``) and :class:`ValueError` for negative positions or
        positions above :data:`MAX_POSITION`.
        """
        grouped: dict[int, set[int]] = {}
        for raw in positions:
            pos = _as_position(raw)
            chunk_key = pos >> 16
            low16 = pos & 0xFFFF
            bucket = grouped.get(chunk_key)
            if bucket is None:
                grouped[chunk_key] = {low16}
            else:
                bucket.add(low16)

        chunks: dict[int, _Container] = {}
        total = 0
        for chunk_key, lows in grouped.items():
            count = len(lows)
            total += count
            if count > _ARRAY_MAX_SIZE:
                chunks[chunk_key] = _set_to_mask(lows)
            else:
                chunks[chunk_key] = frozenset(lows)
        return cls(
            chunks, referenced_data_file=referenced_data_file, _cardinality=total
        )

    @classmethod
    def from_puffin(
        cls,
        data: bytes | bytearray | memoryview,
        *,
        max_bytes: int = MAX_PUFFIN_BYTES,
    ) -> DeletionVector:
        """Decode a complete Puffin v1 file carrying one ``deletion-vector-v1`` blob."""
        return read_puffin(data, max_bytes=max_bytes)

    @classmethod
    def from_blob(cls, blob: bytes | bytearray | memoryview) -> DeletionVector:
        """Decode a raw ``deletion-vector-v1`` blob (length + magic + roaring + CRC)."""
        return decode_blob(blob)

    @property
    def cardinality(self) -> int:
        """Number of deleted row positions in this vector."""
        return self._cardinality

    @property
    def referenced_data_file(self) -> str | None:
        """Optional data-file path recorded in the Puffin blob properties."""
        return self._referenced_data_file

    def __len__(self) -> int:
        return self._cardinality

    def __bool__(self) -> bool:
        return self._cardinality > 0

    def __contains__(self, item: object) -> bool:
        if isinstance(item, bool):
            return False
        try:
            pos = operator.index(item)  # type: ignore[arg-type]
        except TypeError:
            return False
        if not 0 <= pos <= MAX_POSITION:
            return False
        container = self._chunks.get(pos >> 16)
        if container is None:
            return False
        return _container_contains(container, pos & 0xFFFF)

    def positions(self) -> Iterator[int]:
        """Yield all deleted row positions in strictly ascending order."""
        for chunk_key in sorted(self._chunks):
            base = chunk_key << 16
            container = self._chunks[chunk_key]
            if isinstance(container, frozenset):
                for low16 in sorted(container):
                    yield base | low16
            else:
                for start, length_minus_1 in _mask_to_runs(container):
                    yield from range(base + start, base + start + length_minus_1 + 1)

    def __iter__(self) -> Iterator[int]:
        return self.positions()

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, DeletionVector):
            return NotImplemented
        if self._cardinality != other._cardinality:
            return False
        if self._chunks.keys() != other._chunks.keys():
            return False
        for key, left in self._chunks.items():
            if left != other._chunks[key]:
                return False
        return True

    def __repr__(self) -> str:
        ref = (
            f", referenced_data_file={self._referenced_data_file!r}"
            if self._referenced_data_file is not None
            else ""
        )
        return f"DeletionVector(cardinality={self._cardinality}{ref})"

    def union(
        self,
        *others: DeletionVector,
        referenced_data_file: str | None = None,
    ) -> DeletionVector:
        """Return the bitwise union of this vector with ``others``."""
        all_dvs = (self, *others)
        ref = _merge_referenced_data_file(all_dvs, referenced_data_file)
        if not others:
            if ref == self._referenced_data_file:
                return self
            return DeletionVector(
                self._chunks,
                referenced_data_file=ref,
                _cardinality=self._cardinality,
            )
        merged: dict[int, _Container] = dict(self._chunks)
        for other in others:
            for key, container in other._chunks.items():
                existing = merged.get(key)
                if existing is None:
                    merged[key] = container
                else:
                    merged[key] = _union_containers(existing, container)
        return DeletionVector(merged, referenced_data_file=ref)

    def __or__(self, other: DeletionVector) -> DeletionVector:
        if not isinstance(other, DeletionVector):
            return NotImplemented
        return self.union(other)

    def issuperset(self, other: DeletionVector) -> bool:
        """Return ``True`` iff every position in ``other`` is present in ``self``."""
        if other._cardinality > self._cardinality:
            return False
        for key, sub_container in other._chunks.items():
            sup_container = self._chunks.get(key)
            missing_count, _ = _missing_in_container(sup_container, sub_container, 0)
            if missing_count > 0:
                return False
        return True

    def assert_superset(self, subset: DeletionVector) -> None:
        """Assert every position in ``subset`` is present in ``self``."""
        assert_superset(self, subset)

    def to_blob(self, *, run_optimize: bool = True) -> bytes:
        """Serialize as a raw ``deletion-vector-v1`` blob."""
        return encode_blob(self, run_optimize=run_optimize)

    def to_puffin(
        self,
        *,
        referenced_data_file: str | None = None,
        snapshot_id: int = -1,
        sequence_number: int = -1,
        run_optimize: bool = True,
    ) -> bytes:
        """Serialize as a complete Puffin v1 file carrying one ``deletion-vector-v1`` blob."""
        return write_puffin(
            self,
            referenced_data_file=referenced_data_file,
            snapshot_id=snapshot_id,
            sequence_number=sequence_number,
            run_optimize=run_optimize,
        )


def _coerce_dv(value: DeletionVector | Iterable[SupportsIndex]) -> DeletionVector:
    if isinstance(value, DeletionVector):
        return value
    return DeletionVector.from_positions(value)


def encode_blob(
    dv: DeletionVector | Iterable[SupportsIndex],
    *,
    run_optimize: bool = True,
) -> bytes:
    """Serialize a deletion vector as an Iceberg v3 ``deletion-vector-v1`` blob.

    Layout: 4-byte BE length of ``magic + vector`` | 4-byte magic
    ``D1 D3 39 64`` | portable 64-bit Roaring bitmap | 4-byte BE IEEE CRC-32
    over ``magic + vector``.
    """
    vec = _coerce_dv(dv)
    buckets: dict[int, list[tuple[int, _Container]]] = {}
    for chunk_key in sorted(vec._chunks):
        high32 = chunk_key >> 16
        mid16 = chunk_key & 0xFFFF
        bucket = buckets.get(high32)
        if bucket is None:
            buckets[high32] = [(mid16, vec._chunks[chunk_key])]
        else:
            bucket.append((mid16, vec._chunks[chunk_key]))

    vector_parts: list[bytes] = [struct.pack("<Q", len(buckets))]
    for high32 in sorted(buckets):
        vector_parts.append(struct.pack("<i", high32))
        vector_parts.append(
            _encode_roaring32(buckets[high32], run_optimize=run_optimize)
        )
    vector_bytes = b"".join(vector_parts)

    declared_len = len(DELETION_VECTOR_MAGIC) + len(vector_bytes)
    if declared_len > _MAX_UINT32:
        raise ValueError(
            f"deletion vector too large to serialize ({declared_len} bytes exceeds uint32)"
        )
    checksummed = DELETION_VECTOR_MAGIC + vector_bytes
    crc = zlib.crc32(checksummed) & _MAX_UINT32
    return struct.pack(">I", declared_len) + checksummed + struct.pack(">I", crc)


def decode_blob(blob: bytes | bytearray | memoryview) -> DeletionVector:
    """Decode and verify a raw ``deletion-vector-v1`` blob.

    Verifies minimum length, big-endian length prefix, ``D1 D3 39 64`` magic,
    big-endian IEEE CRC-32, portable 64-bit Roaring bucket framing (non-negative
    unique high-32 keys, no trailing bytes), and every 32-bit Roaring container.
    """
    view = _as_bytes_view(blob)
    blob_len = len(view)
    if blob_len < 12:
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} blob is too small ({blob_len} bytes)"
        )
    declared = struct.unpack_from(">I", view, 0)[0]
    if declared != blob_len - 8:
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} length prefix {declared} does not match "
            f"blob length {blob_len}"
        )
    if bytes(view[4:8]) != DELETION_VECTOR_MAGIC:
        raise PuffinFormatError(f"bad {DELETION_VECTOR_BLOB_TYPE} magic")

    checksummed_end = 4 + declared
    stored_crc = struct.unpack_from(">I", view, checksummed_end)[0]
    computed_crc = zlib.crc32(view[4:checksummed_end]) & _MAX_UINT32
    if computed_crc != stored_crc:
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} CRC mismatch: "
            f"stored 0x{stored_crc:08x}, computed 0x{computed_crc:08x}"
        )

    return _decode_portable64(view[8:checksummed_end])


def _decode_portable64(view: memoryview) -> DeletionVector:
    end = len(view)
    if end < 8:
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} vector is truncated before bucket count"
        )
    bucket_count = struct.unpack_from("<Q", view, 0)[0]
    if bucket_count > _MAX_INT32:
        raise PuffinFormatError(
            f"implausible {DELETION_VECTOR_BLOB_TYPE} bucket count {bucket_count}"
        )
    pos = 8
    max_possible_buckets = (end - pos) // _MIN_BUCKET_BYTES
    if bucket_count > max_possible_buckets:
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} bucket count {bucket_count} exceeds "
            f"remaining payload ({end - pos} bytes)"
        )

    seen_keys: set[int] = set()
    chunks: dict[int, _Container] = {}
    total_card = 0

    for bucket_idx in range(bucket_count):
        if pos + 4 > end:
            raise PuffinFormatError(
                f"{DELETION_VECTOR_BLOB_TYPE} truncated bucket key at bucket {bucket_idx}"
            )
        key = struct.unpack_from("<i", view, pos)[0]
        pos += 4
        if key < 0:
            raise PuffinFormatError(
                f"negative {DELETION_VECTOR_BLOB_TYPE} bucket key {key} at bucket {bucket_idx}"
            )
        if key in seen_keys:
            raise PuffinFormatError(
                f"duplicate {DELETION_VECTOR_BLOB_TYPE} bucket key {key}"
            )
        seen_keys.add(key)

        containers, pos = _decode_roaring32(view, pos, bucket_idx, key)
        high_prefix = key << 16
        for mid16, container in containers.items():
            chunks[high_prefix | mid16] = container
            total_card += _container_cardinality(container)

    if pos != end:
        raise PuffinFormatError(
            f"trailing bytes after {DELETION_VECTOR_BLOB_TYPE} bitmap ({end - pos} bytes)"
        )
    return DeletionVector(chunks, _cardinality=total_card)


def write_puffin(
    dv: DeletionVector | Iterable[SupportsIndex],
    *,
    referenced_data_file: str | None = None,
    snapshot_id: int = -1,
    sequence_number: int = -1,
    run_optimize: bool = True,
) -> bytes:
    """Serialize a deletion vector as a complete Puffin v1 container file.

    Writes the ``PFA1`` header, one uncompressed ``deletion-vector-v1`` blob at
    offset 4, and an uncompressed UTF-8 JSON footer with ``cardinality`` (and
    ``referenced-data-file`` when provided or carried on ``dv``).
    """
    vec = _coerce_dv(dv)
    ref = (
        referenced_data_file
        if referenced_data_file is not None
        else vec.referenced_data_file
    )
    if ref is not None and not isinstance(ref, str):
        raise TypeError(f"referenced_data_file must be str or None, not {ref!r}")
    if isinstance(snapshot_id, bool) or not isinstance(snapshot_id, int):
        raise TypeError(f"snapshot_id must be an int, not {snapshot_id!r}")
    if isinstance(sequence_number, bool) or not isinstance(sequence_number, int):
        raise TypeError(f"sequence_number must be an int, not {sequence_number!r}")

    blob = encode_blob(vec, run_optimize=run_optimize)
    blob_properties: dict[str, str] = {}
    if ref is not None:
        blob_properties["referenced-data-file"] = ref
    blob_properties["cardinality"] = str(vec.cardinality)

    footer_obj = {
        "blobs": [
            {
                "type": DELETION_VECTOR_BLOB_TYPE,
                "fields": [],
                "snapshot-id": snapshot_id,
                "sequence-number": sequence_number,
                "offset": _PUFFIN_MAGIC_SIZE,
                "length": len(blob),
                "properties": blob_properties,
            }
        ],
        "properties": {"created-by": "pyhoglake"},
    }
    payload = json.dumps(footer_obj, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    if len(payload) > _MAX_INT32:
        raise ValueError(f"puffin footer payload too large ({len(payload)} bytes)")

    return (
        PUFFIN_MAGIC
        + blob
        + PUFFIN_MAGIC
        + payload
        + struct.pack("<II", len(payload), 0)
        + PUFFIN_MAGIC
    )


def read_puffin(
    data: bytes | bytearray | memoryview,
    *,
    max_bytes: int = MAX_PUFFIN_BYTES,
) -> DeletionVector:
    """Decode and validate a Puffin v1 file containing one ``deletion-vector-v1`` blob.

    Validates container magic bytes, uncompressed footer flags, footer size and
    magic, footer JSON structure, exactly one uncompressed
    ``deletion-vector-v1`` blob within bounds, blob magic/length/CRC-32,
    64-bit Roaring bitmap structure, and footer ``cardinality`` when declared.
    """
    view = _as_bytes_view(data)
    file_size = len(view)
    if file_size > max_bytes:
        raise PuffinFormatError(
            f"puffin file is {file_size} bytes, exceeding limit of {max_bytes} bytes"
        )
    if file_size < _PUFFIN_MIN_FILE_SIZE:
        raise PuffinFormatError(f"puffin file too small ({file_size} bytes)")
    if bytes(view[0:_PUFFIN_MAGIC_SIZE]) != PUFFIN_MAGIC:
        raise PuffinFormatError("bad puffin magic at header (offset 0)")
    if bytes(view[file_size - _PUFFIN_MAGIC_SIZE : file_size]) != PUFFIN_MAGIC:
        raise PuffinFormatError(
            f"bad puffin magic at footer trailer (offset {file_size - _PUFFIN_MAGIC_SIZE})"
        )

    flags = struct.unpack_from("<I", view, file_size - 8)[0]
    if flags & _PUFFIN_FOOTER_COMPRESSED_FLAG:
        raise PuffinFormatError("compressed puffin footer payloads are not supported")
    if flags != 0:
        raise PuffinFormatError(f"unknown puffin footer flags 0x{flags:x}")

    payload_size = struct.unpack_from("<i", view, file_size - 12)[0]
    payload_start = file_size - _PUFFIN_FOOTER_TAIL_SIZE - payload_size
    if payload_size < 0 or payload_start < _PUFFIN_MAGIC_SIZE * 2:
        raise PuffinFormatError(
            f"puffin footer payload size {payload_size} is out of bounds"
        )
    blob_section_end = payload_start - _PUFFIN_MAGIC_SIZE
    if bytes(view[blob_section_end:payload_start]) != PUFFIN_MAGIC:
        raise PuffinFormatError(
            f"bad puffin magic at footer header (offset {blob_section_end})"
        )

    try:
        footer_text = bytes(view[payload_start : payload_start + payload_size]).decode(
            "utf-8"
        )
        footer = json.loads(footer_text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PuffinFormatError(f"invalid puffin footer JSON: {exc}") from exc

    if not isinstance(footer, dict):
        raise PuffinFormatError("puffin footer payload must be a JSON object")
    blobs = footer.get("blobs")
    if not isinstance(blobs, list):
        raise PuffinFormatError("puffin footer payload has no blobs array")

    dv_blobs: list[dict[str, object]] = []
    for idx, entry in enumerate(blobs):
        if not isinstance(entry, dict):
            raise PuffinFormatError(f"puffin footer blob[{idx}] is not a JSON object")
        blob_type = entry.get("type")
        if not isinstance(blob_type, str):
            raise PuffinFormatError(f"puffin footer blob[{idx}] has no string type")
        if blob_type == DELETION_VECTOR_BLOB_TYPE:
            dv_blobs.append(entry)

    if len(dv_blobs) != 1:
        raise PuffinFormatError(
            f"expected exactly one {DELETION_VECTOR_BLOB_TYPE} blob, found {len(dv_blobs)}"
        )

    blob_meta = dv_blobs[0]
    codec = blob_meta.get("compression-codec")
    if codec is not None:
        raise PuffinFormatError(
            f"compressed {DELETION_VECTOR_BLOB_TYPE} blobs are not supported ({codec!r})"
        )

    raw_offset = blob_meta.get("offset")
    raw_length = blob_meta.get("length")
    if (
        isinstance(raw_offset, bool)
        or not isinstance(raw_offset, int)
        or isinstance(raw_length, bool)
        or not isinstance(raw_length, int)
    ):
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} blob must carry integer offset and length"
        )
    if (
        raw_offset < _PUFFIN_MAGIC_SIZE
        or raw_length < 12
        or raw_offset + raw_length > blob_section_end
    ):
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} blob range [{raw_offset}, +{raw_length}) "
            f"is out of bounds (blob section ends at {blob_section_end})"
        )

    raw_props = blob_meta.get("properties")
    ref_file: str | None = None
    declared_cardinality: int | None = None
    if raw_props is not None:
        if not isinstance(raw_props, dict):
            raise PuffinFormatError(
                f"{DELETION_VECTOR_BLOB_TYPE} blob properties must be a JSON object"
            )
        if "referenced-data-file" in raw_props:
            raw_ref = raw_props["referenced-data-file"]
            if not isinstance(raw_ref, str):
                raise PuffinFormatError(
                    f"{DELETION_VECTOR_BLOB_TYPE} referenced-data-file property must be a string"
                )
            ref_file = raw_ref
        if "cardinality" in raw_props:
            raw_card = raw_props["cardinality"]
            if not isinstance(raw_card, str) or not _CANONICAL_UINT.fullmatch(raw_card):
                raise PuffinFormatError(
                    f"{DELETION_VECTOR_BLOB_TYPE} cardinality property is invalid: {raw_card!r}"
                )
            declared_cardinality = int(raw_card)

    dv = decode_blob(view[raw_offset : raw_offset + raw_length])
    if declared_cardinality is not None and declared_cardinality != dv.cardinality:
        raise PuffinFormatError(
            f"{DELETION_VECTOR_BLOB_TYPE} cardinality mismatch: "
            f"footer declares {declared_cardinality}, bitmap has {dv.cardinality}"
        )
    if ref_file is not None:
        return DeletionVector(
            dv._chunks,
            referenced_data_file=ref_file,
            _cardinality=dv._cardinality,
        )
    return dv


def union_deletion_vectors(
    existing: DeletionVector | Iterable[SupportsIndex],
    added: DeletionVector | Iterable[SupportsIndex],
    *more: DeletionVector | Iterable[SupportsIndex],
    referenced_data_file: str | None = None,
) -> DeletionVector:
    """Compute the bitwise union of two or more deletion vectors or position iterables."""
    first = _coerce_dv(existing)
    rest = [_coerce_dv(added), *(_coerce_dv(m) for m in more)]
    return first.union(*rest, referenced_data_file=referenced_data_file)


def assert_superset(
    superset: DeletionVector | Iterable[SupportsIndex],
    subset: DeletionVector | Iterable[SupportsIndex],
) -> None:
    """Verify every position in ``subset`` is present in ``superset``.

    Raises :class:`DeletionVectorSupersetError` with exact missing count,
    cardinalities, and up to five sample missing positions when any position in
    ``subset`` is absent from ``superset``. Never silently passes.
    """
    sup = _coerce_dv(superset)
    sub = _coerce_dv(subset)

    missing_count = 0
    samples: list[int] = []
    for chunk_key in sorted(sub._chunks):
        sub_container = sub._chunks[chunk_key]
        sup_container = sup._chunks.get(chunk_key)
        remaining_sample = _SAMPLE_MISSING_LIMIT - len(samples)
        chunk_missing, chunk_samples = _missing_in_container(
            sup_container, sub_container, remaining_sample
        )
        if chunk_missing:
            missing_count += chunk_missing
            if chunk_samples:
                base = chunk_key << 16
                samples.extend(base | low16 for low16 in chunk_samples)

    if missing_count > 0:
        sample_tuple = tuple(samples)
        raise DeletionVectorSupersetError(
            f"deletion vector is not a superset: {missing_count} of "
            f"{sub.cardinality} required positions missing "
            f"(superset cardinality={sup.cardinality}, sample missing={sample_tuple})",
            missing_count=missing_count,
            superset_cardinality=sup.cardinality,
            subset_cardinality=sub.cardinality,
            sample_missing=sample_tuple,
        )
