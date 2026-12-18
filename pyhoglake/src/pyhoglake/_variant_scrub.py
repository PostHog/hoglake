"""Pure-Python VARIANT key-path scrubbing (reference implementation for
:mod:`pyhoglake._variant_backend` alongside ``pyhoglake-variant-codec``).
Private.

Removes named object key paths from both shredded Arrow storage and
unshredded/residual VARIANT binary blobs, failing closed on malformed
metadata, value bytes, or storage shapes. Path segments traverse object
fields only; arrays and scalar values are left untouched.
"""

from __future__ import annotations

import struct
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from itertools import accumulate, pairwise
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from . import _variant_codec as codec
from .errors import VariantEncodingError

_EMPTY_OBJECT_BYTES = b"\x02\x00\x00"


# -- key path normalization and trie ------------------------------------------


def normalize_paths(paths: Iterable[str | Sequence[str]]) -> list[tuple[str, ...]]:
    """Normalizes user-supplied key paths into non-empty tuples of UTF-8 strings.

    A ``str`` item is treated as a single top-level key ``(item,)`` (never split
    on dots, so literal dots in key names are unambiguous). A sequence item is
    treated as a nested object path ``(seg0, seg1, ...)``.
    """
    if isinstance(paths, (str, bytes, bytearray, memoryview, Mapping)):
        raise TypeError(
            "paths must be an iterable of key paths, not a single "
            f"{type(paths).__name__}; pass ['key'] or [('key',)]"
        )
    out: list[tuple[str, ...]] = []
    for item in paths:
        if isinstance(item, str):
            _check_segment(item)
            out.append((item,))
            continue
        if isinstance(item, (bytes, bytearray, memoryview)) or not isinstance(
            item, Sequence
        ):
            raise TypeError(
                "each scrub path must be a str or a sequence of str, not "
                f"{type(item).__name__}"
            )
        if len(item) == 0:
            raise ValueError("scrub path must not be empty")
        segs: list[str] = []
        for seg in item:
            if not isinstance(seg, str):
                raise TypeError(
                    f"scrub path segments must be str, not {type(seg).__name__}"
                )
            _check_segment(seg)
            segs.append(seg)
        out.append(tuple(segs))
    return out


def _check_segment(seg: str) -> None:
    try:
        seg.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"scrub path segment is not valid UTF-8: {exc}") from None


@dataclass
class _Trie:
    remove: bool = False
    children: dict[str, _Trie] = field(default_factory=dict)

    @classmethod
    def from_paths(cls, paths: Sequence[Sequence[str]]) -> _Trie:
        root = cls()
        for path in paths:
            if not path:
                raise ValueError("scrub path must not be empty")
            node = root
            subsumed = False
            for seg in path:
                if node.remove:
                    subsumed = True
                    break
                child = node.children.get(seg)
                if child is None:
                    child = cls()
                    node.children[seg] = child
                node = child
            if not subsumed:
                node.remove = True
                node.children.clear()
        return root

    def is_empty(self) -> bool:
        return not self.remove and not self.children


# -- binary VARIANT validation, scrubbing, and canonical re-emission ----------


@dataclass(slots=True)
class _RawNode:
    data: bytes


@dataclass(slots=True)
class _ObjectNode:
    fields: list[tuple[str, _Node]]


@dataclass(slots=True)
class _ArrayNode:
    items: list[_Node]


_Node = _RawNode | _ObjectNode | _ArrayNode


def _collect_node_keys(node: _Node, out: set[str]) -> None:
    if isinstance(node, _ObjectNode):
        for key, child in node.fields:
            out.add(key)
            _collect_node_keys(child, out)
    elif isinstance(node, _ArrayNode):
        for item in node.items:
            _collect_node_keys(item, out)


def _encode_node(node: _Node, ids: dict[str, int]) -> bytes:
    if isinstance(node, _RawNode):
        return node.data
    if isinstance(node, _ObjectNode):
        ordered = sorted(node.fields, key=lambda pair: ids[pair[0]])
        field_ids = [ids[key] for key, _ in ordered]
        values = [_encode_node(child, ids) for _, child in ordered]
        n = len(values)
        offsets = [0, *accumulate(map(len, values))]
        offset_width = codec._width(offsets[-1])
        id_width = codec._width(field_ids[-1] if field_ids else 0)
        large = n > 255
        header = 0x02 | (offset_width - 1) << 2 | (id_width - 1) << 4 | large << 6
        return (
            bytes((header,))
            + n.to_bytes(4 if large else 1, "little")
            + codec._pack(id_width, field_ids)
            + codec._pack(offset_width, offsets)
            + b"".join(values)
        )
    values = [_encode_node(item, ids) for item in node.items]
    n = len(values)
    offsets = [0, *accumulate(map(len, values))]
    offset_width = codec._width(offsets[-1])
    large = n > 255
    header = 0x03 | (offset_width - 1) << 2 | large << 4
    return (
        bytes((header,))
        + n.to_bytes(4 if large else 1, "little")
        + codec._pack(offset_width, offsets)
        + b"".join(values)
    )


def _validate_primitive(data: bytes, pos: int, end: int, type_id: int) -> int:
    body = pos + 1
    if type_id in (0, 1, 2):
        return body
    if type_id in codec._FIXED:
        size, fmt = codec._FIXED[type_id]
        if body + size > end:
            raise codec._bad("a primitive is truncated")
        if type_id == 17:
            (micros,) = struct.unpack_from(fmt, data, body)
            if not 0 <= micros < codec._MICROS_PER_DAY:
                raise codec._bad(
                    f"a time of {micros} microseconds is not a time of day"
                )
        return body + size
    if type_id in (8, 9, 10):
        size, most = codec._DECIMAL_WIDTHS[type_id]
        if body + 1 + size > end:
            raise codec._bad("a decimal is truncated")
        scale = data[body]
        if scale > 38:
            raise codec._bad(f"a decimal has scale {scale}")
        unscaled = int.from_bytes(
            data[body + 1 : body + 1 + size], "little", signed=True
        )
        digits = len(str(abs(unscaled)))
        if digits > most:
            raise codec._bad(
                f"a decimal{size} holds {digits} digits, beyond its {most}"
            )
        return body + 1 + size
    if type_id in (15, 16):
        size = codec._read_uint(data, body, 4, end)
        stop = body + 4 + size
        if stop > end:
            raise codec._bad("a binary or string is truncated")
        if type_id == 16:
            codec._text(data[body + 4 : stop])
        return stop
    if type_id == 20:
        if body + 16 > end:
            raise codec._bad("a uuid is truncated")
        return body + 16
    raise codec._bad(f"unknown primitive type {type_id}")


def _read_object_header(
    data: bytes,
    pos: int,
    end: int,
    head: int,
    names: tuple[str, ...],
    depth: int,
) -> tuple[list[str], int, list[int], dict[int, int], int]:
    large = head >> 4 & 1
    id_width = (head >> 2 & 0x03) + 1
    offset_width = (head & 0x03) + 1
    count_width = 4 if large else 1
    count = codec._read_uint(data, pos + 1, count_width, end)
    codec._check_depth(count, depth)
    ids_at = pos + 1 + count_width
    offsets_at = ids_at + count * id_width
    base = offsets_at + (count + 1) * offset_width
    if base > end:
        raise codec._bad("an object header is truncated")
    ids = [
        codec._read_uint(data, ids_at + i * id_width, id_width, end)
        for i in range(count)
    ]
    offsets = [
        codec._read_uint(data, offsets_at + i * offset_width, offset_width, end)
        for i in range(count + 1)
    ]
    stop = base + offsets[-1]
    if stop > end:
        raise codec._bad("an object is truncated")
    if any(field_id >= len(names) for field_id in ids):
        raise codec._bad("an object field id is beyond the metadata")
    keys = [names[field_id] for field_id in ids]
    encoded = [key.encode("utf-8") for key in keys]
    in_order = all(a < b for a, b in pairwise(encoded))
    if not in_order:
        repeated = codec._first_repeat(keys)
        if repeated is not None:
            raise codec._bad(
                f"an object has two fields named {codec._quoted(repeated)}"
            )
    starts = sorted(offsets[:-1])
    if any(a == b for a, b in pairwise(starts)):
        raise codec._bad("two object fields start at one offset")
    if not starts and offsets[-1]:
        raise codec._bad("an empty object's last offset is not 0")
    if starts and starts[0]:
        raise codec._bad("no object field starts at offset 0")
    ends = dict(zip(starts, [*starts[1:], offsets[-1]], strict=False))
    return keys, base, offsets, ends, stop


def _validate_at(
    data: bytes, pos: int, end: int, names: tuple[str, ...], depth: int
) -> int:
    if pos >= end:
        raise codec._bad("truncated")
    header = data[pos]
    basic, head = header & 0x03, header >> 2
    if basic == 1:
        stop = pos + 1 + head
        if stop > end:
            raise codec._bad("a short string is truncated")
        codec._text(data[pos + 1 : stop])
        return stop
    if basic == 0:
        return _validate_primitive(data, pos, end, head)
    if basic == 2:
        keys, base, offsets, ends, stop = _read_object_header(
            data, pos, end, head, names, depth
        )
        for index, key in enumerate(keys):
            start = base + offsets[index]
            try:
                value_end = _validate_at(data, start, stop, names, depth + 1)
                if value_end != base + ends[offsets[index]]:
                    raise codec._bad(
                        "an object field does not end where the next value begins"
                    )
            except codec._Invalid as exc:
                exc.trail.append(key)
                raise
        return stop
    large = head >> 2 & 1
    offset_width = (head & 0x03) + 1
    count_width = 4 if large else 1
    count = codec._read_uint(data, pos + 1, count_width, end)
    codec._check_depth(count, depth)
    offsets_at = pos + 1 + count_width
    base = offsets_at + (count + 1) * offset_width
    if base > end:
        raise codec._bad("an array header is truncated")
    offsets = [
        codec._read_uint(data, offsets_at + i * offset_width, offset_width, end)
        for i in range(count + 1)
    ]
    stop = base + offsets[-1]
    if stop > end:
        raise codec._bad("an array is truncated")
    if offsets[0]:
        raise codec._bad(
            "the first array element does not start at offset 0"
            if count
            else "an empty array's last offset is not 0"
        )
    for index in range(count):
        try:
            value_end = _validate_at(
                data, base + offsets[index], stop, names, depth + 1
            )
            if value_end != base + offsets[index + 1]:
                raise codec._bad("an array element does not end at the next offset")
        except codec._Invalid as exc:
            exc.trail.append(index)
            raise
    return stop


def _validate_only(data: bytes, names: tuple[str, ...], depth: int) -> None:
    end = _validate_at(data, 0, len(data), names, depth)
    if end != len(data):
        raise codec._bad(f"{len(data) - end} bytes follow the value")


def _parse_at(
    data: bytes,
    pos: int,
    end: int,
    names: tuple[str, ...],
    trie: _Trie | None,
    depth: int,
) -> tuple[_Node, int, bool]:
    if pos >= end:
        raise codec._bad("truncated")
    header = data[pos]
    basic, head = header & 0x03, header >> 2
    if basic == 1:
        stop = pos + 1 + head
        if stop > end:
            raise codec._bad("a short string is truncated")
        codec._text(data[pos + 1 : stop])
        return _RawNode(data[pos:stop]), stop, False
    if basic == 0:
        stop = _validate_primitive(data, pos, end, head)
        return _RawNode(data[pos:stop]), stop, False
    if basic == 2:
        keys, base, offsets, ends, stop = _read_object_header(
            data, pos, end, head, names, depth
        )
        fields: list[tuple[str, _Node]] = []
        changed = False
        for index, key in enumerate(keys):
            start = base + offsets[index]
            expected_end = base + ends[offsets[index]]
            sub = trie.children.get(key) if trie is not None else None
            if sub is not None and sub.remove:
                try:
                    value_end = _validate_at(data, start, stop, names, depth + 1)
                    if value_end != expected_end:
                        raise codec._bad(
                            "an object field does not end where the next value begins"
                        )
                except codec._Invalid as exc:
                    exc.trail.append(key)
                    raise
                changed = True
            else:
                try:
                    child, value_end, child_changed = _parse_at(
                        data, start, stop, names, sub, depth + 1
                    )
                    if value_end != expected_end:
                        raise codec._bad(
                            "an object field does not end where the next value begins"
                        )
                except codec._Invalid as exc:
                    exc.trail.append(key)
                    raise
                changed = changed or child_changed
                fields.append((key, child))
        return _ObjectNode(fields), stop, changed
    large = head >> 2 & 1
    offset_width = (head & 0x03) + 1
    count_width = 4 if large else 1
    count = codec._read_uint(data, pos + 1, count_width, end)
    codec._check_depth(count, depth)
    offsets_at = pos + 1 + count_width
    base = offsets_at + (count + 1) * offset_width
    if base > end:
        raise codec._bad("an array header is truncated")
    offsets = [
        codec._read_uint(data, offsets_at + i * offset_width, offset_width, end)
        for i in range(count + 1)
    ]
    stop = base + offsets[-1]
    if stop > end:
        raise codec._bad("an array is truncated")
    if offsets[0]:
        raise codec._bad(
            "the first array element does not start at offset 0"
            if count
            else "an empty array's last offset is not 0"
        )
    items: list[_Node] = []
    for index in range(count):
        try:
            child, value_end, _ = _parse_at(
                data, base + offsets[index], stop, names, None, depth + 1
            )
            if value_end != base + offsets[index + 1]:
                raise codec._bad("an array element does not end at the next offset")
        except codec._Invalid as exc:
            exc.trail.append(index)
            raise
        items.append(child)
    return _ArrayNode(items), stop, False


def _parse_and_scrub(
    data: bytes, names: tuple[str, ...], trie: _Trie | None, depth: int
) -> tuple[_Node, bool]:
    active = None if trie is None or trie.is_empty() else trie
    node, end, changed = _parse_at(data, 0, len(data), names, active, depth)
    if end != len(data):
        raise codec._bad(f"{len(data) - end} bytes follow the value")
    return node, changed


def scrub_blob(metadata: bytes, value: bytes, trie: _Trie) -> tuple[bytes, bytes, bool]:
    """Scrubs a single VARIANT ``(metadata, value)`` pair."""
    names = codec.decode_metadata(metadata, strict=False, canonical=False)
    if trie.is_empty() or not any(name in trie.children for name in names):
        _validate_only(value, names, 0)
        return metadata, value, False
    node, changed = _parse_and_scrub(value, names, trie, 0)
    if not changed:
        return metadata, value, False
    keys: set[str] = set()
    _collect_node_keys(node, keys)
    new_meta, ids = codec._metadata(keys)
    new_val = _encode_node(node, ids)
    return new_meta, new_val, True


def scrub_blobs(
    metadata: Sequence[bytes | None],
    value: Sequence[bytes | None],
    paths: Sequence[Sequence[str]],
) -> tuple[list[bytes | None], list[bytes | None], list[bool]]:
    """Scrubs a batch of optional VARIANT ``(metadata, value)`` pairs."""
    if len(metadata) != len(value):
        raise ValueError("metadata and value must have the same length")
    trie = _Trie.from_paths(paths)
    out_meta: list[bytes | None] = []
    out_val: list[bytes | None] = []
    changed: list[bool] = []
    for row, (m, v) in enumerate(zip(metadata, value, strict=True)):
        if m is None and v is None:
            out_meta.append(None)
            out_val.append(None)
            changed.append(False)
            continue
        if m is None:
            raise VariantEncodingError(
                codec._message(None, row, "$", "a present row has no metadata"),
                row=row,
                path="$",
                reason="invalid_shredding",
            )
        if v is None:
            raise VariantEncodingError(
                codec._message(None, row, "$", "a present row has no value"),
                row=row,
                path="$",
                reason="invalid_shredding",
            )
        try:
            sm, sv, ch = scrub_blob(m, v, trie)
        except codec._Invalid as exc:
            path = exc.path()
            raise VariantEncodingError(
                codec._message(None, row, path, exc.detail),
                row=row,
                path=path,
                reason=exc.reason,
            ) from None
        out_meta.append(sm)
        out_val.append(sv)
        changed.append(ch)
    return out_meta, out_val, changed


# -- shredded & unshredded Arrow storage scrubbing ----------------------------


class _RowPlan:
    __slots__ = ("blob_nodes", "changed", "removed_fields", "surviving_keys")

    def __init__(self) -> None:
        self.changed = False
        self.surviving_keys: set[str] = set()
        self.blob_nodes: list[tuple[_GroupScrubber, int, _Node | None]] = []
        self.removed_fields: list[tuple[_GroupScrubber, int, int]] = []


class _GroupScrubber:
    def __init__(
        self,
        group: pa.Array,
        path: tuple[str, ...],
        depth: int,
        *,
        top: bool = False,
        element: bool = False,
    ) -> None:
        kind = group.type
        if not pa.types.is_struct(kind):
            raise codec._bad(
                f"{codec._column_path(''.join(map(codec.member, path)))} is "
                f"{codec._type_text(kind)}, not a group",
                "invalid_shredding",
            )
        names = codec._unique_names(kind)
        extra = names - {"value", "typed_value", *(["metadata"] if top else [])}
        if extra:
            raise codec._bad(
                f"a group has a column {codec._quoted(min(extra))}", "invalid_shredding"
            )
        if "value" not in names and not element:
            raise codec._bad("a group has no value column", "invalid_shredding")

        self.array = group
        self.kind = kind
        self.depth = depth
        self.present: list[bool] | None = None if top else group.is_valid().to_pylist()
        self.value_array: pa.Array | None = None
        self.value_nullable = True
        self.values: list[bytes | None] | None = None
        if "value" in names:
            vfield = kind.field("value")
            codec._binary_column(vfield)
            self.value_array = group.field("value")
            self.value_nullable = vfield.nullable
            self.values = self.value_array.to_pylist()

        self.typed_array: pa.Array | None = None
        self.typed_valid: list[bool] | None = None
        self.shape_kind: str | None = None  # "object", "array", "leaf"
        self.children: list[tuple[str, _GroupScrubber]] = []
        self.declared: set[str] = set()
        self.list_offsets: list[int] = []
        self.list_element: _GroupScrubber | None = None
        self.leaf_raw: list[Any] = []
        self.leaf_validate: Any = None

        if "typed_value" in names:
            typed = group.field("typed_value")
            self.typed_array = typed
            self.typed_valid = typed.is_valid().to_pylist()
            tkind = typed.type
            container = (
                pa.types.is_struct(tkind)
                or pa.types.is_list(tkind)
                or pa.types.is_large_list(tkind)
            )
            if container and depth > codec.MAX_VARIANT_DEPTH:
                raise codec._bad(
                    f"the storage shreds values nested more than "
                    f"{codec.MAX_VARIANT_DEPTH} levels deep",
                    "nesting_too_deep",
                )
            if pa.types.is_struct(tkind):
                self.shape_kind = "object"
                codec._unique_names(tkind)
                self.children = [
                    (
                        f.name,
                        _GroupScrubber(
                            typed.field(i), (*path, "typed_value", f.name), depth + 1
                        ),
                    )
                    for i, f in enumerate(tkind)
                ]
                self.declared = {name for name, _ in self.children}
            elif pa.types.is_list(tkind) or pa.types.is_large_list(tkind):
                self.shape_kind = "array"
                self.list_offsets = typed.offsets.to_pylist()
                self.list_element = _GroupScrubber(
                    typed.values,
                    (*path, "typed_value", "list", "element"),
                    depth + 1,
                    element=True,
                )
            else:
                self.shape_kind = "leaf"
                self.leaf_raw, self.leaf_validate = codec._leaves(typed)

        # Per-chunk accumulated edits.
        self.value_edits: dict[int, bytes | None] = {}
        self.removed_fields: list[set[int]] = [set() for _ in self.children]

    def occupied(self, i: int) -> bool:
        if self.present is not None and not self.present[i]:
            return False
        has_val = self.values is not None and self.values[i] is not None
        has_typed = self.typed_valid is not None and self.typed_valid[i]
        return has_val or has_typed

    def validate_only(self, i: int, names: tuple[str, ...]) -> None:
        if self.present is not None and not self.present[i]:
            return
        raw = self.values[i] if self.values is not None else None
        if self.typed_valid is not None:
            if not self.typed_valid[i]:
                if raw is not None:
                    if self.shape_kind == "object":
                        node, _ = _parse_and_scrub(raw, names, None, self.depth)
                        if isinstance(node, _ObjectNode):
                            raise codec._bad(
                                "an object is in value while typed_value is null",
                                "invalid_shredding",
                            )
                    else:
                        _validate_only(raw, names, self.depth)
                return
            if self.shape_kind == "object":
                if self.depth >= codec.MAX_VARIANT_DEPTH:
                    occ = sum(1 for _, c in self.children if c.occupied(i))
                    codec._check_depth(occ, self.depth)
                for name, child in self.children:
                    try:
                        child.validate_only(i, names)
                    except codec._Invalid as exc:
                        exc.trail.append(name)
                        raise
                if raw is not None:
                    node, _ = _parse_and_scrub(raw, names, None, self.depth)
                    if not isinstance(node, _ObjectNode):
                        raise codec._bad(
                            "a non-object value has shredded fields",
                            "invalid_shredding",
                        )
                    _check_residual_disjoint(node, self.declared)
                return
            if self.shape_kind == "array":
                if raw is not None:
                    raise codec._bad(
                        "an array has a value as well as typed_value",
                        "invalid_shredding",
                    )
                start, stop = self.list_offsets[i], self.list_offsets[i + 1]
                codec._check_depth(stop - start, self.depth)
                assert self.list_element is not None
                for pos in range(start, stop):
                    try:
                        self.list_element.validate_only(pos, names)
                    except codec._Invalid as exc:
                        exc.trail.append(pos - start)
                        raise
                return
            # leaf
            if raw is not None:
                raise codec._bad(
                    "a primitive has both value and typed_value", "invalid_shredding"
                )
            if self.leaf_validate is not None:
                self.leaf_validate(self.leaf_raw[i])
            return
        if raw is not None:
            _validate_only(raw, names, self.depth)

    def inspect(
        self, i: int, names: tuple[str, ...], trie: _Trie | None, plan: _RowPlan
    ) -> None:
        if self.present is not None and not self.present[i]:
            return
        raw = self.values[i] if self.values is not None else None
        if self.typed_valid is not None:
            if not self.typed_valid[i]:
                if raw is not None:
                    node, changed = _parse_and_scrub(raw, names, trie, self.depth)
                    if self.shape_kind == "object" and isinstance(node, _ObjectNode):
                        raise codec._bad(
                            "an object is in value while typed_value is null",
                            "invalid_shredding",
                        )
                    plan.changed = plan.changed or changed
                    _collect_node_keys(node, plan.surviving_keys)
                    plan.blob_nodes.append((self, i, node))
                return
            if self.shape_kind == "object":
                if self.depth >= codec.MAX_VARIANT_DEPTH:
                    occ = sum(1 for _, c in self.children if c.occupied(i))
                    codec._check_depth(occ, self.depth)
                for field_idx, (name, child) in enumerate(self.children):
                    if not child.occupied(i):
                        continue
                    sub = trie.children.get(name) if trie is not None else None
                    if sub is not None and sub.remove:
                        try:
                            child.validate_only(i, names)
                        except codec._Invalid as exc:
                            exc.trail.append(name)
                            raise
                        plan.changed = True
                        plan.removed_fields.append((self, field_idx, i))
                    else:
                        plan.surviving_keys.add(name)
                        try:
                            child.inspect(i, names, sub, plan)
                        except codec._Invalid as exc:
                            exc.trail.append(name)
                            raise
                if raw is not None:
                    active = None if trie is None or trie.is_empty() else trie
                    if active is not None:
                        orig, _ = _parse_and_scrub(raw, names, None, self.depth)
                        if not isinstance(orig, _ObjectNode):
                            raise codec._bad(
                                "a non-object value has shredded fields",
                                "invalid_shredding",
                            )
                        _check_residual_disjoint(orig, self.declared)
                    node, changed = _parse_and_scrub(raw, names, active, self.depth)
                    if not isinstance(node, _ObjectNode):
                        raise codec._bad(
                            "a non-object value has shredded fields",
                            "invalid_shredding",
                        )
                    if active is None:
                        _check_residual_disjoint(node, self.declared)
                    plan.changed = plan.changed or changed
                    if changed and not node.fields:
                        plan.blob_nodes.append((self, i, None))
                    else:
                        _collect_node_keys(node, plan.surviving_keys)
                        plan.blob_nodes.append((self, i, node))
                return
            if self.shape_kind == "array":
                if raw is not None:
                    raise codec._bad(
                        "an array has a value as well as typed_value",
                        "invalid_shredding",
                    )
                start, stop = self.list_offsets[i], self.list_offsets[i + 1]
                codec._check_depth(stop - start, self.depth)
                assert self.list_element is not None
                for pos in range(start, stop):
                    try:
                        self.list_element.inspect(pos, names, None, plan)
                    except codec._Invalid as exc:
                        exc.trail.append(pos - start)
                        raise
                return
            # leaf
            if raw is not None:
                raise codec._bad(
                    "a primitive has both value and typed_value", "invalid_shredding"
                )
            if self.leaf_validate is not None:
                self.leaf_validate(self.leaf_raw[i])
            return
        # Unshredded / variant group.
        if raw is not None:
            node, changed = _parse_and_scrub(raw, names, trie, self.depth)
            plan.changed = plan.changed or changed
            _collect_node_keys(node, plan.surviving_keys)
            plan.blob_nodes.append((self, i, node))

    def has_typed_edits(self) -> bool:
        if any(self.removed_fields):
            return True
        if self.shape_kind == "object":
            return any(c.has_edits() for _, c in self.children)
        if self.shape_kind == "array":
            assert self.list_element is not None
            return self.list_element.has_edits()
        return False

    def has_edits(self) -> bool:
        return bool(self.value_edits) or self.has_typed_edits()

    def rebuild_children(
        self, keep: list[int], clear: list[bool], identity: bool
    ) -> tuple[pa.Array | None, pa.Array | None]:
        any_clear = any(clear)
        new_value: pa.Array | None = None
        if self.value_array is not None:
            assert self.values is not None
            if identity and not any_clear and not self.value_edits:
                new_value = self.value_array
            else:
                new_value = _rebuild_binary(
                    self.values, self.value_array.type, keep, clear, self.value_edits
                )

        new_typed: pa.Array | None = None
        if self.typed_array is not None:
            assert self.typed_valid is not None
            if identity and not any_clear and not self.has_typed_edits():
                new_typed = self.typed_array
            elif self.shape_kind == "object":
                valid = [
                    not c and self.typed_valid[orig]
                    for orig, c in zip(keep, clear, strict=True)
                ]
                mask = (
                    None
                    if all(valid)
                    else pa.array([not ok for ok in valid], pa.bool_())
                )
                child_arrays = []
                for field_idx, (_, child) in enumerate(self.children):
                    removed = self.removed_fields[field_idx]
                    child_clear = [
                        not valid[pos] or orig in removed
                        for pos, orig in enumerate(keep)
                    ]
                    child_arrays.append(
                        child.rebuild_group(keep, child_clear, identity)
                    )
                new_typed = pa.StructArray.from_arrays(
                    child_arrays, fields=list(self.typed_array.type), mask=mask
                )
            elif self.shape_kind == "array":
                assert self.list_element is not None
                valid = []
                offsets = [0]
                elem_keep: list[int] = []
                elem_clear: list[bool] = []
                for orig, c in zip(keep, clear, strict=True):
                    if c or not self.typed_valid[orig]:
                        valid.append(False)
                        offsets.append(len(elem_keep))
                    else:
                        valid.append(True)
                        for el in range(
                            self.list_offsets[orig], self.list_offsets[orig + 1]
                        ):
                            elem_keep.append(el)
                            elem_clear.append(False)
                        offsets.append(len(elem_keep))
                child_identity = len(elem_keep) == len(self.list_element.array) and all(
                    i == k for i, k in enumerate(elem_keep)
                )
                rebuilt_el = self.list_element.rebuild_group(
                    elem_keep, elem_clear, child_identity
                )
                mask = (
                    None
                    if all(valid)
                    else pa.array([not ok for ok in valid], pa.bool_())
                )
                if pa.types.is_large_list(self.typed_array.type):
                    new_typed = pa.LargeListArray.from_arrays(
                        pa.array(offsets, pa.int64()),
                        rebuilt_el,
                        type=self.typed_array.type,
                        mask=mask,
                    )
                else:
                    new_typed = pa.ListArray.from_arrays(
                        pa.array(offsets, pa.int32()),
                        rebuilt_el,
                        type=self.typed_array.type,
                        mask=mask,
                    )
            else:
                new_typed = _rebuild_leaf(
                    self.typed_array, self.typed_valid, keep, clear
                )

        return new_value, new_typed

    def rebuild_group(
        self, keep: list[int], clear: list[bool], identity: bool
    ) -> pa.Array:
        any_clear = any(clear)
        if identity and not any_clear and not self.has_edits():
            return self.array
        new_val, new_typed = self.rebuild_children(keep, clear, identity)
        columns: list[pa.Array] = []
        for f in self.kind:
            if f.name == "value":
                assert new_val is not None
                columns.append(new_val)
            elif f.name == "typed_value":
                assert new_typed is not None
                columns.append(new_typed)
            else:
                raise AssertionError(f"unexpected group column {f.name}")
        if self.array.null_count == 0:
            mask = None
        else:
            assert self.present is not None
            valid = [
                c or self.present[orig] for orig, c in zip(keep, clear, strict=True)
            ]
            mask = (
                None if all(valid) else pa.array([not ok for ok in valid], pa.bool_())
            )
        return pa.StructArray.from_arrays(columns, fields=list(self.kind), mask=mask)


def _check_residual_disjoint(node: _ObjectNode, declared: set[str]) -> None:
    clash = [k for k, _ in node.fields if k in declared]
    if clash:
        raise codec._bad(
            f"shredded field {codec._quoted(min(clash))} is in value too",
            "invalid_shredding",
        )


def _rebuild_binary(
    orig: list[bytes | None],
    kind: pa.DataType,
    keep: list[int],
    clear: list[bool],
    edits: dict[int, bytes | None],
) -> pa.Array:
    out: list[bytes | None] = []
    for o, c in zip(keep, clear, strict=True):
        if c:
            out.append(None)
        elif o in edits:
            out.append(edits[o])
        else:
            out.append(orig[o])
    return pa.array(out, type=kind)


def _rebuild_leaf(
    orig: pa.Array, valid: list[bool], keep: list[int], clear: list[bool]
) -> pa.Array:
    indices = pa.array(
        [None if (c or not valid[o]) else o for o, c in zip(keep, clear, strict=True)],
        type=pa.int64(),
    )
    if isinstance(orig.type, pa.ExtensionType):
        return pa.ExtensionArray.from_storage(orig.type, pc.take(orig.storage, indices))
    return pc.take(orig, indices)


def _scrub_chunk(
    chunk: pa.Array,
    trie: _Trie,
    *,
    column: str | None,
    nullable: bool,
    row_offset: int,
) -> tuple[pa.StructArray, pa.BooleanArray, int]:
    try:
        kind = chunk.type
        if not pa.types.is_struct(kind) or "metadata" not in codec._unique_names(kind):
            raise codec._bad(
                "VARIANT storage is a struct with a metadata column",
                "invalid_shredding",
            )
        codec._binary_column(kind.field("metadata"))
        metadata_array = chunk.field("metadata")
        metadata = metadata_array.to_pylist()
        valid = chunk.is_valid().to_pylist()
        root = _GroupScrubber(chunk, (), 0, top=True)
    except codec._Invalid as exc:
        raise VariantEncodingError(
            codec._message(column, None, None, exc.detail),
            column=column,
            reason=exc.reason,
        ) from None

    n = len(chunk)
    changed_flags = [False] * n
    changed_rows = 0
    meta_edits: dict[int, bytes | None] = {}
    active_trie = None if trie.is_empty() else trie

    for i in range(n):
        if not valid[i]:
            if not nullable:
                raise VariantEncodingError(
                    codec._message(
                        column, row_offset + i, None, "SQL NULL into a NOT NULL column"
                    ),
                    column=column,
                    row=row_offset + i,
                    reason="sql_null_in_not_null",
                )
            continue
        raw_meta = metadata[i]
        if raw_meta is None:
            raise VariantEncodingError(
                codec._message(
                    column, row_offset + i, "$", "a present row has no metadata"
                ),
                column=column,
                row=row_offset + i,
                path="$",
                reason="invalid_shredding",
            )
        try:
            names = codec.decode_metadata(raw_meta, strict=False, canonical=False)
            plan = _RowPlan()
            root.inspect(i, names, active_trie, plan)
        except codec._Invalid as exc:
            path = exc.path()
            raise VariantEncodingError(
                codec._message(column, row_offset + i, path, exc.detail),
                column=column,
                row=row_offset + i,
                path=path,
                reason=exc.reason,
            ) from None

        if not plan.changed:
            continue
        changed_flags[i] = True
        changed_rows += 1
        new_meta, ids = codec._metadata(plan.surviving_keys)
        meta_edits[i] = new_meta
        for grp, idx, opt_node in plan.blob_nodes:
            if opt_node is not None:
                grp.value_edits[idx] = _encode_node(opt_node, ids)
            elif grp.value_nullable:
                grp.value_edits[idx] = None
            else:
                grp.value_edits[idx] = _EMPTY_OBJECT_BYTES
        for grp, field_idx, idx in plan.removed_fields:
            grp.removed_fields[field_idx].add(idx)

    mask_array = pa.array(changed_flags, type=pa.bool_())
    if changed_rows == 0:
        assert isinstance(chunk, pa.StructArray)
        return chunk, mask_array, 0

    keep = list(range(n))
    clear = [False] * n
    new_meta_col = _rebuild_binary(
        metadata, metadata_array.type, keep, clear, meta_edits
    )
    new_val_col, new_typed_col = root.rebuild_children(keep, clear, True)
    columns: list[pa.Array] = []
    for f in kind:
        if f.name == "metadata":
            columns.append(new_meta_col)
        elif f.name == "value":
            assert new_val_col is not None
            columns.append(new_val_col)
        elif f.name == "typed_value":
            assert new_typed_col is not None
            columns.append(new_typed_col)
        else:
            raise AssertionError(f"unexpected root column {f.name}")
    outer_mask = (
        None
        if chunk.null_count == 0
        else pa.array([not ok for ok in valid], type=pa.bool_())
    )
    rebuilt = pa.StructArray.from_arrays(columns, fields=list(kind), mask=outer_mask)
    return rebuilt, mask_array, changed_rows


def scrub_storage(
    chunks: list[pa.Array],
    paths: Sequence[Sequence[str]],
    *,
    column: str | None = None,
    nullable: bool = True,
) -> tuple[list[pa.StructArray], list[pa.BooleanArray], int]:
    """Scrubs targeted key paths from VARIANT storage chunks."""
    trie = _Trie.from_paths(paths)
    out_chunks: list[pa.StructArray] = []
    out_masks: list[pa.BooleanArray] = []
    total_changed = 0
    row_offset = 0
    for chunk in chunks:
        rebuilt, mask, changed = _scrub_chunk(
            chunk, trie, column=column, nullable=nullable, row_offset=row_offset
        )
        out_chunks.append(rebuilt)
        out_masks.append(mask)
        total_changed += changed
        row_offset += len(chunk)
    return out_chunks, out_masks, total_changed
