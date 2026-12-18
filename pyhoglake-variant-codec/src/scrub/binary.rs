//! Binary VARIANT metadata/value validation, key-path scrubbing, surviving-key
//! collection, and canonical re-emission.
//!
//! Primitives are validated strictly and kept as raw byte slices (`Node::Raw`)
//! so every Variant primitive type (including float32, nanosecond timestamps,
//! signed zeros, NaN payloads, decimals, dates, times, binary, and UUIDs) is
//! preserved bit-for-bit without round-tripping through decoded values.

use std::collections::HashSet;

use super::{bad, ensure, BlobResult, Trie};
use crate::consts::{ARRAY, EMPTY_METADATA, MAX_DEPTH, MAX_SMALL_COUNT, METADATA_SORTED, OBJECT};
use crate::decode::{Fault, Part, Step};

/// A validated binary VARIANT node ready for key collection and re-emission.
#[derive(Clone, Debug)]
pub enum Node<'a> {
    /// Any validated primitive (including short/long string): exact original bytes.
    Raw(&'a [u8]),
    /// A validated (and possibly scrubbed) object: `(key, child)`.
    Object(Vec<(&'a str, Node<'a>)>),
    /// A validated array: elements.
    Array(Vec<Node<'a>>),
}

impl<'a> Node<'a> {
    /// Appends every surviving object key in this subtree to `out`.
    pub fn collect_keys(&self, out: &mut Vec<&'a str>) {
        match self {
            Node::Raw(_) => {}
            Node::Object(fields) => {
                for (key, value) in fields {
                    out.push(key);
                    value.collect_keys(out);
                }
            }
            Node::Array(items) => {
                for item in items {
                    item.collect_keys(out);
                }
            }
        }
    }
}

/// The fewest bytes, 1 to 4, of an unsigned integer that holds `n`.
pub fn smallest_width(n: usize) -> usize {
    1 + usize::from(n > 0xFF) + usize::from(n > 0xFFFF) + usize::from(n > 0xFF_FFFF)
}

fn put_uint(out: &mut Vec<u8>, width: usize, n: usize) {
    out.extend_from_slice(&u32::try_from(n).expect("a Variant offset fits 32 bits").to_le_bytes());
    out.truncate(out.len() - 4 + width);
}

fn read_uint(data: &[u8], pos: usize, width: usize, end: usize) -> Result<usize, Fault> {
    ensure(pos.checked_add(width).is_some_and(|stop| stop <= end), || bad("truncated"))?;
    Ok(data[pos..pos + width].iter().rev().fold(0, |n, &b| (n << 8) | usize::from(b)))
}

fn span(count: usize, width: usize) -> usize {
    count.saturating_add(1).saturating_mul(width)
}

fn signed(bytes: &[u8]) -> i128 {
    let negative = bytes.last().is_some_and(|&b| b & 0x80 != 0);
    bytes.iter().rev().fold(if negative { -1 } else { 0 }, |n, &b| (n << 8) | i128::from(b))
}

fn check_utf8(raw: &[u8]) -> Result<&str, Fault> {
    std::str::from_utf8(raw).map_err(|_| bad("a string is not UTF-8"))
}

pub fn check_depth(count: usize, depth: usize) -> Result<(), Fault> {
    let detail =
        || Fault::new("nesting_too_deep", vec![Part::Text(format!("nested more than {MAX_DEPTH} levels deep"))]);
    ensure(count == 0 || depth < MAX_DEPTH, detail)
}

/// Validates and parses a VARIANT metadata dictionary buffer (VE:74-146).
pub fn parse_metadata(data: &[u8]) -> Result<Vec<&str>, Fault> {
    let header = *data.first().ok_or_else(|| bad("the metadata is empty"))?;
    ensure(header & 0x0F == 1, || bad(format!("metadata version {}, not 1", header & 0x0F)))?;
    let (width, end) = (usize::from(header >> 6) + 1, data.len());
    let count = read_uint(data, 1, width, end)?;
    ensure(span(count, width) <= end - (1 + width), || bad("the metadata is truncated"))?;
    let offsets =
        (0..=count).map(|i| read_uint(data, 1 + width + i * width, width, end)).collect::<Result<Vec<_>, _>>()?;
    let base = 1 + width + (count + 1) * width;
    let climbs = offsets[0] == 0 && offsets.windows(2).all(|pair| pair[0] <= pair[1]);
    ensure(climbs, || bad("the metadata offsets do not climb from 0"))?;
    ensure(base + offsets[count] == end, || bad("the metadata length does not match its offsets"))?;
    let mut names = Vec::with_capacity(count);
    for pair in offsets.windows(2) {
        let s = std::str::from_utf8(&data[base + pair[0]..base + pair[1]])
            .map_err(|_| bad("a metadata string is not UTF-8"))?;
        names.push(s);
    }
    Ok(names)
}

/// Emits a canonical VARIANT metadata dictionary for sorted, deduplicated keys.
pub fn encode_metadata(sorted_keys: &[&str]) -> Vec<u8> {
    if sorted_keys.is_empty() {
        return EMPTY_METADATA.to_vec();
    }
    let total: usize = sorted_keys.iter().map(|k| k.len()).sum();
    let w = smallest_width(total.max(sorted_keys.len()));
    let mut out = Vec::with_capacity(1 + w + (sorted_keys.len() + 1) * w + total);
    out.push(METADATA_SORTED | ((w as u8 - 1) << 6));
    put_uint(&mut out, w, sorted_keys.len());
    put_uint(&mut out, w, 0);
    let mut offset = 0;
    for key in sorted_keys {
        offset += key.len();
        put_uint(&mut out, w, offset);
    }
    for key in sorted_keys {
        out.extend_from_slice(key.as_bytes());
    }
    out
}

/// Emits a validated `Node` into canonical VARIANT value bytes using `sorted_keys`
/// as the dictionary (field id = binary search index in `sorted_keys`).
pub fn encode_node(node: &Node<'_>, sorted_keys: &[&str], out: &mut Vec<u8>) {
    match node {
        Node::Raw(slice) => out.extend_from_slice(slice),
        Node::Object(fields) => {
            // Sort by key (UTF-8 byte order == field-id order in sorted_keys).
            let mut order: Vec<usize> = (0..fields.len()).collect();
            order.sort_unstable_by(|&a, &b| fields[a].0.cmp(fields[b].0));
            let mut ids = Vec::with_capacity(fields.len());
            let mut offsets = Vec::with_capacity(fields.len() + 1);
            let mut body = Vec::new();
            for &idx in &order {
                let (key, child) = &fields[idx];
                let id = sorted_keys.binary_search(key).expect("every surviving key is in the rebuilt metadata");
                ids.push(id);
                offsets.push(body.len());
                encode_node(child, sorted_keys, &mut body);
            }
            let total = body.len();
            offsets.push(total);
            let n = fields.len();
            let ow = smallest_width(total);
            let iw = smallest_width(ids.last().copied().unwrap_or(0));
            let large = n > MAX_SMALL_COUNT;
            out.push(OBJECT | ((ow as u8 - 1) << 2) | ((iw as u8 - 1) << 4) | (u8::from(large) << 6));
            put_uint(out, if large { 4 } else { 1 }, n);
            for id in ids {
                put_uint(out, iw, id);
            }
            for offset in offsets {
                put_uint(out, ow, offset);
            }
            out.extend_from_slice(&body);
        }
        Node::Array(items) => {
            let mut offsets = Vec::with_capacity(items.len() + 1);
            let mut body = Vec::new();
            for item in items {
                offsets.push(body.len());
                encode_node(item, sorted_keys, &mut body);
            }
            let total = body.len();
            offsets.push(total);
            let n = items.len();
            let ow = smallest_width(total);
            let large = n > MAX_SMALL_COUNT;
            out.push(ARRAY | ((ow as u8 - 1) << 2) | (u8::from(large) << 4));
            put_uint(out, if large { 4 } else { 1 }, n);
            for offset in offsets {
                put_uint(out, ow, offset);
            }
            out.extend_from_slice(&body);
        }
    }
}

/// Validates and scrubs a single VARIANT value buffer at `depth`.
///
/// Returns `(node, changed)`. Fails closed on any malformed bytes.
pub fn parse_and_scrub<'a>(
    data: &'a [u8],
    names: &[&'a str],
    trie: Option<&Trie>,
    depth: usize,
) -> Result<(Node<'a>, bool), Fault> {
    let active_trie = trie.filter(|t| !t.is_empty());
    let (node, end, changed) = parse_at(data, 0, data.len(), names, active_trie, depth)?;
    ensure(end == data.len(), || bad(format!("{} bytes follow the value", data.len() - end)))?;
    Ok((node, changed))
}

/// Zero-allocation validation of a VARIANT value buffer at `depth` (used when
/// no target key can match, to guarantee fail-closed semantics on clean rows).
pub fn validate_only(data: &[u8], names: &[&str], depth: usize) -> Result<(), Fault> {
    let end = validate_at(data, 0, data.len(), names, depth)?;
    ensure(end == data.len(), || bad(format!("{} bytes follow the value", data.len() - end)))?;
    Ok(())
}

/// Scrubs targeted key paths from a single VARIANT `(metadata, value)` binary pair.
pub fn scrub_blob(metadata: &[u8], value: &[u8], trie: &Trie) -> Result<BlobResult, Fault> {
    let names = parse_metadata(metadata)?;
    // Fast path: if none of the top-level target keys appear in metadata,
    // no object in `value` can match any target path. Still validate every
    // byte of `value` so corrupted input fails closed!
    let any_candidate = !trie.is_empty() && names.iter().any(|name| trie.children.contains_key(*name));
    if !any_candidate {
        validate_only(value, &names, 0)?;
        return Ok(BlobResult { metadata: metadata.to_vec(), value: value.to_vec(), changed: false });
    }
    let (node, changed) = parse_and_scrub(value, &names, Some(trie), 0)?;
    if !changed {
        return Ok(BlobResult { metadata: metadata.to_vec(), value: value.to_vec(), changed: false });
    }
    let mut keys = Vec::new();
    node.collect_keys(&mut keys);
    keys.sort_unstable();
    keys.dedup();
    let out_meta = encode_metadata(&keys);
    let mut out_val = Vec::with_capacity(value.len());
    encode_node(&node, &keys, &mut out_val);
    Ok(BlobResult { metadata: out_meta, value: out_val, changed: true })
}

fn validate_primitive(data: &[u8], pos: usize, end: usize, type_id: usize) -> Result<usize, Fault> {
    let body = pos + 1;
    let fixed = |size: usize, what: &str| {
        ensure(body.checked_add(size).is_some_and(|stop| stop <= end), || bad(format!("a {what} is truncated")))?;
        Ok((&data[body..body + size], body + size))
    };
    match type_id {
        0..=2 => Ok(body),
        3..=6 => Ok(fixed(1 << (type_id - 3), "primitive")?.1),
        7 | 11..=14 | 17..=19 => {
            let (raw, stop) = fixed(if matches!(type_id, 11 | 14) { 4 } else { 8 }, "primitive")?;
            if type_id == 17 {
                let micros = signed(raw) as i64;
                ensure((0..86_400_000_000).contains(&micros), || {
                    bad(format!("a time of {micros} microseconds is not a time of day"))
                })?;
            }
            Ok(stop)
        }
        8..=10 => {
            let (size, most) = [(4, 9), (8, 18), (16, 38)][type_id - 8];
            let (raw, stop) = fixed(size + 1, "decimal")?;
            ensure(raw[0] <= 38, || bad(format!("a decimal has scale {}", raw[0])))?;
            let unscaled = signed(&raw[1..]);
            let digits = unscaled.unsigned_abs().to_string().len();
            ensure(digits <= most, || bad(format!("a decimal{size} holds {digits} digits, beyond its {most}")))?;
            Ok(stop)
        }
        15 | 16 => {
            let size = read_uint(data, body, 4, end)?;
            let stop = body.checked_add(4).and_then(|p| p.checked_add(size));
            let Some(stop) = stop.filter(|&s| s <= end) else {
                return Err(bad("a binary or string is truncated"));
            };
            if type_id == 16 {
                check_utf8(&data[body + 4..stop])?;
            }
            Ok(stop)
        }
        20 => Ok(fixed(16, "uuid")?.1),
        _ => Err(bad(format!("unknown primitive type {type_id}"))),
    }
}

fn read_offsets(
    data: &[u8],
    at: usize,
    count: usize,
    width: usize,
    end: usize,
    what: &str,
) -> Result<(usize, Vec<usize>), Fault> {
    let base = at.saturating_add(span(count, width));
    ensure(base <= end, || bad(format!("an {what} header is truncated")))?;
    let offsets = (0..=count).map(|i| read_uint(data, at + i * width, width, end)).collect::<Result<Vec<_>, _>>()?;
    ensure(base.checked_add(offsets[count]).is_some_and(|stop| stop <= end), || {
        bad(format!("an {what} is truncated"))
    })?;
    Ok((base, offsets))
}

struct ObjectHeader<'a> {
    keys: Vec<&'a str>,
    base: usize,
    offsets: Vec<usize>,
    starts: Vec<usize>,
    stop: usize,
}

fn read_object_header<'a>(
    data: &'a [u8],
    pos: usize,
    end: usize,
    head: usize,
    names: &[&'a str],
    depth: usize,
) -> Result<ObjectHeader<'a>, Fault> {
    let (large, id_width, offset_width) = ((head >> 4) & 1 == 1, ((head >> 2) & 0x03) + 1, (head & 0x03) + 1);
    let count_width = if large { 4 } else { 1 };
    let count = read_uint(data, pos + 1, count_width, end)?;
    check_depth(count, depth)?;
    let ids_at = pos + 1 + count_width;
    let offsets_at = ids_at.saturating_add(count.saturating_mul(id_width));
    let (base, offsets) = read_offsets(data, offsets_at, count, offset_width, end, "object")?;
    let ids =
        (0..count).map(|i| read_uint(data, ids_at + i * id_width, id_width, end)).collect::<Result<Vec<_>, _>>()?;
    let stop = base + offsets[count];
    ensure(ids.iter().all(|&id| id < names.len()), || bad("an object field id is beyond the metadata"))?;
    let keys: Vec<&'a str> = ids.iter().map(|&id| names[id]).collect();
    let in_order = keys.windows(2).all(|pair| pair[0] < pair[1]);
    if !in_order {
        let mut seen = HashSet::with_capacity(keys.len());
        if let Some(repeated) = keys.iter().find(|key| !seen.insert(**key)) {
            let detail = vec![Part::Text("an object has two fields named ".into()), Part::Quoted((*repeated).into())];
            return Err(Fault::new("malformed_variant", detail));
        }
    }
    let mut starts = offsets[..count].to_vec();
    starts.sort_unstable();
    ensure(starts.windows(2).all(|pair| pair[0] < pair[1]), || bad("two object fields start at one offset"))?;
    ensure(count > 0 || offsets[0] == 0, || bad("an empty object's last offset is not 0"))?;
    ensure(starts.first().is_none_or(|&first| first == 0), || bad("no object field starts at offset 0"))?;
    Ok(ObjectHeader { keys, base, offsets, starts, stop })
}

fn validate_at(data: &[u8], pos: usize, end: usize, names: &[&str], depth: usize) -> Result<usize, Fault> {
    ensure(pos < end, || bad("truncated"))?;
    let head = usize::from(data[pos] >> 2);
    match data[pos] & 0x03 {
        1 => {
            let stop = pos + 1 + head;
            ensure(stop <= end, || bad("a short string is truncated"))?;
            check_utf8(&data[pos + 1..stop])?;
            Ok(stop)
        }
        0 => validate_primitive(data, pos, end, head),
        2 => {
            let hdr = read_object_header(data, pos, end, head, names, depth)?;
            let count = hdr.keys.len();
            for (index, &key) in hdr.keys.iter().enumerate() {
                let start = hdr.offsets[index];
                let field_res = || {
                    let value_end = validate_at(data, hdr.base + start, hdr.stop, names, depth + 1)?;
                    let next = hdr
                        .starts
                        .get(hdr.starts.partition_point(|&s| s <= start))
                        .copied()
                        .unwrap_or(hdr.offsets[count]);
                    ensure(value_end == hdr.base + next, || {
                        bad("an object field does not end where the next value begins")
                    })
                };
                field_res().map_err(|fault| fault.step(Step::Key(key.into())))?;
            }
            Ok(hdr.stop)
        }
        _ => {
            let (large, offset_width) = ((head >> 2) & 1 == 1, (head & 0x03) + 1);
            let count_width = if large { 4 } else { 1 };
            let count = read_uint(data, pos + 1, count_width, end)?;
            check_depth(count, depth)?;
            let (base, offsets) = read_offsets(data, pos + 1 + count_width, count, offset_width, end, "array")?;
            let first = if count > 0 {
                "the first array element does not start at offset 0"
            } else {
                "an empty array's last offset is not 0"
            };
            ensure(offsets[0] == 0, || bad(first))?;
            let stop = base + offsets[count];
            for index in 0..count {
                let item_res = || {
                    let value_end = validate_at(data, base + offsets[index], stop, names, depth + 1)?;
                    ensure(value_end == base + offsets[index + 1], || {
                        bad("an array element does not end at the next offset")
                    })
                };
                item_res().map_err(|fault| fault.step(Step::Index(index)))?;
            }
            Ok(stop)
        }
    }
}

fn parse_at<'a>(
    data: &'a [u8],
    pos: usize,
    end: usize,
    names: &[&'a str],
    trie: Option<&Trie>,
    depth: usize,
) -> Result<(Node<'a>, usize, bool), Fault> {
    ensure(pos < end, || bad("truncated"))?;
    let head = usize::from(data[pos] >> 2);
    match data[pos] & 0x03 {
        1 => {
            let stop = pos + 1 + head;
            ensure(stop <= end, || bad("a short string is truncated"))?;
            check_utf8(&data[pos + 1..stop])?;
            Ok((Node::Raw(&data[pos..stop]), stop, false))
        }
        0 => {
            let stop = validate_primitive(data, pos, end, head)?;
            Ok((Node::Raw(&data[pos..stop]), stop, false))
        }
        2 => {
            let hdr = read_object_header(data, pos, end, head, names, depth)?;
            let count = hdr.keys.len();
            let mut fields = Vec::with_capacity(count);
            let mut changed = false;
            for (index, &key) in hdr.keys.iter().enumerate() {
                let start = hdr.offsets[index];
                let next =
                    hdr.starts.get(hdr.starts.partition_point(|&s| s <= start)).copied().unwrap_or(hdr.offsets[count]);
                let sub = trie.and_then(|t| t.get(key));
                if sub.is_some_and(|s| s.remove) {
                    // Validate removed field's bytes before dropping so corrupted data fails closed.
                    let check = || {
                        let value_end = validate_at(data, hdr.base + start, hdr.stop, names, depth + 1)?;
                        ensure(value_end == hdr.base + next, || {
                            bad("an object field does not end where the next value begins")
                        })
                    };
                    check().map_err(|fault| fault.step(Step::Key(key.into())))?;
                    changed = true;
                } else {
                    let child_res = || -> Result<(Node<'a>, bool), Fault> {
                        let (child, value_end, child_changed) =
                            parse_at(data, hdr.base + start, hdr.stop, names, sub, depth + 1)?;
                        ensure(value_end == hdr.base + next, || {
                            bad("an object field does not end where the next value begins")
                        })?;
                        Ok((child, child_changed))
                    };
                    let (child, child_changed) = child_res().map_err(|fault| fault.step(Step::Key(key.into())))?;
                    changed |= child_changed;
                    fields.push((key, child));
                }
            }
            Ok((Node::Object(fields), hdr.stop, changed))
        }
        _ => {
            let (large, offset_width) = ((head >> 2) & 1 == 1, (head & 0x03) + 1);
            let count_width = if large { 4 } else { 1 };
            let count = read_uint(data, pos + 1, count_width, end)?;
            check_depth(count, depth)?;
            let (base, offsets) = read_offsets(data, pos + 1 + count_width, count, offset_width, end, "array")?;
            let first = if count > 0 {
                "the first array element does not start at offset 0"
            } else {
                "an empty array's last offset is not 0"
            };
            ensure(offsets[0] == 0, || bad(first))?;
            let stop = base + offsets[count];
            let mut items = Vec::with_capacity(count);
            for index in 0..count {
                // Path segments traverse object fields only, never arrays.
                let item_res = || -> Result<Node<'a>, Fault> {
                    let (child, value_end, _) = parse_at(data, base + offsets[index], stop, names, None, depth + 1)?;
                    ensure(value_end == base + offsets[index + 1], || {
                        bad("an array element does not end at the next offset")
                    })?;
                    Ok(child)
                };
                items.push(item_res().map_err(|fault| fault.step(Step::Index(index)))?);
            }
            Ok((Node::Array(items), stop, false))
        }
    }
}
