//! Shredded and unshredded Arrow VARIANT storage scrubbing.
//!
//! Validates every row against the same structural and binary rules as
//! `decode::storage` (failing closed on malformed metadata, value bytes,
//! leaves, or shredding layouts), removes targeted key paths from both
//! shredded fields and residual/fallback binary blobs, rebuilds canonical
//! `metadata` dictionaries for modified rows, remaps field IDs in all
//! surviving binary blobs of modified rows (including nested objects and
//! list elements), and zeros/clears scrubbed leaf values so no scrubbed
//! bytes remain in Arrow buffers.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BinaryViewBuilder, BooleanBuilder, FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder,
    PrimitiveBuilder, StringBuilder, StringViewBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, Float32Type,
    Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, Time64MicrosecondType, TimestampMicrosecondType,
    TimestampNanosecondType,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, LargeBinaryArray, LargeListArray, ListArray,
    StructArray,
};
use arrow_buffer::{i256, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields, TimeUnit};

use super::binary::{self, Node};
use super::{bad, ensure, shape, StorageResult, Trie};
use crate::consts::MAX_DEPTH;
use crate::decode::{Fault, Part, Step};

fn text(detail: &str) -> Part {
    Part::Text(detail.into())
}

fn with<T: Clone>(path: &[T], step: T) -> Vec<T> {
    [path, &[step]].concat()
}

fn refused(detail: Vec<Part>) -> Fault {
    Fault::new("invalid_shredding", detail)
}

fn plain(field: &Field) -> bool {
    !field.metadata().contains_key("ARROW:extension:name")
}

fn unique_names(fields: &Fields) -> Result<(), Fault> {
    let mut names: Vec<&str> = fields.iter().map(|field| field.name().as_str()).collect();
    names.sort_unstable();
    match names.windows(2).find(|pair| pair[0] == pair[1]) {
        Some(pair) => Err(refused(vec![text("a group has two columns named "), Part::Quoted(pair[0].into())])),
        None => Ok(()),
    }
}

/// Binary column in any of Arrow's three binary layouts (or string read as bytes).
enum Bin {
    Small(BinaryArray),
    Large(LargeBinaryArray),
    View(BinaryViewArray),
}

impl Bin {
    fn of(array: &ArrayRef, strings: bool) -> Option<Bin> {
        Some(match (array.data_type(), strings) {
            (DataType::Binary, false) => Bin::Small(array.as_binary::<i32>().clone()),
            (DataType::LargeBinary, false) => Bin::Large(array.as_binary::<i64>().clone()),
            (DataType::BinaryView, false) => Bin::View(array.as_binary_view().clone()),
            (DataType::Utf8, true) => Bin::Small(array.as_string::<i32>().clone().into()),
            (DataType::LargeUtf8, true) => Bin::Large(array.as_string::<i64>().clone().into()),
            (DataType::Utf8View, true) => Bin::View(array.as_string_view().clone().to_binary_view()),
            _ => return None,
        })
    }

    fn get(&self, i: usize) -> Option<&[u8]> {
        match self {
            Bin::Small(array) => array.is_valid(i).then(|| array.value(i)),
            Bin::Large(array) => array.is_valid(i).then(|| array.value(i)),
            Bin::View(array) => array.is_valid(i).then(|| array.value(i)),
        }
    }

    fn data_type(&self) -> DataType {
        match self {
            Bin::Small(_) => DataType::Binary,
            Bin::Large(_) => DataType::LargeBinary,
            Bin::View(_) => DataType::BinaryView,
        }
    }
}

fn binary_column(array: &ArrayRef, field: &Field, steps: Vec<usize>) -> Result<Bin, Fault> {
    let detail = || vec![Part::Text(format!("{} is ", field.name())), Part::Type(steps), text(", not binary")];
    plain(field).then(|| Bin::of(array, false)).flatten().ok_or_else(|| refused(detail()))
}

enum ListKind {
    Small(FieldRef, Vec<usize>),
    Large(FieldRef, Vec<usize>),
}

impl ListKind {
    fn offsets(&self) -> &[usize] {
        match self {
            ListKind::Small(_, o) | ListKind::Large(_, o) => o,
        }
    }
}

fn list_of(array: &ArrayRef) -> Option<(ListKind, &ArrayRef, &FieldRef)> {
    match array.data_type() {
        DataType::List(element) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets().iter().map(|&at| at as usize).collect();
            Some((ListKind::Small(element.clone(), offsets), list.values(), element))
        }
        DataType::LargeList(element) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets().iter().map(|&at| at as usize).collect();
            Some((ListKind::Large(element.clone(), offsets), list.values(), element))
        }
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum LeafKind {
    Bool,
    Int,
    Float32,
    Float64,
    Bytes,
    Text,
    Decimal(u8, u8),
    Date,
    Time,
    Timestamp,
    Uuid,
}

struct Leaf {
    kind: LeafKind,
    bytes: Option<Bin>,
}

impl Leaf {
    #[allow(clippy::too_many_arguments)]
    fn new(array: &ArrayRef, field: &Field, steps: Vec<usize>) -> Result<Leaf, Fault> {
        let refuse = |steps, how: &str| {
            refused(vec![text("typed_value of type "), steps, Part::Text(format!(" is not a {how}"))])
        };
        let kind = match (field.metadata().get("ARROW:extension:name").map(String::as_str), array.data_type()) {
            (Some("arrow.uuid"), DataType::FixedSizeBinary(16)) => LeafKind::Uuid,
            (None, DataType::Boolean) => LeafKind::Bool,
            (None, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64) => LeafKind::Int,
            (None, DataType::Float32) => LeafKind::Float32,
            (None, DataType::Float64) => LeafKind::Float64,
            (None, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) => LeafKind::Bytes,
            (
                None,
                &DataType::Decimal32(precision, scale)
                | &DataType::Decimal64(precision, scale)
                | &DataType::Decimal128(precision, scale)
                | &DataType::Decimal256(precision, scale),
            ) => {
                let variant = 0 <= scale && scale as u8 <= precision && precision <= 38;
                ensure(variant, || refuse(Part::RawType(steps.clone()), "Variant decimal"))?;
                LeafKind::Decimal(precision, scale as u8)
            }
            (None, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => LeafKind::Text,
            (None, DataType::Date32) => LeafKind::Date,
            (None, DataType::Time64(TimeUnit::Microsecond)) => LeafKind::Time,
            (None, DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)) => LeafKind::Timestamp,
            _ => return Err(refuse(Part::Type(steps), "shredded Variant type")),
        };
        Ok(Leaf { kind, bytes: Bin::of(array, kind == LeafKind::Text) })
    }

    fn validate(&self, array: &ArrayRef, i: usize) -> Result<(), Fault> {
        match self.kind {
            LeafKind::Text => {
                let raw = self.bytes.as_ref().and_then(|b| b.get(i)).unwrap_or_default();
                std::str::from_utf8(raw).map_err(|_| bad("a string is not UTF-8"))?;
            }
            LeafKind::Decimal(precision, scale) => {
                let unscaled = match array.data_type() {
                    DataType::Decimal32(..) => i256::from(array.as_primitive::<Decimal32Type>().value(i)),
                    DataType::Decimal64(..) => i256::from(array.as_primitive::<Decimal64Type>().value(i)),
                    DataType::Decimal128(..) => i256::from(array.as_primitive::<Decimal128Type>().value(i)),
                    _ => array.as_primitive::<Decimal256Type>().value(i),
                };
                let limit = 10i128.pow(precision.into());
                if unscaled.to_i128().filter(|u| -limit < *u && *u < limit).is_none() {
                    let digits = unscaled.to_string().trim_start_matches('-').len();
                    return Err(bad(format!(
                        "a DECIMAL({precision},{scale}) leaf holds {digits} digits, beyond its {precision}"
                    )));
                }
            }
            LeafKind::Time => {
                let micros = array.as_primitive::<Time64MicrosecondType>().value(i);
                ensure((0..86_400_000_000).contains(&micros), || {
                    bad(format!("a time of {micros} microseconds is not a time of day"))
                })?;
            }
            _ => {}
        }
        Ok(())
    }
}

enum Shape {
    Object { fields: Fields, children: Vec<(String, Group)>, declared: Vec<String> },
    Array { kind: ListKind, element: Box<Group> },
    Leaf(Leaf),
}

struct Group {
    id: usize,
    fields: Fields,
    raw_struct: ArrayRef,
    present: Option<ArrayRef>,
    value_col: Option<(ArrayRef, Bin, bool)>, // (orig_array, reader, nullable)
    typed_col: Option<(ArrayRef, Shape)>,
    depth: usize,
}

/// Per-group accumulated edits across a chunk.
#[derive(Default)]
struct GroupEdits {
    /// Original index -> Some(new_bytes) or None (clear to null).
    value_edits: HashMap<usize, Option<Vec<u8>>>,
    /// For Object groups: per child field index, the set of original indices removed.
    removed_fields: Vec<HashSet<usize>>,
}

/// Per-row working state collected during inspection of one row.
struct RowPlan<'a> {
    changed: bool,
    surviving_keys: Vec<&'a str>,
    /// `(group_id, idx, Some(node) | None)` for binary blobs to re-emit if the row changed.
    blob_nodes: Vec<(usize, usize, Option<Node<'a>>)>,
    /// `(group_id, field_idx, idx)` for shredded object fields removed in this row.
    removed_fields: Vec<(usize, usize, usize)>,
}

impl<'a> RowPlan<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new() -> Self {
        RowPlan { changed: false, surviving_keys: Vec::new(), blob_nodes: Vec::new(), removed_fields: Vec::new() }
    }
}

impl Group {
    #[allow(clippy::too_many_arguments)]
    fn new(
        group: &ArrayRef,
        field: &Field,
        steps: Vec<usize>,
        path: Vec<String>,
        depth: usize,
        top: bool,
        element: bool,
        next_id: &mut usize,
    ) -> Result<Group, Fault> {
        let fields = match group.data_type() {
            DataType::Struct(fields) if plain(field) => fields.clone(),
            _ => return Err(refused(vec![Part::Column(path), text(" is "), Part::Type(steps), text(", not a group")])),
        };
        unique_names(&fields)?;
        let allowed = |name: &&str| matches!(*name, "value" | "typed_value") || (top && *name == "metadata");
        if let Some(extra) = fields.iter().map(|f| f.name().as_str()).filter(|name| !allowed(name)).min() {
            return Err(refused(vec![text("a group has a column "), Part::Quoted(extra.into())]));
        }
        let columns = group.as_struct();
        ensure(element || fields.find("value").is_some(), || shape("a group has no value column"))?;
        let id = *next_id;
        *next_id += 1;
        let value_col = match fields.find("value") {
            Some((at, f)) => {
                let col = columns.column(at);
                let bin = binary_column(col, f, with(&steps, at))?;
                Some((col.clone(), bin, f.is_nullable()))
            }
            None => None,
        };
        let typed_col = match fields.find("typed_value") {
            Some((at, f)) => {
                let col = columns.column(at);
                let s = Shape::new(col, f, with(&steps, at), with(&path, "typed_value".into()), depth, next_id)?;
                Some((col.clone(), s))
            }
            None => None,
        };
        Ok(Group {
            id,
            fields,
            raw_struct: group.clone(),
            present: (!top).then(|| group.clone()),
            value_col,
            typed_col,
            depth,
        })
    }

    fn occupied(&self, i: usize) -> bool {
        self.present.as_ref().is_none_or(|p| p.is_valid(i))
            && (self.value_col.as_ref().is_some_and(|(_, b, _)| b.get(i).is_some())
                || self.typed_col.as_ref().is_some_and(|(a, _)| a.is_valid(i)))
    }

    fn init_edits(&self, edits: &mut Vec<GroupEdits>) {
        if edits.len() <= self.id {
            edits.resize_with(self.id + 1, GroupEdits::default);
        }
        if let Some((_, shape)) = &self.typed_col {
            match shape {
                Shape::Object { children, .. } => {
                    edits[self.id].removed_fields = vec![HashSet::new(); children.len()];
                    for (_, child) in children {
                        child.init_edits(edits);
                    }
                }
                Shape::Array { element, .. } => element.init_edits(edits),
                Shape::Leaf(_) => {}
            }
        }
    }

    fn value_nullable(&self) -> bool {
        self.value_col.as_ref().is_some_and(|(_, _, nullable)| *nullable)
    }

    fn value_nullable_by_id(&self, target_id: usize) -> Option<bool> {
        if self.id == target_id {
            return Some(self.value_nullable());
        }
        if let Some((_, shape)) = &self.typed_col {
            match shape {
                Shape::Object { children, .. } => {
                    for (_, child) in children {
                        if let Some(res) = child.value_nullable_by_id(target_id) {
                            return Some(res);
                        }
                    }
                }
                Shape::Array { element, .. } => return element.value_nullable_by_id(target_id),
                Shape::Leaf(_) => {}
            }
        }
        None
    }

    /// Validates a group at `i` without recording edits or surviving keys
    /// (used for removed fields so corrupt bytes still fail closed).
    fn validate_only(&self, i: usize, names: &[&str]) -> Result<(), Fault> {
        if self.present.as_ref().is_some_and(|p| p.is_null(i)) {
            return Ok(());
        }
        let raw = self.value_col.as_ref().and_then(|(_, b, _)| b.get(i));
        if let Some((typed_arr, how)) = &self.typed_col {
            if typed_arr.is_null(i) {
                if let Some(raw) = raw {
                    if matches!(how, Shape::Object { .. }) {
                        let (node, _) = binary::parse_and_scrub(raw, names, None, self.depth)?;
                        if matches!(node, Node::Object(_)) {
                            return Err(shape_obj_in_value());
                        }
                        return Ok(());
                    }
                    binary::validate_only(raw, names, self.depth)?;
                }
                return Ok(());
            }
            match how {
                Shape::Object { children, declared, .. } => {
                    if self.depth >= MAX_DEPTH {
                        let occupied_count = children.iter().filter(|(_, g)| g.occupied(i)).count();
                        binary::check_depth(occupied_count, self.depth)?;
                    }
                    for (name, child) in children {
                        child.validate_only(i, names).map_err(|f| f.step(Step::Key(name.clone())))?;
                    }
                    if let Some(raw) = raw {
                        let (node, _) = binary::parse_and_scrub(raw, names, None, self.depth)?;
                        let Node::Object(residual) = node else {
                            return Err(shape("a non-object value has shredded fields"));
                        };
                        check_residual_disjoint(&residual, declared)?;
                    }
                    return Ok(());
                }
                Shape::Array { kind, element } => {
                    ensure(raw.is_none(), || shape("an array has a value as well as typed_value"))?;
                    let offsets = kind.offsets();
                    let (start, stop) = (offsets[i], offsets[i + 1]);
                    binary::check_depth(stop.saturating_sub(start), self.depth)?;
                    for at in start..stop {
                        element.validate_only(at, names).map_err(|f| f.step(Step::Index(at - start)))?;
                    }
                    return Ok(());
                }
                Shape::Leaf(leaf) => {
                    ensure(raw.is_none(), || shape("a primitive has both value and typed_value"))?;
                    leaf.validate(typed_arr, i)?;
                    return Ok(());
                }
            }
        }
        if let Some(raw) = raw {
            binary::validate_only(raw, names, self.depth)?;
        }
        Ok(())
    }

    /// Inspects, validates, and plans scrubbing of this group at `i` under `trie`.
    fn inspect<'r>(
        &'r self,
        i: usize,
        names: &[&'r str],
        trie: Option<&Trie>,
        plan: &mut RowPlan<'r>,
    ) -> Result<(), Fault> {
        if self.present.as_ref().is_some_and(|p| p.is_null(i)) {
            return Ok(());
        }
        let raw = self.value_col.as_ref().and_then(|(_, b, _)| b.get(i));
        if let Some((typed_arr, how)) = &self.typed_col {
            if typed_arr.is_null(i) {
                if let Some(raw) = raw {
                    let (node, changed) = binary::parse_and_scrub(raw, names, trie, self.depth)?;
                    if matches!(how, Shape::Object { .. }) && matches!(node, Node::Object(_)) {
                        return Err(shape_obj_in_value());
                    }
                    plan.changed |= changed;
                    node.collect_keys(&mut plan.surviving_keys);
                    plan.blob_nodes.push((self.id, i, Some(node)));
                }
                return Ok(());
            }
            match how {
                Shape::Object { children, declared, .. } => {
                    if self.depth >= MAX_DEPTH {
                        let occupied_count = children.iter().filter(|(_, g)| g.occupied(i)).count();
                        binary::check_depth(occupied_count, self.depth)?;
                    }
                    for (field_idx, (name, child)) in children.iter().enumerate() {
                        if !child.occupied(i) {
                            continue;
                        }
                        let sub = trie.and_then(|t| t.get(name));
                        if sub.is_some_and(|s| s.remove) {
                            child.validate_only(i, names).map_err(|f| f.step(Step::Key(name.clone())))?;
                            plan.changed = true;
                            plan.removed_fields.push((self.id, field_idx, i));
                        } else {
                            plan.surviving_keys.push(name.as_str());
                            child.inspect(i, names, sub, plan).map_err(|f| f.step(Step::Key(name.clone())))?;
                        }
                    }
                    if let Some(raw) = raw {
                        // Validate declared-field disjointness BEFORE scrubbing so a malformed
                        // row with a declared field duplicated in residual always fails closed.
                        let (unscrubbed_check_needed, active_trie) = (true, trie.filter(|t| !t.is_empty()));
                        if unscrubbed_check_needed && active_trie.is_some() {
                            let (orig, _) = binary::parse_and_scrub(raw, names, None, self.depth)?;
                            let Node::Object(orig_fields) = orig else {
                                return Err(shape("a non-object value has shredded fields"));
                            };
                            check_residual_disjoint(&orig_fields, declared)?;
                        }
                        let (node, changed) = binary::parse_and_scrub(raw, names, active_trie, self.depth)?;
                        let Node::Object(residual) = &node else {
                            return Err(shape("a non-object value has shredded fields"));
                        };
                        if active_trie.is_none() {
                            check_residual_disjoint(residual, declared)?;
                        }
                        plan.changed |= changed;
                        if changed && residual.is_empty() {
                            // Partially shredded object with empty residual -> set value to NULL.
                            plan.blob_nodes.push((self.id, i, None));
                        } else {
                            node.collect_keys(&mut plan.surviving_keys);
                            plan.blob_nodes.push((self.id, i, Some(node)));
                        }
                    }
                    return Ok(());
                }
                Shape::Array { kind, element } => {
                    ensure(raw.is_none(), || shape("an array has a value as well as typed_value"))?;
                    let offsets = kind.offsets();
                    let (start, stop) = (offsets[i], offsets[i + 1]);
                    binary::check_depth(stop.saturating_sub(start), self.depth)?;
                    for at in start..stop {
                        // Path segments traverse object fields only, not array elements.
                        element.inspect(at, names, None, plan).map_err(|f| f.step(Step::Index(at - start)))?;
                    }
                    return Ok(());
                }
                Shape::Leaf(leaf) => {
                    ensure(raw.is_none(), || shape("a primitive has both value and typed_value"))?;
                    leaf.validate(typed_arr, i)?;
                    return Ok(());
                }
            }
        }
        // Unshredded / `variant` group (no typed_value).
        if let Some(raw) = raw {
            let (node, changed) = binary::parse_and_scrub(raw, names, trie, self.depth)?;
            plan.changed |= changed;
            node.collect_keys(&mut plan.surviving_keys);
            plan.blob_nodes.push((self.id, i, Some(node)));
        }
        Ok(())
    }

    fn has_edits(&self, edits: &[GroupEdits]) -> bool {
        let e = &edits[self.id];
        if !e.value_edits.is_empty() || e.removed_fields.iter().any(|s| !s.is_empty()) {
            return true;
        }
        if let Some((_, shape)) = &self.typed_col {
            match shape {
                Shape::Object { children, .. } => children.iter().any(|(_, c)| c.has_edits(edits)),
                Shape::Array { element, .. } => element.has_edits(edits),
                Shape::Leaf(_) => false,
            }
        } else {
            false
        }
    }

    /// Rebuilds the `value` and `typed_value` columns of this group over
    /// `keep` (original indices) with `clear` (forced-absent flags).
    fn rebuild_children(
        &self,
        keep: &[usize],
        clear: &[bool],
        identity: bool,
        edits: &[GroupEdits],
    ) -> (Option<ArrayRef>, Option<ArrayRef>) {
        let any_clear = clear.iter().any(|&c| c);
        let group_edits = &edits[self.id];

        let new_value = self.value_col.as_ref().map(|(orig_arr, bin, _)| {
            if identity && !any_clear && group_edits.value_edits.is_empty() {
                return orig_arr.clone();
            }
            rebuild_binary(bin, keep, clear, &group_edits.value_edits)
        });

        let new_typed = self.typed_col.as_ref().map(|(orig_arr, shape)| {
            if identity && !any_clear && !self.has_typed_edits(edits) {
                return orig_arr.clone();
            }
            match shape {
                Shape::Object { fields, children, .. } => {
                    let valid: Vec<bool> =
                        keep.iter().zip(clear).map(|(&orig, &c)| !c && orig_arr.is_valid(orig)).collect();
                    let nulls = null_buffer(valid.clone());
                    let mut child_arrays = Vec::with_capacity(children.len());
                    for (field_idx, (_, child)) in children.iter().enumerate() {
                        let removed = &group_edits.removed_fields[field_idx];
                        let child_clear: Vec<bool> = keep
                            .iter()
                            .enumerate()
                            .map(|(pos, &orig)| !valid[pos] || removed.contains(&orig))
                            .collect();
                        child_arrays.push(child.rebuild_group(keep, &child_clear, identity, edits));
                    }
                    Arc::new(StructArray::new(fields.clone(), child_arrays, nulls)) as ArrayRef
                }
                Shape::Array { kind, element } => {
                    let orig_offsets = kind.offsets();
                    let mut valid = Vec::with_capacity(keep.len());
                    let mut new_offsets = Vec::with_capacity(keep.len() + 1);
                    let mut child_keep = Vec::new();
                    let mut child_clear = Vec::new();
                    new_offsets.push(0usize);
                    for (&orig, &c) in keep.iter().zip(clear) {
                        if c || orig_arr.is_null(orig) {
                            valid.push(false);
                            new_offsets.push(child_keep.len());
                        } else {
                            valid.push(true);
                            for el in orig_offsets[orig]..orig_offsets[orig + 1] {
                                child_keep.push(el);
                                child_clear.push(false);
                            }
                            new_offsets.push(child_keep.len());
                        }
                    }
                    let child_identity = child_keep.len() == element.raw_struct.len()
                        && child_keep.iter().enumerate().all(|(i, &k)| i == k);
                    let rebuilt_elements = element.rebuild_group(&child_keep, &child_clear, child_identity, edits);
                    let nulls = null_buffer(valid);
                    match kind {
                        ListKind::Small(elem_field, _) => {
                            let offsets: Vec<i32> = new_offsets
                                .into_iter()
                                .map(|o| i32::try_from(o).expect("list offset fits i32"))
                                .collect();
                            Arc::new(ListArray::new(
                                elem_field.clone(),
                                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                                rebuilt_elements,
                                nulls,
                            )) as ArrayRef
                        }
                        ListKind::Large(elem_field, _) => {
                            let offsets: Vec<i64> = new_offsets.into_iter().map(|o| o as i64).collect();
                            Arc::new(LargeListArray::new(
                                elem_field.clone(),
                                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                                rebuilt_elements,
                                nulls,
                            )) as ArrayRef
                        }
                    }
                }
                Shape::Leaf(leaf) => rebuild_leaf(orig_arr, leaf, keep, clear),
            }
        });

        (new_value, new_typed)
    }

    fn has_typed_edits(&self, edits: &[GroupEdits]) -> bool {
        let e = &edits[self.id];
        if e.removed_fields.iter().any(|s| !s.is_empty()) {
            return true;
        }
        if let Some((_, shape)) = &self.typed_col {
            match shape {
                Shape::Object { children, .. } => children.iter().any(|(_, c)| c.has_edits(edits)),
                Shape::Array { element, .. } => element.has_edits(edits),
                Shape::Leaf(_) => false,
            }
        } else {
            false
        }
    }

    /// Rebuilds a non-root field or element `StructArray`.
    fn rebuild_group(&self, keep: &[usize], clear: &[bool], identity: bool, edits: &[GroupEdits]) -> ArrayRef {
        let any_clear = clear.iter().any(|&c| c);
        if identity && !any_clear && !self.has_edits(edits) {
            return self.raw_struct.clone();
        }
        let (new_val, new_typed) = self.rebuild_children(keep, clear, identity, edits);
        let mut columns = Vec::with_capacity(self.fields.len());
        for f in self.fields.iter() {
            match f.name().as_str() {
                "value" => columns.push(new_val.clone().expect("value column exists")),
                "typed_value" => columns.push(new_typed.clone().expect("typed_value column exists")),
                other => unreachable!("unexpected group column {other}"),
            }
        }
        // Preserve non-nullability of field/element group structs; if the original group
        // itself had nulls (e.g. optional DuckDB field group), keep non-cleared nulls.
        let nulls = if self.raw_struct.null_count() == 0 {
            None
        } else {
            let valid: Vec<bool> =
                keep.iter().zip(clear).map(|(&orig, &c)| c || self.raw_struct.is_valid(orig)).collect();
            null_buffer(valid)
        };
        Arc::new(StructArray::new(self.fields.clone(), columns, nulls))
    }
}

impl Shape {
    #[allow(clippy::too_many_arguments)]
    fn new(
        array: &ArrayRef,
        field: &Field,
        steps: Vec<usize>,
        path: Vec<String>,
        depth: usize,
        next_id: &mut usize,
    ) -> Result<Shape, Fault> {
        let shredded = plain(field).then(|| array.data_type());
        let container = matches!(shredded, Some(DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_)));
        let detail = || format!("the storage shreds values nested more than {MAX_DEPTH} levels deep");
        ensure(!container || depth <= MAX_DEPTH, || Fault::new("nesting_too_deep", vec![Part::Text(detail())]))?;
        Ok(match (shredded, list_of(array).filter(|_| container)) {
            (Some(DataType::Struct(fields)), _) => {
                unique_names(fields)?;
                let mut children = Vec::with_capacity(fields.len());
                for (at, (f, col)) in fields.iter().zip(array.as_struct().columns()).enumerate() {
                    let (steps, path) = (with(&steps, at), with(&path, f.name().clone()));
                    let child = Group::new(col, f, steps, path, depth + 1, false, false, next_id)?;
                    children.push((f.name().clone(), child));
                }
                let mut declared: Vec<String> = children.iter().map(|(n, _)| n.clone()).collect();
                declared.sort_unstable();
                Shape::Object { fields: fields.clone(), children, declared }
            }
            (_, Some((kind, values, element))) => {
                let path = [path, vec!["list".into(), "element".into()]].concat();
                let elem_group = Group::new(values, element, with(&steps, 0), path, depth + 1, false, true, next_id)?;
                Shape::Array { kind, element: Box::new(elem_group) }
            }
            _ => Shape::Leaf(Leaf::new(array, field, steps)?),
        })
    }
}

fn shape_obj_in_value() -> Fault {
    shape("an object is in value while typed_value is null")
}

fn check_residual_disjoint(residual: &[(&str, Node<'_>)], declared: &[String]) -> Result<(), Fault> {
    let mut keys: Vec<&str> = residual.iter().map(|(k, _)| *k).collect();
    keys.sort_unstable();
    if let Some(&key) = keys.iter().find(|k| declared.binary_search_by(|d| d.as_str().cmp(k)).is_ok()) {
        return Err(refused(vec![text("shredded field "), Part::Quoted(key.into()), text(" is in value too")]));
    }
    Ok(())
}

fn null_buffer(valid: Vec<bool>) -> Option<NullBuffer> {
    let nb = NullBuffer::from(valid);
    (nb.null_count() > 0).then_some(nb)
}

fn rebuild_binary(bin: &Bin, keep: &[usize], clear: &[bool], edits: &HashMap<usize, Option<Vec<u8>>>) -> ArrayRef {
    match bin.data_type() {
        DataType::Binary => {
            let mut builder = BinaryBuilder::with_capacity(keep.len(), 0);
            for (&orig, &c) in keep.iter().zip(clear) {
                if c {
                    builder.append_null();
                } else if let Some(edit) = edits.get(&orig) {
                    match edit {
                        Some(bytes) => builder.append_value(bytes),
                        None => builder.append_null(),
                    }
                } else {
                    match bin.get(orig) {
                        Some(bytes) => builder.append_value(bytes),
                        None => builder.append_null(),
                    }
                }
            }
            Arc::new(builder.finish())
        }
        DataType::LargeBinary => {
            let mut builder = LargeBinaryBuilder::with_capacity(keep.len(), 0);
            for (&orig, &c) in keep.iter().zip(clear) {
                if c {
                    builder.append_null();
                } else if let Some(edit) = edits.get(&orig) {
                    match edit {
                        Some(bytes) => builder.append_value(bytes),
                        None => builder.append_null(),
                    }
                } else {
                    match bin.get(orig) {
                        Some(bytes) => builder.append_value(bytes),
                        None => builder.append_null(),
                    }
                }
            }
            Arc::new(builder.finish())
        }
        DataType::BinaryView => {
            let mut builder = BinaryViewBuilder::with_capacity(keep.len());
            for (&orig, &c) in keep.iter().zip(clear) {
                if c {
                    builder.append_null();
                } else if let Some(edit) = edits.get(&orig) {
                    match edit {
                        Some(bytes) => builder.append_value(bytes),
                        None => builder.append_null(),
                    }
                } else {
                    match bin.get(orig) {
                        Some(bytes) => builder.append_value(bytes),
                        None => builder.append_null(),
                    }
                }
            }
            Arc::new(builder.finish())
        }
        other => unreachable!("non-binary type {other}"),
    }
}

fn rebuild_primitive<T: ArrowPrimitiveType>(array: &ArrayRef, keep: &[usize], clear: &[bool]) -> ArrayRef {
    let prim = array.as_primitive::<T>();
    let mut builder = PrimitiveBuilder::<T>::with_capacity(keep.len()).with_data_type(array.data_type().clone());
    for (&orig, &c) in keep.iter().zip(clear) {
        if c || prim.is_null(orig) {
            builder.append_null();
        } else {
            builder.append_value(prim.value(orig));
        }
    }
    Arc::new(builder.finish())
}

fn rebuild_leaf(array: &ArrayRef, leaf: &Leaf, keep: &[usize], clear: &[bool]) -> ArrayRef {
    match array.data_type() {
        DataType::Boolean => {
            let arr = array.as_boolean();
            let mut builder = BooleanBuilder::with_capacity(keep.len());
            for (&orig, &c) in keep.iter().zip(clear) {
                if c || arr.is_null(orig) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(orig));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Int8 => rebuild_primitive::<Int8Type>(array, keep, clear),
        DataType::Int16 => rebuild_primitive::<Int16Type>(array, keep, clear),
        DataType::Int32 => rebuild_primitive::<Int32Type>(array, keep, clear),
        DataType::Int64 => rebuild_primitive::<Int64Type>(array, keep, clear),
        DataType::Float32 => rebuild_primitive::<Float32Type>(array, keep, clear),
        DataType::Float64 => rebuild_primitive::<Float64Type>(array, keep, clear),
        DataType::Date32 => rebuild_primitive::<Date32Type>(array, keep, clear),
        DataType::Time64(TimeUnit::Microsecond) => rebuild_primitive::<Time64MicrosecondType>(array, keep, clear),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            rebuild_primitive::<TimestampMicrosecondType>(array, keep, clear)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            rebuild_primitive::<TimestampNanosecondType>(array, keep, clear)
        }
        DataType::Decimal32(..) => rebuild_primitive::<Decimal32Type>(array, keep, clear),
        DataType::Decimal64(..) => rebuild_primitive::<Decimal64Type>(array, keep, clear),
        DataType::Decimal128(..) => rebuild_primitive::<Decimal128Type>(array, keep, clear),
        DataType::Decimal256(..) => rebuild_primitive::<Decimal256Type>(array, keep, clear),
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            let mut builder = StringBuilder::with_capacity(keep.len(), 0);
            for (&orig, &c) in keep.iter().zip(clear) {
                if c || arr.is_null(orig) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(orig));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            let mut builder = LargeStringBuilder::with_capacity(keep.len(), 0);
            for (&orig, &c) in keep.iter().zip(clear) {
                if c || arr.is_null(orig) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(orig));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            let mut builder = StringViewBuilder::with_capacity(keep.len());
            for (&orig, &c) in keep.iter().zip(clear) {
                if c || arr.is_null(orig) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(orig));
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let bin = leaf.bytes.as_ref().expect("binary leaf reader");
            rebuild_binary(bin, keep, clear, &HashMap::new())
        }
        DataType::FixedSizeBinary(16) => {
            let arr = array.as_fixed_size_binary();
            let mut builder = FixedSizeBinaryBuilder::with_capacity(keep.len(), 16);
            for (&orig, &c) in keep.iter().zip(clear) {
                if c || arr.is_null(orig) {
                    builder.append_null();
                } else {
                    builder.append_value(arr.value(orig)).expect("16-byte uuid");
                }
            }
            Arc::new(builder.finish())
        }
        other => unreachable!("unsupported leaf type {other}"),
    }
}

struct Storage {
    rows: ArrayRef,
    fields: Fields,
    metadata: Bin,
    root: Group,
    group_count: usize,
}

impl Storage {
    #[allow(clippy::too_many_arguments)]
    fn new(chunk: &ArrayRef, field: &Field) -> Result<Storage, Fault> {
        let missing_meta = || shape("VARIANT storage is a struct with a metadata column");
        let fields = match chunk.data_type() {
            DataType::Struct(fields) if plain(field) => fields.clone(),
            _ => return Err(missing_meta()),
        };
        unique_names(&fields)?;
        let (at, meta_field) = fields.find("metadata").ok_or_else(missing_meta)?;
        let metadata = binary_column(chunk.as_struct().column(at), meta_field, vec![at])?;
        let mut next_id = 0;
        let root = Group::new(chunk, field, Vec::new(), Vec::new(), 0, true, false, &mut next_id)?;
        Ok(Storage { rows: chunk.clone(), fields, metadata, root, group_count: next_id })
    }

    fn scrub(
        &self,
        trie: &Trie,
        nullable: bool,
        row_offset: usize,
    ) -> Result<(ArrayRef, BooleanArray, usize), (Option<usize>, Fault)> {
        let n = self.rows.len();
        let mut changed_flags = vec![false; n];
        let mut changed_rows = 0usize;
        let mut meta_edits: HashMap<usize, Option<Vec<u8>>> = HashMap::new();
        let mut group_edits: Vec<GroupEdits> = Vec::with_capacity(self.group_count);
        self.root.init_edits(&mut group_edits);

        let active_trie = (!trie.is_empty()).then_some(trie);

        for (i, changed_flag) in changed_flags.iter_mut().enumerate() {
            if self.rows.is_null(i) {
                if !nullable {
                    let fault = Fault {
                        reason: "sql_null_in_not_null",
                        detail: vec![Part::Text("SQL NULL into a NOT NULL column".into())],
                        trail: None,
                    };
                    return Err((Some(row_offset + i), fault));
                }
                continue;
            }
            let raw_meta =
                self.metadata.get(i).ok_or_else(|| (Some(row_offset + i), shape("a present row has no metadata")))?;
            let names = binary::parse_metadata(raw_meta).map_err(|f| (Some(row_offset + i), f))?;

            let mut plan = RowPlan::new();
            self.root.inspect(i, &names, active_trie, &mut plan).map_err(|f| (Some(row_offset + i), f))?;

            if !plan.changed {
                continue;
            }
            *changed_flag = true;
            changed_rows += 1;

            plan.surviving_keys.sort_unstable();
            plan.surviving_keys.dedup();
            let new_meta = binary::encode_metadata(&plan.surviving_keys);
            meta_edits.insert(i, Some(new_meta));

            for (gid, idx, opt_node) in plan.blob_nodes {
                match opt_node {
                    Some(node) => {
                        let mut out_val = Vec::new();
                        binary::encode_node(&node, &plan.surviving_keys, &mut out_val);
                        group_edits[gid].value_edits.insert(idx, Some(out_val));
                    }
                    None => {
                        if self.root.value_nullable_by_id(gid).unwrap_or(true) {
                            group_edits[gid].value_edits.insert(idx, None);
                        } else {
                            // Defensive: if an external struct marked `value` non-nullable beside
                            // `typed_value`, write an empty object rather than violate nullability.
                            group_edits[gid].value_edits.insert(idx, Some(vec![0x02, 0x00, 0x00]));
                        }
                    }
                }
            }
            for (gid, field_idx, idx) in plan.removed_fields {
                group_edits[gid].removed_fields[field_idx].insert(idx);
            }
        }

        let mask = BooleanArray::from(changed_flags);
        if changed_rows == 0 {
            return Ok((self.rows.clone(), mask, 0));
        }

        let keep: Vec<usize> = (0..n).collect();
        let clear = vec![false; n];
        let new_meta = rebuild_binary(&self.metadata, &keep, &clear, &meta_edits);
        let (new_val, new_typed) = self.root.rebuild_children(&keep, &clear, true, &group_edits);

        let mut columns = Vec::with_capacity(self.fields.len());
        for f in self.fields.iter() {
            let col = match f.name().as_str() {
                "metadata" => new_meta.clone(),
                "value" => new_val
                    .clone()
                    .ok_or_else(|| (None, Fault { trail: None, ..shape("a group has no value column") }))?,
                "typed_value" => new_typed
                    .clone()
                    .ok_or_else(|| (None, Fault { trail: None, ..shape("a group has no typed_value column") }))?,
                other => {
                    return Err((
                        None,
                        Fault {
                            trail: None,
                            ..refused(vec![text("a group has a column "), Part::Quoted(other.into())])
                        },
                    ));
                }
            };
            columns.push(col);
        }
        let nulls = self.rows.nulls().cloned();
        let rebuilt: ArrayRef = Arc::new(StructArray::new(self.fields.clone(), columns, nulls));
        Ok((rebuilt, mask, changed_rows))
    }
}

/// Scrubs targeted key paths from one or more Arrow VARIANT storage chunks.
pub fn scrub_storage(
    chunks: &[(ArrayRef, FieldRef)],
    trie: &Trie,
    nullable: bool,
) -> Result<StorageResult, (Option<usize>, Fault)> {
    let mut out_chunks = Vec::with_capacity(chunks.len());
    let mut out_masks = Vec::with_capacity(chunks.len());
    let mut total_changed = 0usize;
    let mut row_offset = 0usize;

    for (chunk, field) in chunks {
        let storage = Storage::new(chunk, field).map_err(|f| (None, Fault { trail: None, ..f }))?;
        let (rebuilt, mask, changed) = storage.scrub(trie, nullable, row_offset)?;
        out_chunks.push(rebuilt);
        out_masks.push(mask);
        total_changed += changed;
        row_offset += chunk.len();
    }

    Ok(StorageResult { chunks: out_chunks, changed_masks: out_masks, changed_rows: total_changed })
}
