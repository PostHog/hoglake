//! Native key-path scrubbing for VARIANT binary blobs and shredded Arrow storage.
//!
//! Removes named object key paths (top-level or nested) from both shredded
//! typed fields and residual/unshredded VARIANT binary blobs, failing closed
//! on any malformed metadata, value bytes, or storage layout.
//!
//! Path segments traverse object fields only: arrays and scalar values are
//! left untouched if a path segment tries to descend into them.

pub mod binary;
pub mod storage;

use std::collections::BTreeMap;

use arrow_array::{ArrayRef, BooleanArray};
use arrow_schema::FieldRef;

use crate::decode::{Fault, Part};

/// A prefix tree of object key paths to remove.
///
/// If `remove` is `true`, the key at this node is deleted outright (subsuming
/// any deeper paths under it). Otherwise `children` holds nested paths to
/// remove inside an object value at this key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Trie {
    pub remove: bool,
    pub children: BTreeMap<String, Trie>,
}

impl Trie {
    /// Builds a trie from a list of key paths. Each path must be non-empty.
    pub fn from_paths<S: AsRef<str>>(paths: &[Vec<S>]) -> Result<Self, String> {
        let mut root = Trie::default();
        for path in paths {
            if path.is_empty() {
                return Err("scrub path must not be empty".into());
            }
            let mut node = &mut root;
            let mut subsumed = false;
            for seg in path {
                if node.remove {
                    subsumed = true;
                    break;
                }
                node = node.children.entry(seg.as_ref().to_owned()).or_default();
            }
            if !subsumed {
                node.remove = true;
                node.children.clear();
            }
        }
        Ok(root)
    }

    pub fn is_empty(&self) -> bool {
        !self.remove && self.children.is_empty()
    }

    pub fn get(&self, key: &str) -> Option<&Trie> {
        self.children.get(key)
    }
}

/// Result of scrubbing one VARIANT `(metadata, value)` binary pair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobResult {
    pub metadata: Vec<u8>,
    pub value: Vec<u8>,
    pub changed: bool,
}

/// Result of scrubbing one or more Arrow VARIANT storage chunks.
#[derive(Debug)]
pub struct StorageResult {
    pub chunks: Vec<ArrayRef>,
    pub changed_masks: Vec<BooleanArray>,
    pub changed_rows: usize,
}

/// Scrubs targeted key paths from a single VARIANT `(metadata, value)` binary pair.
pub fn scrub_blob(metadata: &[u8], value: &[u8], trie: &Trie) -> Result<BlobResult, Fault> {
    binary::scrub_blob(metadata, value, trie)
}

/// Scrubs targeted key paths from a batch of optional VARIANT `(metadata, value)` pairs.
///
/// `(None, None)` represents SQL NULL and is preserved as `None`.
/// A row where only one of `metadata` or `value` is `None` fails closed.
pub fn scrub_blobs(
    metadata: &[Option<&[u8]>],
    value: &[Option<&[u8]>],
    trie: &Trie,
) -> Result<Vec<Option<BlobResult>>, (usize, Fault)> {
    if metadata.len() != value.len() {
        return Err((0, shape("metadata and value must have the same length")));
    }
    let mut out = Vec::with_capacity(metadata.len());
    for (row, (meta, val)) in metadata.iter().zip(value.iter()).enumerate() {
        match (meta, val) {
            (None, None) => out.push(None),
            (None, Some(_)) => return Err((row, shape("a present row has no metadata"))),
            (Some(_), None) => return Err((row, shape("a present row has no value"))),
            (Some(m), Some(v)) => {
                let res = binary::scrub_blob(m, v, trie).map_err(|fault| (row, fault))?;
                out.push(Some(res));
            }
        }
    }
    Ok(out)
}

/// Scrubs targeted key paths from VARIANT Arrow storage chunks (shredded or unshredded).
pub fn scrub_storage(
    chunks: &[(ArrayRef, FieldRef)],
    trie: &Trie,
    nullable: bool,
) -> Result<StorageResult, (Option<usize>, Fault)> {
    storage::scrub_storage(chunks, trie, nullable)
}

pub(crate) fn ensure(ok: bool, fault: impl FnOnce() -> Fault) -> Result<(), Fault> {
    ok.then_some(()).ok_or_else(fault)
}

pub(crate) fn bad(detail: impl Into<String>) -> Fault {
    Fault::new("malformed_variant", vec![Part::Text(detail.into())])
}

pub(crate) fn shape(detail: impl Into<String>) -> Fault {
    Fault::new("invalid_shredding", vec![Part::Text(detail.into())])
}
