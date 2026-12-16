//! Native VARIANT key-path scrub tests: binary blobs, shredded storage,
//! canonical output verification, metadata hygiene, and fail-closed checks.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryArray, Int64Array, ListArray, StructArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, FieldRef, Fields};
use parquet_variant::Variant;
use pyhoglake_variant_codec::consts::EMPTY_METADATA;
use pyhoglake_variant_codec::decode::{self, unshredded, Options};
use pyhoglake_variant_codec::encode::{self, Plan};
use pyhoglake_variant_codec::scrub::{self, scrub_blob, scrub_blobs, scrub_storage, Trie};

mod oracle;

fn trie(paths: &[&[&str]]) -> Trie {
    let owned: Vec<Vec<String>> = paths.iter().map(|p| p.iter().map(|s| (*s).to_owned()).collect()).collect();
    Trie::from_paths(&owned).expect("valid paths")
}

fn encode_one_unshredded(json: &str) -> (Vec<u8>, Vec<u8>) {
    let input: ArrayRef = Arc::new(BinaryArray::from(vec![Some(json.as_bytes())]));
    let plan = Plan::default();
    let opts = encode::Options {
        nullable: true,
        stop_at_invalid: true,
        chunk_rows: 1024,
        chunk_bytes: 1 << 20,
        max_int_digits: 4300,
        trailing_comma_message: false,
        escape_needs_tail: false,
    };
    let encoded = encode::encode_json(&[input], &plan, &opts).unwrap();
    assert!(encoded.invalid.is_empty());
    let chunk = &encoded.chunks[0];
    let meta = chunk.column(0).as_binary::<i32>().value(0).to_vec();
    let val = chunk.column(1).as_binary::<i32>().value(0).to_vec();
    (meta, val)
}

fn encode_storage(rows: &[Option<&str>], plan: &Plan) -> (ArrayRef, FieldRef) {
    let input: ArrayRef = Arc::new(BinaryArray::from(rows.iter().map(|r| r.map(|s| s.as_bytes())).collect::<Vec<_>>()));
    let opts = encode::Options {
        nullable: true,
        stop_at_invalid: true,
        chunk_rows: 1024,
        chunk_bytes: 1 << 20,
        max_int_digits: 4300,
        trailing_comma_message: false,
        escape_needs_tail: false,
    };
    let encoded = encode::encode_json(&[input], plan, &opts).unwrap();
    assert!(encoded.invalid.is_empty());
    let chunk: ArrayRef = Arc::new(encoded.chunks.into_iter().next().unwrap());
    let field: FieldRef = Arc::new(Field::new("", DataType::Struct(plan.fields.clone()), true));
    (chunk, field)
}

fn canonical_decode(metadata: &[u8], value: &[u8]) -> String {
    let opts = Options { strict: true, canonical: true, nullable: true, tagged: true, signaling_nan: false };
    let decoded = unshredded(metadata, value, &opts).expect("scrubbed blob must pass canonical decode");
    let theirs = Variant::try_new(metadata, value).expect("parquet-variant must decode scrubbed blob");
    assert!(oracle::same_value(&decoded, &theirs), "independent parquet-variant decoder disagreed");
    decode::tagged(Some(&decoded))
}

fn canonical_decode_storage(chunk: &ArrayRef, field: &FieldRef) -> Vec<String> {
    assert!(decode::structure_fault(chunk).is_none(), "scrubbed storage has structure fault");
    let opts = Options { strict: true, canonical: true, nullable: true, tagged: true, signaling_nan: false };
    let out = decode::decode(&[(chunk.clone(), field.clone())], &opts);
    assert_eq!(out.fault, None, "scrubbed storage failed canonical decode");
    out.rows
}

#[test]
fn trie_rejects_empty_path_and_subsumes_nested() {
    assert!(Trie::from_paths::<&str>(&[vec![]]).is_err());
    let t = trie(&[&["a", "b"], &["a"]]);
    assert!(t.get("a").unwrap().remove);
    assert!(t.get("a").unwrap().children.is_empty());

    let t2 = trie(&[&["a"], &["a", "b"]]);
    assert!(t2.get("a").unwrap().remove);
    assert!(t2.get("a").unwrap().children.is_empty());
}

#[test]
fn scrub_blob_top_level_nested_and_special_keys() {
    let (meta, val) = encode_one_unshredded(
        r#"{"email":"a@example.com","keep":1,"nested":{"secret":"x","ok":true,"deep":{"drop":2,"stay":3}},"a.b":"literal_dot","a":{"b":"nested_b","c":"nested_c"},"":"empty_key","café":{"日本語":"drop_u","ok":"yes"}}"#,
    );
    let t =
        trie(&[&["email"], &["nested", "secret"], &["nested", "deep", "drop"], &["a.b"], &[""], &["café", "日本語"]]);
    let res = scrub_blob(&meta, &val, &t).unwrap();
    assert!(res.changed);
    // Removed key names do not leak in rebuilt metadata.
    assert!(!res.metadata.windows(5).any(|w| w == b"email"));
    assert!(!res.metadata.windows(6).any(|w| w == b"secret"));
    assert!(!res.metadata.windows(4).any(|w| w == b"drop"));
    assert!(!res.metadata.windows(3).any(|w| w == b"a.b"));

    let (want_meta, want_val) = encode_one_unshredded(
        r#"{"keep":1,"nested":{"ok":true,"deep":{"stay":3}},"a":{"b":"nested_b","c":"nested_c"},"café":{"ok":"yes"}}"#,
    );
    assert_eq!(canonical_decode(&res.metadata, &res.value), canonical_decode(&want_meta, &want_val));
    assert_eq!((res.metadata, res.value), (want_meta, want_val));
}

#[test]
fn scrub_blob_shared_key_stays_in_metadata_when_used_elsewhere() {
    let (meta, val) = encode_one_unshredded(r#"{"secret":1,"other":{"secret":2}}"#);
    let res = scrub_blob(&meta, &val, &trie(&[&["secret"]])).unwrap();
    assert!(res.changed);
    let (want_meta, want_val) = encode_one_unshredded(r#"{"other":{"secret":2}}"#);
    assert_eq!(canonical_decode(&res.metadata, &res.value), canonical_decode(&want_meta, &want_val));
    assert_eq!((res.metadata, res.value), (want_meta, want_val));
}

#[test]
fn scrub_blob_removing_all_keys_leaves_empty_object_and_empty_metadata() {
    let (meta, val) = encode_one_unshredded(r#"{"a":1,"b":{"c":2}}"#);
    let res = scrub_blob(&meta, &val, &trie(&[&["a"], &["b"]])).unwrap();
    assert!(res.changed);
    assert_eq!(res.metadata, EMPTY_METADATA);
    assert_eq!(res.value, vec![0x02, 0x00, 0x00]);
    assert_eq!(canonical_decode(&res.metadata, &res.value), r#"["dict",[]]"#);

    // Removing nested key leaves empty nested object `{}` (parent key is kept).
    let res2 = scrub_blob(&meta, &val, &trie(&[&["b", "c"]])).unwrap();
    assert!(res2.changed);
    let (want_m, want_v) = encode_one_unshredded(r#"{"a":1,"b":{}}"#);
    assert_eq!(canonical_decode(&res2.metadata, &res2.value), canonical_decode(&want_m, &want_v));
}

#[test]
fn scrub_blob_noop_fast_path_and_non_object_semantics() {
    // Missing key -> unchanged.
    let (meta, val) = encode_one_unshredded(r#"{"keep":1,"nested":{"ok":2}}"#);
    let res = scrub_blob(&meta, &val, &trie(&[&["missing"], &["nested", "nope"]])).unwrap();
    assert!(!res.changed);
    assert_eq!(res.metadata, meta);
    assert_eq!(res.value, val);

    // Non-object root values -> unchanged.
    for json in ["null", "42", "\"text\"", "[1,{\"a\":2}]", "true"] {
        let (m, v) = encode_one_unshredded(json);
        let r = scrub_blob(&m, &v, &trie(&[&["a"]])).unwrap();
        assert!(!r.changed);
        assert_eq!((r.metadata, r.value), (m, v));
    }

    // Non-object intermediate values (scalar, null, array) -> unchanged; arrays are not traversed.
    let (m2, v2) = encode_one_unshredded(r#"{"a":42,"b":null,"c":[{"secret":1}],"d":"{\"secret\":1}"}"#);
    let r2 = scrub_blob(&m2, &v2, &trie(&[&["a", "x"], &["b", "x"], &["c", "secret"], &["d", "secret"]])).unwrap();
    assert!(!r2.changed);
    assert_eq!((r2.metadata, r2.value), (m2, v2));
}

#[test]
fn scrub_blob_preserves_non_json_primitives_and_handles_large_objects() {
    // Construct an object with float32 (-0.0 / NaN), timestamp_ns, uuid, binary, and a key to drop.
    // Metadata: ["b", "drop", "f", "t", "u"] -> ids 0..=4.
    let meta = b"\x11\x05\x00\x01\x05\x06\x07\x08bdropftu";
    let v_bin = b"\x3c\x02\x00\x00\x00\xde\xad";
    let v_drop = b"\x0c\x01";
    let v_f32 = [0x38, 0x00, 0x00, 0x00, 0x80]; // -0.0f32
    let mut v_ts_ns = vec![0x48];
    v_ts_ns.extend_from_slice(&1_700_000_000_123_456_789i64.to_le_bytes());
    let mut v_uuid = vec![0x50];
    v_uuid.extend_from_slice(&[0xab; 16]);
    let parts: [&[u8]; 5] = [v_bin, v_drop, &v_f32, &v_ts_ns, &v_uuid];
    let mut val = vec![0x02, 5, 0, 1, 2, 3, 4];
    let mut off = 0u8;
    val.push(0);
    for p in parts {
        off += p.len() as u8;
        val.push(off);
    }
    for p in parts {
        val.extend_from_slice(p);
    }

    let res = scrub_blob(meta, &val, &trie(&[&["drop"]])).unwrap();
    assert!(res.changed);
    let opts = Options { strict: true, canonical: false, nullable: true, tagged: true, signaling_nan: false };
    let decoded = unshredded(&res.metadata, &res.value, &opts).unwrap();
    let theirs = Variant::try_new(&res.metadata, &res.value).unwrap();
    assert!(oracle::same_value(&decoded, &theirs));
    let tagged = decode::tagged(Some(&decoded));
    assert!(!tagged.contains("drop"));
    assert!(tagged.contains("dead"));
    assert!(tagged.contains("1700000000123456789"));
    assert!(tagged.contains(&"ab".repeat(16)));

    // Large object: 260 keys (is_large=1, id_width=2) shrinking to 2 keys (is_large=0, id_width=1).
    let mut map = serde_json::Map::new();
    let mut drop_paths = Vec::new();
    for i in 0..260 {
        let k = format!("k{i:03}");
        map.insert(k.clone(), serde_json::Value::from(i));
        if i >= 2 {
            drop_paths.push(vec![k]);
        }
    }
    let json = serde_json::Value::Object(map).to_string();
    let (big_m, big_v) = encode_one_unshredded(&json);
    let res = scrub_blob(&big_m, &big_v, &Trie::from_paths(&drop_paths).unwrap()).unwrap();
    assert!(res.changed);
    let (want_m, want_v) = encode_one_unshredded(r#"{"k000":0,"k001":1}"#);
    assert_eq!(canonical_decode(&res.metadata, &res.value), canonical_decode(&want_m, &want_v));
    assert_eq!((res.metadata, res.value), (want_m, want_v));
}

#[test]
fn scrub_blob_rewrites_unsorted_object_in_canonical_key_order() {
    // Unsorted dictionary ["b", "a", "c"] (sorted_strings unset) and unsorted object fields [0, 1, 2].
    let meta = b"\x01\x03\x00\x01\x02\x03bac";
    let val = b"\x02\x03\x00\x01\x02\x00\x02\x04\x06\x0c\x01\x0c\x02\x0c\x03";
    let res = scrub_blob(meta, val, &trie(&[&["b"]])).unwrap();
    assert!(res.changed);
    let (want_m, want_v) = encode_one_unshredded(r#"{"a":2,"c":3}"#);
    assert_eq!(canonical_decode(&res.metadata, &res.value), canonical_decode(&want_m, &want_v));
    assert_eq!((res.metadata, res.value), (want_m, want_v));
}

#[test]
fn scrub_blobs_handles_nulls_and_rejects_half_null() {
    let (m, v) = encode_one_unshredded(r#"{"a":1,"b":2}"#);
    let out = scrub_blobs(&[None, Some(m.as_slice())], &[None, Some(v.as_slice())], &trie(&[&["a"]])).unwrap();
    assert!(out[0].is_none());
    let row1 = out[1].as_ref().unwrap();
    assert!(row1.changed);
    assert_eq!(canonical_decode(&row1.metadata, &row1.value), r#"["dict",[["b",["int",2]]]]"#);

    let (bad_row, fault) =
        scrub_blobs(&[None, Some(m.as_slice())], &[Some(v.as_slice()), Some(v.as_slice())], &trie(&[&["a"]]))
            .unwrap_err();
    assert_eq!((bad_row, fault.reason), (0, "invalid_shredding"));
    let (bad_row2, fault2) = scrub_blobs(&[Some(m.as_slice())], &[None], &trie(&[&["a"]])).unwrap_err();
    assert_eq!((bad_row2, fault2.reason), (0, "invalid_shredding"));
}

#[test]
fn scrub_blob_fails_closed_on_malformed_inputs() {
    let cases: &[(&[u8], &[u8], &str)] = &[
        (b"", b"\x00", "malformed_variant"),
        (b"\x02\x00\x00", b"\x00", "malformed_variant"),
        (b"\x01\x05\x00", b"\x00", "malformed_variant"),
        (b"\x01\x01\x01\x00a", b"\x00", "malformed_variant"),
        (b"\x01\x01\x00\x01\xff", b"\x00", "malformed_variant"),
        (&EMPTY_METADATA, b"", "malformed_variant"),
        (&EMPTY_METADATA, b"\x00\x00", "malformed_variant"),
        (&EMPTY_METADATA, b"\x0c", "malformed_variant"),
        (&EMPTY_METADATA, b"\x54", "malformed_variant"),
        (&EMPTY_METADATA, b"\x05\xff", "malformed_variant"),
        (&EMPTY_METADATA, b"\x20\x27\x01\x00\x00\x00", "malformed_variant"),
        (&EMPTY_METADATA, b"\x20\x00\x00\xca\x9a\x3b", "malformed_variant"),
        (&EMPTY_METADATA, b"\x02\x01\x00\x00\x01\x00", "malformed_variant"),
        // Duplicate object key:
        (b"\x01\x01\x00\x01a", b"\x02\x02\x00\x00\x00\x01\x02\x00\x00", "malformed_variant"),
        // Corrupted bytes INSIDE the exact key being scrubbed ("secret" has truncated int8 0x0c):
        (b"\x11\x02\x00\x01\x07ksecret", b"\x02\x02\x00\x01\x00\x02\x03\x0c\x01\x0c", "malformed_variant"),
    ];
    let t = trie(&[&["secret"]]);
    for &(m, v, expected_reason) in cases {
        let err = scrub_blob(m, v, &t).expect_err("malformed input must fail closed");
        assert_eq!(err.reason, expected_reason);
    }
    // Even with empty target paths, malformed input fails closed.
    let err = scrub_blob(&EMPTY_METADATA, b"\x0c", &Trie::default()).unwrap_err();
    assert_eq!(err.reason, "malformed_variant");
}

#[test]
fn scrub_shredded_storage_leaves_residuals_nested_and_lists() {
    // Shredding schema:
    // object {
    //   email: string,
    //   nested: object { token: string, keep: int64 },
    //   items: array<object { id: int64 }>,
    //   dyn: variant,
    // }
    let email_group = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Utf8, true),
    ]));
    let token_group = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Utf8, true),
    ]));
    let keep_group = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Int64, true),
    ]));
    let nested_typed = DataType::Struct(Fields::from(vec![
        Field::new("token", token_group, false),
        Field::new("keep", keep_group, false),
    ]));
    let nested_group = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", nested_typed, true),
    ]));
    let id_group = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::Int64, true),
    ]));
    let item_typed = DataType::Struct(Fields::from(vec![Field::new("id", id_group, false)]));
    let item_elem = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", item_typed, true),
    ]));
    let items_group = DataType::Struct(Fields::from(vec![
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", DataType::List(Arc::new(Field::new("element", item_elem, false))), true),
    ]));
    let dyn_group = DataType::Struct(Fields::from(vec![Field::new("value", DataType::Binary, true)]));
    let root_typed = DataType::Struct(Fields::from(vec![
        Field::new("email", email_group, false),
        Field::new("nested", nested_group, false),
        Field::new("items", items_group, false),
        Field::new("dyn", dyn_group, false),
    ]));
    let write_type = DataType::Struct(Fields::from(vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", root_typed, true),
    ]));
    let plan = Plan::new(&write_type).unwrap();

    let rows = vec![
        // Row 0: shredded email + nested shredded token + nested residual secret + dyn secret + root residual secret + list element with residual key "z".
        Some(
            r#"{"email":"alice@example.com","nested":{"token":"tok1","keep":10,"sub_secret":"s1"},"items":[{"id":1,"z":"stay"}],"dyn":{"secret":"d1","ok":2},"root_secret":"r1"}"#,
        ),
        // Row 1: declared shredded field "email" holding type-mismatched int in email.value!
        Some(r#"{"email":999,"nested":{"keep":20}}"#),
        // Row 2: clean row (untouched).
        Some(r#"{"nested":{"keep":30},"other":"clean"}"#),
        // Row 3: SQL NULL.
        None,
        // Row 4: declared field "email" holding object in email.value, target ("email", "inner")!
        Some(r#"{"email":{"inner":"drop","outer":"keep"}}"#),
    ];
    let (chunk, field) = encode_storage(&rows, &plan);

    let t = trie(&[
        &["email", "inner"],
        &["nested", "token"],
        &["nested", "sub_secret"],
        &["dyn", "secret"],
        &["root_secret"],
    ]);
    let res = scrub_storage(&[(chunk.clone(), field.clone())], &t, true).unwrap();
    assert_eq!(res.changed_rows, 2);
    assert_eq!(
        (0..5).map(|i| res.changed_masks[0].value(i)).collect::<Vec<_>>(),
        vec![true, false, false, false, true]
    );
    let got_rows = canonical_decode_storage(&res.chunks[0], &field);

    let expected_rows = vec![
        Some(r#"{"email":"alice@example.com","nested":{"keep":10},"items":[{"id":1,"z":"stay"}],"dyn":{"ok":2}}"#),
        Some(r#"{"email":999,"nested":{"keep":20}}"#),
        Some(r#"{"nested":{"keep":30},"other":"clean"}"#),
        None,
        Some(r#"{"email":{"outer":"keep"}}"#),
    ];
    let (want_chunk, _) = encode_storage(&expected_rows, &plan);
    let want_rows = canonical_decode_storage(&want_chunk, &field);
    assert_eq!(got_rows, want_rows);

    // Now also scrub top-level "email" and "items" (drops shredded leaf, type-mismatched fallback, AND list elements).
    let t2 = trie(&[&["email"], &["items"]]);
    let res2 = scrub_storage(&[(res.chunks[0].clone(), field.clone())], &t2, true).unwrap();
    assert_eq!(res2.changed_rows, 3); // rows 0, 1, 4
    let got_rows2 = canonical_decode_storage(&res2.chunks[0], &field);
    let expected_rows2 = vec![
        Some(r#"{"nested":{"keep":10},"dyn":{"ok":2}}"#),
        Some(r#"{"nested":{"keep":20}}"#),
        Some(r#"{"nested":{"keep":30},"other":"clean"}"#),
        None,
        Some(r#"{}"#),
    ];
    let (want_chunk2, _) = encode_storage(&expected_rows2, &plan);
    assert_eq!(got_rows2, canonical_decode_storage(&want_chunk2, &field));

    // Verify zero PII bytes survive in the cleared "email" string leaf buffer!
    let root_typed_arr = res2.chunks[0].as_struct().column_by_name("typed_value").unwrap().as_struct();
    let email_typed = root_typed_arr
        .column_by_name("email")
        .unwrap()
        .as_struct()
        .column_by_name("typed_value")
        .unwrap()
        .as_string::<i32>();
    assert_eq!(email_typed.null_count(), 5);
    assert!(email_typed.value_data().is_empty(), "scrubbed string bytes must be cleared from Arrow buffer");

    // Verify clean re-scrub takes zero-copy fast path.
    let res3 = scrub_storage(&[(res2.chunks[0].clone(), field.clone())], &t2, true).unwrap();
    assert_eq!(res3.changed_rows, 0);
    assert!(Arc::ptr_eq(&res3.chunks[0], &res2.chunks[0]));
}

#[test]
fn scrub_storage_fails_closed_on_shredding_faults() {
    // Declared field "a" duplicated in residual -> must fail closed even when scrubbing "a"!
    let a_group: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", DataType::Int64, true),
        ]),
        vec![
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef,
        ],
        None,
    ));
    let typed: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![Field::new("a", a_group.data_type().clone(), false)]),
        vec![a_group],
        None,
    ));
    let storage: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", typed.data_type().clone(), true),
        ]),
        vec![
            Arc::new(BinaryArray::from(vec![Some(&b"\x11\x01\x00\x01a"[..])])) as ArrayRef,
            Arc::new(BinaryArray::from(vec![Some(&b"\x02\x01\x00\x00\x02\x0c\x02"[..])])) as ArrayRef,
            typed,
        ],
        None,
    ));
    let field: FieldRef = Arc::new(Field::new("", storage.data_type().clone(), true));
    let (row, fault) = scrub_storage(&[(storage, field)], &trie(&[&["a"]]), true).unwrap_err();
    assert_eq!((row, fault.reason), (Some(0), "invalid_shredding"));

    // SQL NULL into NOT NULL column fails closed.
    let plan = Plan::default();
    let (null_chunk, null_field) = encode_storage(&[None], &plan);
    let (row, fault) = scrub_storage(&[(null_chunk, null_field)], &trie(&[&["a"]]), false).unwrap_err();
    assert_eq!((row, fault.reason), (Some(0), "sql_null_in_not_null"));

    // Invalid list element type (not a struct group) fails closed with shape error.
    let bad_list = ListArray::new(
        Arc::new(Field::new("element", DataType::Int64, true)),
        OffsetBuffer::from_lengths([1]),
        Arc::new(Int64Array::from(vec![Some(1)])),
        None,
    );
    let bad_root: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", bad_list.data_type().clone(), true),
        ]),
        vec![
            Arc::new(BinaryArray::from(vec![Some(&EMPTY_METADATA[..])])) as ArrayRef,
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
            Arc::new(bad_list) as ArrayRef,
        ],
        None,
    ));
    let bad_field: FieldRef = Arc::new(Field::new("", bad_root.data_type().clone(), true));
    let (row, fault) = scrub_storage(&[(bad_root, bad_field)], &trie(&[&["a"]]), true).unwrap_err();
    assert_eq!((row, fault.reason), (None, "invalid_shredding"));

    // Also test a primitive with both value and typed_value set inside a removed field -> must fail closed!
    let dual_a: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", DataType::Int64, true),
        ]),
        vec![
            Arc::new(BinaryArray::from(vec![Some(&b"\x0c\x01"[..])])) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef,
        ],
        None,
    ));
    let dual_typed: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![Field::new("a", dual_a.data_type().clone(), false)]),
        vec![dual_a],
        None,
    ));
    let dual_root: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", dual_typed.data_type().clone(), true),
        ]),
        vec![
            Arc::new(BinaryArray::from(vec![Some(&b"\x11\x01\x00\x01a"[..])])) as ArrayRef,
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
            dual_typed,
        ],
        None,
    ));
    let dual_field: FieldRef = Arc::new(Field::new("", dual_root.data_type().clone(), true));
    let (row, fault) = scrub_storage(&[(dual_root, dual_field)], &trie(&[&["a"]]), true).unwrap_err();
    assert_eq!((row, fault.reason), (Some(0), "invalid_shredding"));
    let _ = scrub::Trie::default();
}
