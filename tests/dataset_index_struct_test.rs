//! Public fixed-length index-struct codec integration tests.
//!
//! These exercise the Rust-only `CompiledIndexStruct`/`IndexStructValue` API:
//! byte layout across every type code and both endiannesses, lossless numeric
//! conversion, and end-to-end parity with the existing index-filter query path.

use timslite::{
    CompiledIndexStruct, DataSet, DataSetConfigBuilder, IndexFilterValue, IndexStructValue, Store,
    StoreConfig,
};

fn open_store(dir: &tempfile::TempDir) -> Store {
    let config = StoreConfig::builder()
        .enable_journal(false)
        .enable_background_thread(false)
        .build();
    Store::open(dir.path(), config).unwrap()
}

fn create_dataset(store: &mut Store, name: &str, index_data_size: u32) -> DataSet {
    let config = DataSetConfigBuilder::from_store(store.config())
        .index_continuous(0)
        .index_data_size(index_data_size);
    store
        .create_dataset_with_config(name, "data", Some(config))
        .unwrap()
}

/// Run `f` against a freshly created dataset of the requested index width.
fn with_dataset<T>(width: u32, f: impl FnOnce(&DataSet) -> T) -> T {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_struct_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "data", width);
    f(&ds)
}

fn compile(width: u32, format: &str) -> CompiledIndexStruct {
    with_dataset(width, |ds| ds.compile_index_struct(format).unwrap())
}

fn encode_one(width: u32, format: &str, value: IndexStructValue) -> timslite::Result<Vec<u8>> {
    with_dataset(width, |ds| {
        ds.compile_index_struct(format).unwrap().encode(&[value])
    })
}

fn decode_one(width: u32, format: &str, bytes: &[u8]) -> timslite::Result<Vec<IndexStructValue>> {
    with_dataset(width, |ds| {
        ds.compile_index_struct(format).unwrap().decode(bytes)
    })
}

fn u(value: u64) -> IndexFilterValue {
    IndexFilterValue::U64(value)
}

/// Pack `raw` into `width` bytes for the requested endianness.
fn pack(raw: u64, width: usize, little: bool) -> Vec<u8> {
    let mut bytes = vec![0u8; width];
    for (index, byte) in bytes.iter_mut().enumerate() {
        let shift = if little {
            8 * index
        } else {
            8 * (width - 1 - index)
        };
        *byte = ((raw >> shift) & 0xFF) as u8;
    }
    bytes
}

fn f32_bits(value: f32) -> u64 {
    value.to_bits() as u64
}

fn f64_bits(value: f64) -> u64 {
    value.to_bits()
}

// ── Layout and end-to-end parity ───────────────────────────────────────────

#[test]
fn encodes_hbi_layout_and_decodes_exact_variants() {
    let compiled = compile(10, "HBI");
    let bytes = compiled
        .encode(&[
            IndexStructValue::I32(42),
            IndexStructValue::I32(7),
            IndexStructValue::U64(1000),
        ])
        .unwrap();
    assert_eq!(bytes, vec![0, 42, 7, 0, 0, 3, 232, 0, 0, 0]);
    assert_eq!(
        compiled.decode(&bytes).unwrap(),
        vec![
            IndexStructValue::U16(42),
            IndexStructValue::U8(7),
            IndexStructValue::U32(1000),
        ]
    );
}

#[test]
fn encoded_bytes_drive_the_existing_index_filter_path() {
    with_dataset(10, |ds| {
        let compiled = ds.compile_index_struct("HBI").unwrap();
        let bytes = compiled
            .encode(&[
                IndexStructValue::I32(42),
                IndexStructValue::I32(7),
                IndexStructValue::U64(1000),
            ])
            .unwrap();
        ds.write_with_index_data(100, b"a", &bytes).unwrap();
        ds.write_with_index_data(
            101,
            b"b",
            &compiled
                .encode(&[
                    IndexStructValue::I32(43),
                    IndexStructValue::I32(7),
                    IndexStructValue::U64(1000),
                ])
                .unwrap(),
        )
        .unwrap();

        let filter = ds
            .compile_index_filter(&vec![
                ("H0".to_string(), u(42)),
                ("B2".to_string(), u(7)),
                ("I3".to_string(), u(1000)),
            ])
            .unwrap();
        assert_eq!(
            ds.query_with_index_filter(100, 101, &filter).unwrap(),
            vec![(100, b"a".to_vec())]
        );

        let never = ds
            .compile_index_filter(&vec![("H0".to_string(), u(999))])
            .unwrap();
        assert!(ds
            .query_with_index_filter(100, 101, &never)
            .unwrap()
            .is_empty());

        let (_, data, stored) = ds.read_with_index_data(100).unwrap().unwrap();
        assert_eq!(data, b"a");
        assert_eq!(
            compiled.decode(&stored).unwrap()[0],
            IndexStructValue::U16(42)
        );
    });
}

#[test]
fn default_big_endian_matches_explicit_prefix_and_little_endian_filters() {
    let values = [
        IndexStructValue::U16(0x1234),
        IndexStructValue::U8(0x56),
        IndexStructValue::U32(0x789A_BCDE),
    ];
    let big_default = compile(7, "HBI").encode(&values).unwrap();
    let big_explicit = compile(7, ">HBI").encode(&values).unwrap();
    assert_eq!(big_default, big_explicit);
    assert_eq!(big_default, vec![0x12, 0x34, 0x56, 0x78, 0x9A, 0xBC, 0xDE]);

    let little = compile(7, "<HBI").encode(&values).unwrap();
    assert_eq!(little, vec![0x34, 0x12, 0x56, 0xDE, 0xBC, 0x9A, 0x78]);

    with_dataset(7, |ds| {
        ds.write_with_index_data(100, b"a", &little).unwrap();
        let filter = ds
            .compile_index_filter(&vec![
                ("<H0".to_string(), u(0x1234)),
                ("<B2".to_string(), u(0x56)),
                ("<I3".to_string(), u(0x789A_BCDE)),
            ])
            .unwrap();
        assert_eq!(
            ds.query_with_index_filter(100, 100, &filter).unwrap(),
            vec![(100, b"a".to_vec())]
        );
    });
}

#[test]
fn decode_ignores_nonzero_tail_and_encode_zero_fills_it() {
    let compiled = compile(10, "HBI");
    let with_tail = [0u8, 42, 7, 0, 0, 3, 232, 9, 8, 7];
    assert_eq!(
        compiled.decode(&with_tail).unwrap(),
        vec![
            IndexStructValue::U16(42),
            IndexStructValue::U8(7),
            IndexStructValue::U32(1000),
        ]
    );
    let reencoded = compiled
        .encode(&[
            IndexStructValue::U16(42),
            IndexStructValue::U8(7),
            IndexStructValue::U32(1000),
        ])
        .unwrap();
    assert_eq!(reencoded, vec![0, 42, 7, 0, 0, 3, 232, 0, 0, 0]);
}

#[test]
fn empty_layout_is_valid_at_any_width() {
    let zero = compile(0, "");
    assert_eq!(zero.encode(&[]).unwrap(), Vec::<u8>::new());
    assert!(zero.decode(&[]).unwrap().is_empty());

    let wide = compile(4, "");
    assert_eq!(wide.encode(&[]).unwrap(), vec![0, 0, 0, 0]);
    assert!(wide.decode(&[1, 2, 3, 4]).unwrap().is_empty());
    assert_eq!(
        wide.decode(&[0, 0, 0, 0]).unwrap(),
        Vec::<IndexStructValue>::new()
    );
}

#[test]
fn rejects_count_and_width_mismatches() {
    let compiled = compile(10, "HBI");
    assert!(compiled
        .encode(&[IndexStructValue::U16(1), IndexStructValue::U8(2)])
        .is_err());
    assert!(compiled
        .encode(&[
            IndexStructValue::U16(1),
            IndexStructValue::U8(2),
            IndexStructValue::U32(3),
            IndexStructValue::U32(4),
        ])
        .is_err());
    assert!(compiled.decode(&[0u8; 9]).is_err());
    assert!(compiled.decode(&[0u8; 11]).is_err());
}

#[test]
fn rejects_invalid_formats() {
    for format in [
        ">",
        "<",
        "T",
        "T100",
        "X",
        "H1",
        "H I",
        "Hé",
        "é",
        "QQQQQQQQQ",
        "bB h",
    ] {
        assert!(
            with_dataset(64, |ds| ds.compile_index_struct(format)).is_err(),
            "format {format:?} should be rejected"
        );
    }
    assert!(with_dataset(3, |ds| ds.compile_index_struct("HBI")).is_err());
    assert!(with_dataset(6, |ds| ds.compile_index_struct("HBI")).is_err());
    assert!(with_dataset(7, |ds| ds.compile_index_struct("HBI")).is_ok());
}

#[test]
fn codec_survives_dataset_close() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_struct_detached_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "data", 10);
    let compiled = ds.compile_index_struct("HBI").unwrap();
    ds.close().unwrap();
    drop(store);
    drop(dir);

    let bytes = compiled
        .encode(&[
            IndexStructValue::I32(42),
            IndexStructValue::I32(7),
            IndexStructValue::U64(1000),
        ])
        .unwrap();
    assert_eq!(bytes, vec![0, 42, 7, 0, 0, 3, 232, 0, 0, 0]);
    assert_eq!(
        compiled.decode(&bytes).unwrap(),
        vec![
            IndexStructValue::U16(42),
            IndexStructValue::U8(7),
            IndexStructValue::U32(1000),
        ]
    );
}

// ── Numeric losslessness ───────────────────────────────────────────────────

#[test]
fn every_code_and_alias_roundtrips_in_both_endians() {
    // (code, width, raw bits, expected decoded variant)
    let cases: &[(&str, usize, u64, IndexStructValue)] = &[
        ("b", 1, 0xFF, IndexStructValue::I8(-1)),
        ("B", 1, 0xFF, IndexStructValue::U8(255)),
        ("h", 2, 0xFFFE, IndexStructValue::I16(-2)),
        ("H", 2, 0xABCD, IndexStructValue::U16(0xABCD)),
        ("i", 4, 0xFFFF_FFFD, IndexStructValue::I32(-3)),
        ("l", 4, 0xFFFF_FFFD, IndexStructValue::I32(-3)),
        ("I", 4, 0xDEAD_BEEF, IndexStructValue::U32(0xDEAD_BEEF)),
        ("L", 4, 0xDEAD_BEEF, IndexStructValue::U32(0xDEAD_BEEF)),
        (
            "q",
            8,
            0x8000_0000_0000_0000,
            IndexStructValue::I64(i64::MIN),
        ),
        ("Q", 8, u64::MAX, IndexStructValue::U64(u64::MAX)),
        ("f", 4, f32_bits(1.5), IndexStructValue::F32(1.5)),
        ("d", 8, f64_bits(-1.5), IndexStructValue::F64(-1.5)),
    ];

    for &(code, width, raw, expected) in cases {
        for little in [false, true] {
            let prefix = if little { "<" } else { ">" };
            let format = format!("{prefix}{code}");
            let bytes = pack(raw, width, little);
            let compiled = compile(width as u32, &format);
            assert_eq!(
                compiled.decode(&bytes).unwrap(),
                vec![expected],
                "{format} decode"
            );
            assert_eq!(
                compiled.encode(std::slice::from_ref(&expected)).unwrap(),
                bytes,
                "{format} encode"
            );
        }
    }
}

#[test]
fn integer_boundaries_and_range_checks() {
    // Exact boundaries roundtrip.
    assert_eq!(
        encode_one(8, "q", IndexStructValue::I64(i64::MIN)).unwrap(),
        pack(0x8000_0000_0000_0000, 8, false)
    );
    assert_eq!(
        encode_one(8, "Q", IndexStructValue::U64(u64::MAX)).unwrap(),
        pack(u64::MAX, 8, false)
    );
    assert_eq!(
        encode_one(1, "B", IndexStructValue::U8(255)).unwrap(),
        vec![0xFF]
    );
    assert_eq!(
        encode_one(1, "b", IndexStructValue::I8(-128)).unwrap(),
        vec![0x80]
    );

    // Cross-width, cross-sign conversion when representable.
    assert_eq!(
        encode_one(1, "b", IndexStructValue::I32(42)).unwrap(),
        vec![42]
    );
    assert_eq!(
        encode_one(2, "H", IndexStructValue::U64(0xABCD)).unwrap(),
        vec![0xAB, 0xCD]
    );

    // Out of range or sign-incompatible conversions are rejected.
    assert!(encode_one(1, "b", IndexStructValue::I32(128)).is_err());
    assert!(encode_one(1, "B", IndexStructValue::I32(-1)).is_err());
    assert!(encode_one(1, "B", IndexStructValue::U64(256)).is_err());
    assert!(encode_one(2, "h", IndexStructValue::I64(i64::MIN)).is_err());
    assert!(encode_one(8, "q", IndexStructValue::U64(u64::MAX)).is_err());

    // Decoded variants reflect the target storage type, not the input variant.
    let compiled = compile(4, "I");
    let bytes = compiled.encode(&[IndexStructValue::I64(7)]).unwrap();
    assert_eq!(bytes, vec![0, 0, 0, 7]);
    assert_eq!(
        compiled.decode(&bytes).unwrap(),
        vec![IndexStructValue::U32(7)]
    );
}

#[test]
fn float_bit_patterns_preserve_same_width_and_exact_widening() {
    let f32_nan = f32::from_bits(0x7FC0_1234);
    let f64_nan = f64::from_bits(0x7FF8_0000_0000_1234);

    // Same-width NaN bit patterns survive a roundtrip.
    let bytes = encode_one(4, "f", IndexStructValue::F32(f32_nan)).unwrap();
    let IndexStructValue::F32(decoded) = decode_one(4, "f", &bytes).unwrap().remove(0) else {
        panic!("expected F32");
    };
    assert_eq!(decoded.to_bits(), f32_nan.to_bits());

    let bytes = encode_one(8, "d", IndexStructValue::F64(f64_nan)).unwrap();
    let IndexStructValue::F64(decoded) = decode_one(8, "d", &bytes).unwrap().remove(0) else {
        panic!("expected F64");
    };
    assert_eq!(decoded.to_bits(), f64_nan.to_bits());

    // Signed zero, infinities and subnormals survive bit-for-bit.
    for value in [
        0.0f32,
        -0.0f32,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::from_bits(1),
    ] {
        let bytes = encode_one(4, "f", IndexStructValue::F32(value)).unwrap();
        let IndexStructValue::F32(decoded) = decode_one(4, "f", &bytes).unwrap().remove(0) else {
            panic!("expected F32");
        };
        assert_eq!(decoded.to_bits(), value.to_bits());
    }
    for value in [
        0.0f64,
        -0.0f64,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::from_bits(1),
    ] {
        let bytes = encode_one(8, "d", IndexStructValue::F64(value)).unwrap();
        let IndexStructValue::F64(decoded) = decode_one(8, "d", &bytes).unwrap().remove(0) else {
            panic!("expected F64");
        };
        assert_eq!(decoded.to_bits(), value.to_bits());
    }

    // F32 -> f64 widening is exact and preserves signed zero/infinity.
    let bytes = encode_one(8, "d", IndexStructValue::F32(-0.0)).unwrap();
    let IndexStructValue::F64(decoded) = decode_one(8, "d", &bytes).unwrap().remove(0) else {
        panic!("expected F64");
    };
    assert_eq!(decoded.to_bits(), (-0.0f64).to_bits());

    // F64 narrowing succeeds only when it roundtrips bit-exactly.
    assert!(encode_one(4, "f", IndexStructValue::F64(1.5)).is_ok());
    assert!(encode_one(4, "f", IndexStructValue::F64(0.1)).is_err());
    assert!(encode_one(4, "f", IndexStructValue::F64(1e300)).is_err());
    assert!(encode_one(4, "f", IndexStructValue::F64(1e-300)).is_err());

    // Cross-width NaN cannot preserve its bit pattern and is rejected.
    assert!(encode_one(8, "d", IndexStructValue::F32(f32::NAN)).is_err());
    assert!(encode_one(4, "f", IndexStructValue::F64(f64::NAN)).is_err());

    // Integers never convert implicitly to floats or vice versa.
    assert!(encode_one(4, "f", IndexStructValue::I32(1)).is_err());
    assert!(encode_one(4, "I", IndexStructValue::F64(1.0)).is_err());
    assert!(encode_one(8, "d", IndexStructValue::U64(1)).is_err());
    assert!(encode_one(8, "Q", IndexStructValue::F32(1.0)).is_err());
}

#[test]
fn compile_error_is_invalid_data() {
    let error = with_dataset(2, |ds| ds.compile_index_struct("HBI")).unwrap_err();
    assert!(
        matches!(error, timslite::TmslError::InvalidData(_)),
        "{error}"
    );
}

#[test]
fn invalid_type_diagnostic_uses_original_format_offset() {
    let compile_message =
        |format: &str| match with_dataset(64, |ds| ds.compile_index_struct(format)).unwrap_err() {
            timslite::TmslError::InvalidData(message) => message,
            other => panic!("expected InvalidData for {format:?}, got {other}"),
        };

    // Without a prefix, 'X' is at byte 1.
    let message = compile_message("HX");
    assert!(message.contains("format byte 1"), "{message}");

    // With a byte-order prefix, the prefix occupies byte 0, so the invalid
    // type code is still reported at its original byte 2.
    let message = compile_message(">HX");
    assert!(message.contains("format byte 2"), "{message}");

    // The same holds for a little-endian prefix.
    let message = compile_message("<HX");
    assert!(message.contains("format byte 2"), "{message}");
}

#[test]
fn compile_index_struct_after_close_succeeds() {
    let dir = tempfile::Builder::new()
        .prefix("timslite_index_struct_after_close_")
        .tempdir()
        .unwrap();
    let mut store = open_store(&dir);
    let ds = create_dataset(&mut store, "data", 10);
    ds.close().unwrap();

    // Compilation reads the immutable configured width, not mmap state.
    let compiled = ds.compile_index_struct("HBI").unwrap();
    let bytes = compiled
        .encode(&[
            IndexStructValue::I32(42),
            IndexStructValue::I32(7),
            IndexStructValue::U64(1000),
        ])
        .unwrap();
    drop(store);
    drop(dir);

    assert_eq!(bytes, vec![0, 42, 7, 0, 0, 3, 232, 0, 0, 0]);
    assert_eq!(
        compiled.decode(&bytes).unwrap(),
        vec![
            IndexStructValue::U16(42),
            IndexStructValue::U8(7),
            IndexStructValue::U32(1000),
        ]
    );
}

#[test]
fn oversized_format_is_rejected() {
    // The first field already exceeds a narrow width.
    assert!(with_dataset(2, |ds| ds.compile_index_struct("QQQQ")).is_err());

    // A format far larger than the configured width must be rejected by the
    // width check. This also guards against eagerly sizing field storage to
    // `format.len()` before any field is validated.
    let long = "Q".repeat(100_000);
    let error = with_dataset(8, |ds| ds.compile_index_struct(&long)).unwrap_err();
    assert!(
        matches!(error, timslite::TmslError::InvalidData(_)),
        "{error}"
    );
}
