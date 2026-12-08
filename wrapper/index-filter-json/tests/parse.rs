use timslite::IndexFilterValue;
use timslite_index_filter_json::parse_index_filter;

fn obj(entries: Vec<(&str, IndexFilterValue)>) -> IndexFilterValue {
    IndexFilterValue::Object(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

fn arr(values: Vec<IndexFilterValue>) -> IndexFilterValue {
    IndexFilterValue::Array(values)
}

#[test]
fn parses_nested_document_and_preserves_order() {
    let filter =
        parse_index_filter(r#"{"<I0": {"$gte": 1, "$lt": 10}, "$or": [{"<I0": 1}, {"<I0": 2}]}"#)
            .unwrap();

    assert_eq!(
        filter,
        vec![
            (
                "<I0".to_string(),
                obj(vec![
                    ("$gte", IndexFilterValue::U64(1)),
                    ("$lt", IndexFilterValue::U64(10)),
                ]),
            ),
            (
                "$or".to_string(),
                arr(vec![
                    obj(vec![("<I0", IndexFilterValue::U64(1))]),
                    obj(vec![("<I0", IndexFilterValue::U64(2))]),
                ]),
            ),
        ]
    );
}

#[test]
fn rejects_duplicate_keys_with_path() {
    let error = parse_index_filter(r#"{"a": {"b": 1, "b": 2}}"#).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("duplicate key 'b'"), "{message}");
    assert!(message.contains("$.a.b"), "{message}");
}

#[test]
fn duplicate_detection_uses_decoded_keys() {
    let error = parse_index_filter(r#"{"\u0061": 1, "a": 2}"#).unwrap_err();
    assert!(error.to_string().contains("duplicate key 'a'"));
}

#[test]
fn accepts_full_integer_ranges() {
    assert_eq!(
        parse_index_filter(r#"{"<Q0": 18446744073709551615}"#).unwrap(),
        vec![("<Q0".to_string(), IndexFilterValue::U64(u64::MAX))]
    );
    assert_eq!(
        parse_index_filter(r#"{"<q0": -9223372036854775808}"#).unwrap(),
        vec![("<q0".to_string(), IndexFilterValue::I64(i64::MIN))]
    );
}

#[test]
fn rejects_oversized_integers_instead_of_falling_back_to_float() {
    for input in [
        r#"{"<Q0": 18446744073709551616}"#,
        r#"{"<q0": -9223372036854775809}"#,
        r#"{"<Q0": 99999999999999999999999999999999999999}"#,
    ] {
        let error = parse_index_filter(input).unwrap_err();
        assert!(
            error.to_string().contains("out of range"),
            "{input}: {error}"
        );
    }
}

#[test]
fn preserves_float_token_shape() {
    assert_eq!(
        parse_index_filter(r#"{"<d0": 1.0}"#).unwrap(),
        vec![("<d0".to_string(), IndexFilterValue::F64(1.0))]
    );
    assert_eq!(
        parse_index_filter(r#"{"<d0": 1e2}"#).unwrap(),
        vec![("<d0".to_string(), IndexFilterValue::F64(100.0))]
    );
}

#[test]
fn rejects_non_finite_exponents() {
    for input in [r#"{"<d0": 1e999}"#, r#"{"<d0": -1e999}"#] {
        let error = parse_index_filter(input).unwrap_err();
        assert!(error.to_string().contains("finite"), "{input}: {error}");
    }
}

#[test]
fn rejects_malformed_payloads() {
    for input in [
        "",
        "   ",
        "{",
        "[]",
        "null",
        "{\"a\": }",
        "{\"a\" 1}",
        "{\"a\": 1,}",
        "{\"a\": [1,]}",
        "{'a': 1}",
        "{\"a\": 01}",
        "{\"a\": .5}",
        "{\"a\": 1.}",
        "{\"a\": +1}",
        "{\"a\": tru}",
        "{\"a\": 1} trailing",
        "{\"a\": \"text\"}",
        "{\"a\": null}",
        "{\"a\": true}",
        "{\"a\": \"\\q\"}",
        "{\"a\": \"\\uD800\"}",
    ] {
        assert!(parse_index_filter(input).is_err(), "accepted: {input}");
    }
}

fn nested_not(depth: usize) -> String {
    let mut document = "{}".to_string();
    for _ in 1..depth {
        document = format!("{{\"$not\": {document}}}");
    }
    document
}

#[test]
fn enforces_core_depth_limit() {
    assert!(parse_index_filter(&nested_not(32)).is_ok());
    let error = parse_index_filter(&nested_not(33)).unwrap_err();
    assert!(error.to_string().contains("max depth 32"), "{error}");
}
