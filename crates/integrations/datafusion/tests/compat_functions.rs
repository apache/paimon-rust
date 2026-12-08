// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use datafusion::common::ScalarValue;
use paimon_datafusion::SQLContext;

async fn assert_true(ctx: &SQLContext, expressions: &[&str]) {
    for expression in expressions {
        let batches = ctx
            .sql(&format!("SELECT {expression}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
            ScalarValue::Boolean(Some(true)),
            "{expression}"
        );
    }
}

async fn assert_error(ctx: &SQLContext, expression: &str, expected: &str) {
    let result = ctx.sql(&format!("SELECT {expression}")).await;
    let error = match result {
        Err(error) => error,
        Ok(frame) => frame.collect().await.unwrap_err(),
    };
    assert!(
        error.to_string().contains(expected),
        "{expression}: {error}"
    );
}

#[tokio::test]
async fn cosine_similarity_preserves_sign_and_vector_magnitude_independence() {
    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &[
            "cosine_similarity([1, 0], [1, 0]) = 1.0",
            "cosine_similarity([1, 0], [-1, 0]) = -1.0",
            "cosine_similarity([1, 0], [1e-17, 1]) > 0.0",
            "cosine_similarity([1e200], [1e-200]) = 1.0",
            "cosine_similarity([1e200], [1e200]) = 1.0",
            "cosine_similarity(arrow_cast([1,0], 'ListView(Int64)'), [1,0]) = 1.0",
            "cosine_similarity(arrow_cast([1,0], 'LargeListView(Int64)'), [1,0]) = 1.0",
            "cosine_similarity([1, 0], [0, 0]) IS NULL",
            "cosine_similarity([1, NULL], [1, 0]) IS NULL",
            "cosine_similarity(NULL, [1, 0]) IS NULL",
        ],
    )
    .await;
    assert_error(&ctx, "cosine_similarity([1, 0], [1])", "same length").await;
    assert_error(
        &ctx,
        "cosine_similarity([[1]], [[1]])",
        "one-dimensional numeric arrays",
    )
    .await;
    assert_error(
        &ctx,
        "cosine_similarity(['1'], ['1'])",
        "one-dimensional numeric arrays",
    )
    .await;
}

#[tokio::test]
async fn mod_preserves_numeric_remainder_and_null_semantics() {
    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &[
            "mod(5, 2) = 1",
            "mod(-5, 2) = -1",
            "mod(5, -2) = 1",
            "mod(5.5, 2.0) = 5.5 % 2.0",
            "mod(CAST(7 AS BIGINT), 3) = 1",
            "mod(CAST(NULL AS BIGINT), 2) IS NULL",
            "mod(NULL, 2) IS NULL",
            "mod(2, NULL) IS NULL",
        ],
    )
    .await;
    assert_true(&ctx, &["mod(1, 0) IS NULL"]).await;
}

#[tokio::test]
async fn mod_uses_upstream_spark_decimal_coercion() {
    let ctx = SQLContext::new();
    let batches = ctx
        .sql("SELECT mod(CAST(5.55 AS DECIMAL(10,2)),CAST(2.1 AS DECIMAL(4,1)))")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Decimal128(Some(135), 10, 2)
    );
}

#[tokio::test]
async fn date_sub_null_days_propagate_through_date_coercion() {
    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &["date_sub('2024-03-01', CAST(NULL AS BIGINT)) IS NULL"],
    )
    .await;
    let batches = ctx
        .sql(
            "SELECT date_sub(d, days) FROM (VALUES \
        ('2024-03-01', CAST(NULL AS BIGINT)), ('2024-03-01', CAST(1 AS BIGINT))) AS t(d, days)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Date32(None)
    );
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 1).unwrap(),
        ScalarValue::Date32(Some(19782))
    );
}

#[tokio::test]
async fn regexp_extraction_handles_groups_no_match_unicode_and_nulls() {
    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &[
            "regexp_extract('a12b', '([0-9]+)') = '12'",
            "regexp_extract('a12b', '([0-9]+)', 0) = '12'",
            "regexp_extract('no match', '([0-9]+)') = ''",
            "regexp_extract('b', '(a)?b') = ''",
            "regexp_extract('你好42', '(你好)([0-9]+)', 1) = '你好'",
            "regexp_extract_all('a1 b2', '([a-z])([0-9])', 2) = ['1', '2']",
            "cardinality(regexp_extract_all('no match', '([0-9]+)')) = 0",
            "regexp_extract(NULL, '(x)') IS NULL",
            "regexp_extract_all('x', NULL) IS NULL",
            "regexp_extract('x', '(x)', NULL) IS NULL",
        ],
    )
    .await;
    assert_error(
        &ctx,
        "regexp_extract('x', '[')",
        "Invalid regular expression",
    )
    .await;
    assert_error(&ctx, "regexp_extract('x', '(x)', -1)", "non-negative").await;
    assert_error(&ctx, "regexp_extract_all('x', '(x)', 2)", "group index").await;
}

#[tokio::test]
async fn regexp_extraction_evaluates_dynamic_patterns_and_indices() {
    let ctx = SQLContext::new();
    let batches = ctx
        .sql(
            "SELECT regexp_extract(s, p, i) FROM (VALUES \
        ('a12', '([0-9]+)', 1), ('b34', '(b)(34)', 2), ('c56', '(c)', 0), \
        (NULL, '(x)', 1)) AS t(s, p, i)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for (row, expected) in [Some("12"), Some("34"), Some("c"), None]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), row).unwrap(),
            ScalarValue::Utf8(expected.map(str::to_string))
        );
    }
}

#[tokio::test]
async fn date_sub_handles_leap_days_negative_days_and_overflow() {
    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &[
            "date_sub(DATE '2024-03-01', 1) = DATE '2024-02-29'",
            "date_sub('2024-03-01', -1) = DATE '2024-03-02'",
            "date_sub(DATE '2024-03-01', 0) = DATE '2024-03-01'",
            "date_sub(CAST(NULL AS DATE), 1) IS NULL",
        ],
    )
    .await;
    assert_error(
        &ctx,
        "date_sub(DATE '2024-03-01', 9223372036854775807)",
        "Int32",
    )
    .await;
}

#[tokio::test]
async fn sha2_and_base64_preserve_padding_binary_and_null_contracts() {
    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &[
            "sha2('abc', 256) = 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'",
            "sha2('abc', 0) = sha2('abc', 256)",
            "length(sha2('abc', 224)) = 56",
            "length(sha2('abc', 384)) = 96",
            "length(sha2('abc', 512)) = 128",
            "sha2('abc', 123) IS NULL",
            "sha2(NULL, 256) IS NULL",
            "sha2('abc', NULL) IS NULL",
            "sha2(decode('616263', 'hex'), 256) = sha2('abc', 256)",
            "to_base64('f') = 'Zg=='",
            "to_base64('fo') = 'Zm8='",
            "to_base64('foo') = 'Zm9v'",
            "to_base64('') = ''",
            "to_base64(NULL) IS NULL",
            "to_base64(decode('00ff', 'hex')) = 'AP8='",
        ],
    )
    .await;
}

#[tokio::test]
async fn aes_reads_spark_ciphertexts_and_authenticates_gcm() {
    let ctx = SQLContext::new();
    assert_true(&ctx, &[
        "CAST(aes_decrypt(unhex('83F16B2AA704794132802D248E6BFD4E380078182D1544813898AC97E709B28A94'), '0000111122223333') AS STRING) = 'Spark'",
        "CAST(aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '1234567890abcdef', 'ECB', 'PKCS') AS STRING) = 'Spark SQL'",
        "CAST(aes_decrypt(unbase64('2NYmDCjgXTbbxGA3/SnJEfFC/JQ7olk2VQWReIAAFKo='), '1234567890abcdef', 'CBC') AS STRING) = 'Apache Spark'",
        "CAST(aes_decrypt(aes_encrypt('hello', '0123456789abcdef'), '0123456789abcdef') AS STRING) = 'hello'",
        "CAST(aes_decrypt(aes_encrypt('hello', '0123456789abcdef', 'CBC'), '0123456789abcdef', 'CBC') AS STRING) = 'hello'",
        "aes_decrypt(NULL, '0123456789abcdef') IS NULL",
    ]).await;
    assert_error(&ctx, "aes_decrypt(aes_encrypt('hello', '0123456789abcdef', 'GCM', 'DEFAULT', '', 'correct'), '0123456789abcdef', 'GCM', 'DEFAULT', 'incorrect')", "AES decryption failed").await;
    let batches = ctx
        .sql("SELECT count(DISTINCT aes_encrypt('hello', '0123456789abcdef')) FROM (VALUES (1), (2)) AS t(id)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(2))
    );
}

#[tokio::test]
async fn aes_writes_spark_ciphertexts_and_enforces_gcm_aad() {
    let ctx = SQLContext::new();
    assert_true(&ctx, &[
        "base64(aes_encrypt('Spark', 'abcdefghijklmnop12345678', 'GCM', 'DEFAULT', X'000000000000000000000000', 'metadata')) = 'AAAAAAAAAAAAAAAA82eY254x9qReJYlIexpiY3iqRdMp'",
        "CAST(aes_decrypt(unbase64('AAAAAAAAAAAAAAAA82eY254x9qReJYlIexpiY3iqRdMp'), 'abcdefghijklmnop12345678', 'GCM', 'DEFAULT', 'metadata') AS STRING) = 'Spark'",
        "base64(aes_encrypt('Spark', 'abcdefghijklmnop12345678ABCDEFGH', 'CBC', 'DEFAULT', X'00000000000000000000000000000000')) = 'AAAAAAAAAAAAAAAAAAAAAPSd4mWyMZ5mhvjiAPQJnfg='",
        "base64(aes_encrypt('Spark SQL', '1234567890abcdef', 'ECB', 'PKCS')) = '3lmwu+Mw0H3fi5NDvcu9lg=='",
    ]).await;
    assert_error(
        &ctx,
        "aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '1234567890abcdef', 'ECB', 'PKCS', 'metadata')",
        "AES additional authenticated data requires GCM",
    )
    .await;
}

#[tokio::test]
async fn aes_uses_each_rows_values_with_scalar_parameters() {
    let ctx = SQLContext::new();
    let batches = ctx
        .sql(
            "SELECT count(*) FROM (
                SELECT payload, CAST(aes_decrypt(
                    aes_encrypt(payload, key, 'GCM', 'DEFAULT', '', 'metadata'),
                    key, 'GCM', 'DEFAULT', 'metadata'
                ) AS STRING) AS plaintext
                FROM (VALUES ('first', '0123456789abcdef'),
                             ('second', 'abcdefghijklmnop12345678'),
                             (NULL, 'unused')) AS t(payload, key)
            ) AS decoded_rows WHERE payload IS NOT DISTINCT FROM plaintext",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(3))
    );
}

#[tokio::test]
async fn aes_uses_wide_offsets_in_output_batches() {
    use datafusion::arrow::datatypes::DataType;

    let ctx = SQLContext::new();
    let batches = ctx
        .sql(
            "SELECT aes_encrypt('hello', '0123456789abcdef'),
                    aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '1234567890abcdef', 'ECB', 'PKCS')
             FROM (VALUES (1), (2)) AS t(id)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        2
    );
    for batch in &batches {
        for column in batch.columns() {
            assert_eq!(column.data_type(), &DataType::LargeBinary);
        }
    }
}

#[tokio::test]
async fn aes_requires_binary_or_string_parameters() {
    let ctx = SQLContext::new();
    for (expression, argument) in [
        ("aes_encrypt(42, '0123456789abcdef')", 1),
        ("aes_encrypt('hello', 42)", 2),
        (
            "aes_encrypt('hello', '0123456789abcdef', 'GCM', 'DEFAULT', 42)",
            5,
        ),
        (
            "aes_encrypt('hello', '0123456789abcdef', 'GCM', 'DEFAULT', '', 42)",
            6,
        ),
        (
            "aes_decrypt(X'00', '0123456789abcdef', 'GCM', 'DEFAULT', 42)",
            5,
        ),
    ] {
        assert_error(
            &ctx,
            expression,
            &format!("argument {argument} requires binary or string input"),
        )
        .await;
    }

    assert_true(&ctx, &[
        "hex(aes_decrypt(aes_encrypt(arrow_cast(X'00FF', 'FixedSizeBinary(2)'), '0123456789abcdef'), '0123456789abcdef')) = '00FF'",
        "hex(aes_decrypt(aes_encrypt(arrow_cast(X'00FF', 'BinaryView'), '0123456789abcdef'), '0123456789abcdef')) = '00FF'",
    ]).await;
}

#[tokio::test]
async fn binary_encoding_preserves_non_utf8_bytes_across_arrow_types() {
    let ctx = SQLContext::new();
    assert_true(&ctx, &[
        "sha2(decode('00ff', 'hex'), CAST(256 AS INT)) = sha2(decode('00ff', 'hex'), 256)",
        "to_base64(arrow_cast(decode('00ff', 'hex'), 'LargeBinary')) = 'AP8='",
        "to_base64(arrow_cast(decode('00ff', 'hex'), 'BinaryView')) = 'AP8='",
        "to_base64(arrow_cast(decode('00ff', 'hex'), 'FixedSizeBinary(2)')) = 'AP8='",
        "sha2(arrow_cast(decode('00ff', 'hex'), 'LargeBinary'), 256) = sha2(decode('00ff', 'hex'), 256)",
        "sha2(arrow_cast(decode('00ff', 'hex'), 'BinaryView'), 256) = sha2(decode('00ff', 'hex'), 256)",
    ]).await;
}

#[tokio::test]
async fn hex_preserves_binary_view_bytes_and_nulls() {
    use datafusion::arrow::datatypes::DataType;

    let ctx = SQLContext::new();
    assert_true(
        &ctx,
        &["hex(arrow_cast(decode('00ff', 'hex'), 'BinaryView')) = '00FF'"],
    )
    .await;
    assert_dictionary_binary_encoding(&ctx, DataType::BinaryView, "hex(bytes)", "00FF").await;
}

#[tokio::test]
async fn sha2_preserves_fixed_size_binary_bytes_and_nulls() {
    use datafusion::arrow::datatypes::DataType;

    let ctx = SQLContext::new();
    let expected = "06eb7d6a69ee19e5fbdf749018d3d2abfa04bcbd1365db312eb86dc7169389b8";
    assert_true(
        &ctx,
        &[&format!(
            "sha2(arrow_cast(decode('00ff', 'hex'), 'FixedSizeBinary(2)'), 256) = '{expected}'"
        )],
    )
    .await;
    assert_dictionary_binary_encoding(
        &ctx,
        DataType::FixedSizeBinary(2),
        "sha2(bytes, 256)",
        expected,
    )
    .await;
}

async fn assert_dictionary_binary_encoding(
    ctx: &SQLContext,
    data_type: datafusion::arrow::datatypes::DataType,
    expression: &str,
    expected: &str,
) {
    use datafusion::arrow::array::{
        Array, ArrayRef, BinaryArray, DictionaryArray, Int8Array, RecordBatch,
    };
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};
    use std::sync::Arc;

    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&[0_u8, 255][..]), None]));
    let values = cast(&bytes, &data_type).unwrap();
    let encoded =
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![Some(0), Some(1), None]), values)
            .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "bytes",
        encoded.data_type().clone(),
        true,
    )]));
    ctx.ctx()
        .register_batch(
            "encoded_bytes",
            RecordBatch::try_new(schema, vec![Arc::new(encoded)]).unwrap(),
        )
        .unwrap();
    let batches = ctx
        .sql(&format!("SELECT {expression} FROM encoded_bytes"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Utf8(Some(expected.into()))
    );
    for row in [1, 2] {
        assert_eq!(
            ScalarValue::try_from_array(batch.column(0), row).unwrap(),
            ScalarValue::Utf8(None)
        );
    }
}

#[tokio::test]
async fn binary_encoding_preserves_dictionary_bytes_and_value_nulls() {
    use datafusion::arrow::array::{Array, BinaryArray, DictionaryArray, Int8Array, RecordBatch};
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};
    use std::sync::Arc;
    let ctx = SQLContext::new();
    let values = Arc::new(BinaryArray::from(vec![Some(&[0_u8, 255][..]), None]));
    let encoded =
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![Some(0), Some(1), None]), values)
            .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "bytes",
        encoded.data_type().clone(),
        true,
    )]));
    ctx.ctx()
        .register_batch(
            "encoded_bytes",
            RecordBatch::try_new(schema, vec![Arc::new(encoded)]).unwrap(),
        )
        .unwrap();
    let batches = ctx.sql("SELECT to_base64(bytes), sha2(bytes, 256), sha2(decode('00ff', 'hex'), 256) FROM encoded_bytes")
        .await.unwrap().collect().await.unwrap();
    let batch = &batches[0];
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Utf8(Some("AP8=".into()))
    );
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).unwrap(),
        ScalarValue::try_from_array(batch.column(2), 0).unwrap()
    );
    for row in [1, 2] {
        for column in [0, 1] {
            assert_eq!(
                ScalarValue::try_from_array(batch.column(column), row).unwrap(),
                ScalarValue::Utf8(None)
            );
        }
    }
}

#[tokio::test]
async fn spatial_functions_use_geometry_not_its_envelope() {
    let ctx = SQLContext::new();
    assert_true(&ctx, &[
        "st_contains(st_geomfromtext('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 3,3 3,3 1,1 1))'), st_point(0.5, 0.5))",
        "NOT st_contains(st_geomfromtext('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 3,3 3,3 1,1 1))'), st_point(2, 2))",
        "NOT st_contains(st_geomfromtext('POLYGON((0 0,4 0,4 4,0 4,0 0))'), st_point(0, 2))",
        "replace(st_astext(st_point(1, 2)), ' (', '(') = 'POINT(1 2)'",
        "st_contains(st_geomfromtext('POINT EMPTY'), st_point(1, 2)) = FALSE",
        "st_contains(st_geomfromtext('GEOMETRYCOLLECTION(POINT EMPTY, POINT(1 2))'), st_point(1, 2))",
        "st_astext(st_point(NULL, 2)) IS NULL",
    ]).await;
    assert_error(&ctx, "st_geomfromtext('bad_wkt')", "Invalid WKT").await;
    for expression in [
        "st_geomfromtext('POINT(1 2), POINT(3 4)')",
        "st_geomfromtext('POINT(1 2)junk')",
        "st_geomfromtext('POINT EMPTY POINT EMPTY')",
        "st_astext(unhex('0101000000000000000000f03f000000000000004000'))",
    ] {
        assert_error(&ctx, expression, "trailing input").await;
    }
    let nested = format!(
        "{}POINT(1 2){}",
        "GEOMETRYCOLLECTION(".repeat(128),
        ")".repeat(128)
    );
    assert_true(
        &ctx,
        &[&format!(
            "st_astext(st_geomfromtext('{nested}')) LIKE '%POINT%1 2%'"
        )],
    )
    .await;
    assert_error(
        &ctx,
        &format!("st_geomfromtext('GEOMETRYCOLLECTION({nested})')"),
        "nesting depth",
    )
    .await;
}

#[tokio::test]
async fn spatial_wkt_round_trips_empty_members() {
    let ctx = SQLContext::new();
    for text in [
        "MULTIPOINT(EMPTY,(1 2))",
        "MULTILINESTRING(EMPTY,(0 0,4 4))",
        "MULTIPOLYGON(EMPTY,((0 0,4 0,4 4,0 0)))",
        "GEOMETRYCOLLECTION(MULTIPOINT(EMPTY,(1 2)),MULTIPOLYGON(EMPTY))",
        "MULTIPOINT Z (EMPTY,(1 2 3))",
    ] {
        let wkb = format!("st_geomfromtext('{text}')");
        let formatted = format!("st_astext({wkb})");
        assert_true(
            &ctx,
            &[
                &format!("{formatted} LIKE '%EMPTY%'"),
                &format!("st_geomfromtext({formatted}) = {wkb}"),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn spatial_contains_rejects_embedded_srids() {
    let ctx = SQLContext::new();
    let point_4326 = "0101000020E6100000000000000000F03F0000000000000040";
    let point_3857 = "0101000020110F0000000000000000F03F0000000000000040";
    let collection = "0107000000010000000020000001000010E63FF00000000000004000000000000000";
    for expression in [
        format!("st_contains(unhex('{point_4326}'), unhex('{point_3857}'))"),
        format!("st_contains(st_point(1, 2), unhex('{collection}'))"),
    ] {
        assert_error(&ctx, &expression, "embedded SRID").await;
    }
}

#[tokio::test]
async fn spatial_functions_accept_mixed_wkb_member_byte_order() {
    use wkb::writer::{write_geometry, WriteOptions};
    use wkb::Endianness;

    let ctx = SQLContext::new();
    for (kind, part, expected) in [
        (4u32, "POINT(1 2)", "MULTIPOINT((1 2))"),
        (5, "LINESTRING(0 2,4 2)", "MULTILINESTRING((0 2,4 2))"),
        (
            6,
            "POLYGON((0 0,4 0,4 4,0 4,0 0))",
            "MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)))",
        ),
    ] {
        let mut bytes = vec![1];
        bytes.extend_from_slice(&kind.to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        write_geometry(
            &mut bytes,
            &part.parse::<wkt::Wkt<f64>>().unwrap(),
            &WriteOptions {
                endianness: Endianness::BigEndian,
            },
        )
        .unwrap();

        let hex = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_true(
            &ctx,
            &[
                &format!("st_contains(unhex('{hex}'), st_point(1,2))"),
                &format!(
                    "st_geomfromtext(st_astext(unhex('{hex}'))) = st_geomfromtext('{expected}')"
                ),
            ],
        )
        .await;

        let mut collection = vec![1, 7, 0, 0, 0, 2, 0, 0, 0];
        collection.extend_from_slice(&bytes);
        write_geometry(
            &mut collection,
            &"POINT(8 9)".parse::<wkt::Wkt<f64>>().unwrap(),
            &WriteOptions::default(),
        )
        .unwrap();
        let hex = collection
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_true(
            &ctx,
            &[&format!(
                "st_geomfromtext(st_astext(unhex('{hex}'))) = \
                 st_geomfromtext('GEOMETRYCOLLECTION({expected},POINT(8 9))')"
            )],
        )
        .await;
    }
}

#[tokio::test]
async fn spatial_functions_validate_geometry_types_and_coordinates() {
    let ctx = SQLContext::new();
    // CURVEPOLYGON EMPTY from the extended geometry type set.
    assert_error(
        &ctx,
        "st_astext(unhex('010a00000000000000'))",
        "unsupported geometry type",
    )
    .await;
    assert_error(
        &ctx,
        "st_geomfromtext('POINT(1e999 2)')",
        "coordinates must be finite",
    )
    .await;
    assert_error(
        &ctx,
        "st_contains(st_geomfromtext('POLYGON((0 0,4 0,0 4))'), st_point(1,1))",
        "rings must be closed",
    )
    .await;
    assert_error(
        &ctx,
        "st_geomfromtext('POLYGON(EMPTY,(0 0,4 0,0 4,0 0))')",
        "empty exterior ring",
    )
    .await;
}

#[tokio::test]
async fn spatial_functions_accept_arrow_wkb_storage_types() {
    let ctx = SQLContext::new();
    for storage in ["BinaryView", "LargeBinary"] {
        let wkb = format!("arrow_cast(st_point(1,2), '{storage}')");
        assert_true(
            &ctx,
            &[
                &format!("st_astext({wkb}) = st_astext(st_point(1,2))"),
                &format!("st_contains(st_point(1,2), {wkb})"),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn spatial_contains_uses_paimon_coordinate_system_rules() {
    let ctx = SQLContext::new();
    let shape = |metadata| {
        format!(
            "with_metadata(arrow_cast(st_point(1,2), 'LargeBinary'), \
             'ARROW:extension:name', 'geoarrow.wkb', 'ARROW:extension:metadata', '{metadata}')"
        )
    };
    let crs = shape(r#"{"crs":"ogc:crs84"}"#);
    assert_true(&ctx, &[&format!("st_contains({crs}, st_point(1,2))")]).await;

    for (metadata, expected) in [
        (r#"{"crs":"EPSG:3857"}"#, "matching coordinate systems"),
        (
            r#"{"crs":"OGC:CRS84","edges":"spherical"}"#,
            "requires planar geometry",
        ),
        (
            r#"{"crs":123,"edges":"spherical"}"#,
            "Invalid geoarrow.wkb CRS",
        ),
    ] {
        let geometry = shape(metadata);
        assert_error(
            &ctx,
            &format!("st_contains({geometry}, st_point(1,2))"),
            expected,
        )
        .await;
    }
}

#[tokio::test]
async fn spatial_contains_preserves_geometry_metadata_in_filters() {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::BinaryArray;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    let ctx = SQLContext::new();
    let mut point = Vec::new();
    wkb::writer::write_geometry(
        &mut point,
        &"POINT(1 2)".parse::<wkt::Wkt<f64>>().unwrap(),
        &wkb::writer::WriteOptions::default(),
    )
    .unwrap();
    for (table, metadata, expected) in [
        (
            "projected",
            r#"{"crs":"EPSG:3857"}"#,
            "matching coordinate systems",
        ),
        (
            "spherical",
            r#"{"crs":"OGC:CRS84","edges":"spherical"}"#,
            "requires planar geometry",
        ),
    ] {
        let field = Field::new("g", DataType::Binary, false).with_metadata(HashMap::from([
            ("ARROW:extension:name".into(), "geoarrow.wkb".into()),
            ("ARROW:extension:metadata".into(), metadata.into()),
        ]));
        let schema = Arc::new(Schema::new(vec![field]));
        let geometries = Arc::new(BinaryArray::from_iter_values([point.as_slice()]));
        ctx.ctx()
            .register_batch(
                table,
                RecordBatch::try_new(schema, vec![geometries]).unwrap(),
            )
            .unwrap();
        assert_error(
            &ctx,
            &format!("(SELECT count(*) FROM {table} WHERE st_contains(g, st_point(1,2)) IS TRUE)"),
            expected,
        )
        .await;
    }
}

#[tokio::test]
async fn spatial_contains_reuses_large_scalar_geometry() {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::record_batch::RecordBatch;

    let ctx = SQLContext::new();
    let rows = Arc::new(Int64Array::from_iter_values(0..8192)) as ArrayRef;
    ctx.ctx()
        .register_batch(
            "locations",
            RecordBatch::try_from_iter([("x", rows)]).unwrap(),
        )
        .unwrap();
    let coordinates = (0..16384)
        .map(|x| format!("{x} 0"))
        .collect::<Vec<_>>()
        .join(",");
    let line = format!("st_geomfromtext('LINESTRING({coordinates})')");
    // Points are inside the line, off the line, or null. Reversing the
    // arguments changes the result for the point in the line's interior.
    let sql = format!(
        "WITH points AS (SELECT st_point(x, CASE x WHEN 1 THEN 0 WHEN 2 THEN NULL ELSE 1 END) AS p FROM locations)
         SELECT count(*) FROM points WHERE st_contains({line}, p) AND NOT st_contains(p, {line})"
    );
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(1)),
    );
}

#[tokio::test]
async fn date_and_timestamp_aliases_follow_session_timezone_and_epoch_units() {
    let ctx = SQLContext::new();
    for timezone in ["+00:00", "Asia/Shanghai"] {
        ctx.sql(&format!("SET TIME ZONE = '{timezone}'"))
            .await
            .unwrap();
        assert_true(
            &ctx,
            &[
                "curdate() = current_date()",
                "timestamp_millis(1000) = to_timestamp_millis(1000)",
                "to_timestamp_ltz('2024-01-01 00:00:00') = to_timestamp('2024-01-01 00:00:00')",
                "to_timestamp_ltz(NULL) IS NULL",
            ],
        )
        .await;
        let batches = ctx
            .sql("SELECT to_timestamp_ltz('2024-01-01 00:00:00'), to_timestamp('2024-01-01 00:00:00')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        for column in batches[0].columns() {
            assert_eq!(
                ScalarValue::try_from_array(column, 0).unwrap(),
                ScalarValue::TimestampNanosecond(
                    Some(if timezone == "+00:00" {
                        1704067200000000000
                    } else {
                        1704038400000000000
                    }),
                    Some(timezone.into())
                )
            );
        }
    }
}
