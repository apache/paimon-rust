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

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use paimon_datafusion::SQLContext;

async fn value(ctx: &SQLContext, sql: &str) -> ScalarValue {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    ScalarValue::try_from_array(batches[0].column(0), 0).unwrap()
}

#[tokio::test]
async fn json_extraction_distinguishes_scalars_fragments_and_nulls() {
    let ctx = SQLContext::new();
    for (expression, expected) in [
        (
            "json_value('{\"a\":[1,\"hello\",true,null]}', '$.a[1]')",
            Some("hello"),
        ),
        ("json_extract_scalar('{\"a\":42}', '$.a')", Some("42")),
        ("json_value('true', '$')", Some("true")),
        ("json_value('{\"a\":[1]}', '$.a')", None),
        ("get_json_object('{\"a\":[1,2]}', '$.a')", Some("[1,2]")),
        ("get_json_string('{\"a\":\"text\"}', '$.a')", Some("text")),
        ("json_extract_string('{\"a\":false}', '$.a')", Some("false")),
        ("json_get_str('{\"a\":\"text\"}', '$.a')", Some("text")),
        ("json_extract('{\"a\":\"text\"}', '$.a')", Some("\"text\"")),
        ("json_extract('{\"a\":null}', '$.a')", Some("null")),
        ("json_extract('{}', '$.missing')", None),
        ("json_value('{\"a\":null}', '$.a')", None),
        ("get_json_object('{\"a\":1}', '$.missing')", None),
        ("json_value('invalid', '$')", None),
        ("get_json_object('{}', 'not_a_path')", None),
        ("json_value(NULL, '$')", None),
        ("get_json_object('{}', NULL)", None),
        (
            "json_value('{\"a.b\":[\"你好\"]}', '$[''a.b''][0]')",
            Some("你好"),
        ),
    ] {
        assert_eq!(
            value(&ctx, &format!("SELECT {expression}")).await,
            ScalarValue::Utf8(expected.map(str::to_string)),
            "{expression}"
        );
    }
}

#[tokio::test]
async fn json_object_keys_distinguishes_empty_and_missing_objects() {
    let ctx = SQLContext::new();
    for (sql, expected) in [
        (
            "SELECT to_json(json_keys('{\"a\":1,\"b\":2}'))",
            Some("[\"a\",\"b\"]"),
        ),
        (
            "SELECT to_json(json_keys('{\"a\":{\"b\":2}}', '$.a'))",
            Some("[\"b\"]"),
        ),
        ("SELECT to_json(json_object_keys('{}'))", Some("[]")),
        ("SELECT to_json(json_keys('[]'))", None),
        ("SELECT to_json(json_keys('{\"a\":1}', '$.missing'))", None),
    ] {
        assert_eq!(
            value(&ctx, sql).await,
            ScalarValue::Utf8(expected.map(String::from))
        );
    }
}

#[tokio::test]
async fn from_json_decodes_typed_arrays_without_poisoning_other_rows() {
    let ctx = SQLContext::new();
    let rows = ctx.sql(
        r#"SELECT id, to_json(from_json(body, 'ARRAY<STRUCT<name:STRING, score:INT>>')) AS parsed
           FROM (VALUES (0, '[{"name":"a","score":3}]'), (1, 'invalid'),
           (2, '[{"name":"\uD800","score":2}]'), (3, '[{"name":"\uDC00","score":3}]'),
           (4, '[{"name":"\uD83D\uDE00","score":4}]'),
           (5, '[{"name":"b","score":"invalid"}]')) AS rows(id, body) ORDER BY id"#
    ).await.unwrap().collect().await.unwrap();
    let values = rows
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(|row| ScalarValue::try_from_array(batch.column(1), row).unwrap())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        vec![
            ScalarValue::Utf8(Some("[{\"name\":\"a\",\"score\":3}]".to_string())),
            ScalarValue::Utf8(None),
            ScalarValue::Utf8(None),
            ScalarValue::Utf8(None),
            ScalarValue::Utf8(Some("[{\"name\":\"😀\",\"score\":4}]".to_string())),
            ScalarValue::Utf8(Some("[{\"name\":\"b\",\"score\":null}]".to_string())),
        ]
    );
}

#[tokio::test]
async fn from_json_accepts_spark_and_legacy_map_types() {
    let ctx = SQLContext::new();
    for (body, schema) in [
        (r#"{"a":1}"#, "MAP(STRING, INT)"),
        (r#"{"a":1}"#, "MAP<STRING, INT>"),
        (
            r#"{"a":[{"scores":{"math":1}}]}"#,
            "MAP<STRING, ARRAY<STRUCT<scores: MAP<STRING, INT>>>>",
        ),
        (r#"{"scores":{"math":1}}"#, "scores MAP<STRING, INT>"),
    ] {
        let sql = format!("SELECT to_json(from_json('{body}', '{schema}'))");
        assert_eq!(
            value(&ctx, &sql).await,
            ScalarValue::Utf8(Some(body.into()))
        );
    }
}

#[tokio::test]
async fn from_json_isolates_rows_with_invalid_map_keys() {
    let ctx = SQLContext::new();
    let batches = ctx
        .sql(
            r#"SELECT to_json(from_json(body, 'MAP(INT, INT)'))
           FROM (VALUES (0, '{"1":4}'), (1, '{"oops":5}'), (2, '{"2":6}')) AS rows(id, body)
           ORDER BY id"#,
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let values = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(|row| ScalarValue::try_from_array(batch.column(0), row).unwrap())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            ScalarValue::Utf8(Some(r#"{"1":4}"#.into())),
            ScalarValue::Utf8(None),
            ScalarValue::Utf8(Some(r#"{"2":6}"#.into())),
        ],
    );
}

#[tokio::test]
async fn from_json_round_trips_binary_values() {
    let ctx = SQLContext::new();
    for (sql, expected) in [
        (
            "SELECT to_json(from_json(to_json(named_struct('payload', [unhex('0061ff'), unhex('616263')])), 'STRUCT<payload:ARRAY<BINARY>>'))",
            r#"{"payload":["AGH/","YWJj"]}"#,
        ),
        (
            r#"SELECT CAST(from_json('{"z":"Yg==","a":"YQ=="}', 'MAP<STRING,BINARY>') AS STRING)"#,
            "{z -> b, a -> a}",
        ),
        (
            r#"SELECT to_json(from_json('{"payload":["not base64!","YWJj"]}', 'STRUCT<payload:ARRAY<BINARY>>'))"#,
            r#"{"payload":[null,"YWJj"]}"#,
        ),
    ] {
        assert_eq!(
            value(&ctx, sql).await.try_as_str().flatten(),
            Some(expected),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn from_json_decodes_zoned_timestamps_using_session_zone_and_epoch_seconds() {
    let ctx = SQLContext::new();
    ctx.sql("SET datafusion.execution.time_zone = 'Asia/Shanghai'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for (timestamp, expected) in [
        (r#""1970-01-01T08:00:01""#, Some(1000)),
        (r#""1970-01-01T00:00:01Z""#, Some(1000)),
        (r#""1970-01-01T08:00:01+08:00""#, Some(1000)),
        ("1", Some(1000)),
        ("1.5", None),
    ] {
        let sql = format!(
            r#"SELECT get_field(from_json('{{"ts":{timestamp}}}', 'STRUCT<ts:TIMESTAMP WITH TIME ZONE>'), 'ts')"#
        );
        assert_eq!(
            value(&ctx, &sql).await,
            ScalarValue::TimestampMillisecond(expected, Some("UTC".into())),
            "{sql}"
        );
    }
    assert_eq!(
        value(
            &ctx,
            r#"SELECT CAST(from_json('{"ts":[1,"1970-01-01T00:00:01Z"]}', 'MAP<STRING,ARRAY<TIMESTAMP(6) WITH TIME ZONE>>') AS STRING)"#
        )
        .await
        .try_as_str()
        .flatten(),
        Some("{ts -> [1970-01-01 08:00:01, 1970-01-01 08:00:01]}"),
    );
}

#[tokio::test]
async fn map_string_cast_formats_nested_binary_and_timestamps() {
    let ctx = SQLContext::new();
    ctx.sql("SET datafusion.execution.time_zone = 'Asia/Shanghai'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for (expr, expected) in [
        ("MAP([unhex('61')], ['b'])", "{a -> b}"),
        (
            "MAP(['a'], [[unhex('6162'), CAST(NULL AS BINARY)]])",
            "{a -> [ab, null]}",
        ),
        (
            "MAP(['k'], [TIMESTAMP '2024-01-01 00:00:00.120'])",
            "{k -> 2024-01-01 00:00:00.12}",
        ),
        (
            "MAP(['k'], [TIMESTAMPTZ '2024-01-01 00:00:00.120+00'])",
            "{k -> 2024-01-01 08:00:00.12}",
        ),
        ("MAP(['k'], [CAST('Infinity' AS FLOAT)])", "{k -> Infinity}"),
    ] {
        let sql = format!("SELECT CAST({expr} AS STRING)");
        assert_eq!(
            value(&ctx, &sql).await.try_as_str().flatten(),
            Some(expected),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn json_validation_and_format_preserve_json_types() {
    let ctx = SQLContext::new();
    for (input, expected) in [
        ("'null'", Some(true)),
        ("'{}'", Some(true)),
        ("'1 trailing'", Some(false)),
        ("''", Some(false)),
        ("NULL", None),
    ] {
        assert_eq!(
            value(&ctx, &format!("SELECT json_valid({input})")).await,
            ScalarValue::Boolean(expected)
        );
    }
    for (input, expected) in [
        ("' [1, 2] '", Some("[1,2]")),
        ("'\"text\"'", Some("\"text\"")),
        ("'null'", Some("null")),
        ("parse_json('{\"a\":1}')", Some("{\"a\":1}")),
        ("parse_json('null')", Some("null")),
        ("try_parse_json('bad')", None),
        ("NULL", None),
    ] {
        assert_eq!(
            value(&ctx, &format!("SELECT json_format({input})")).await,
            ScalarValue::Utf8(expected.map(str::to_string))
        );
    }
    let error = ctx.sql("SELECT json_format('invalid')").await;
    let message = match error {
        Err(e) => e.to_string(),
        Ok(df) => df.collect().await.unwrap_err().to_string(),
    };
    assert!(message.contains("Invalid JSON"), "{message}");
    assert!(ctx.sql("SELECT json_format(42)").await.is_err());
    assert!(ctx
        .sql("SELECT json_format(decode('7b7d', 'hex'))")
        .await
        .is_err());
    assert!(ctx.sql("SELECT json_format(named_struct('value', decode('00', 'hex'), 'metadata', decode('00', 'hex')))").await.is_err());
}

#[tokio::test]
async fn json_functions_evaluate_string_arrays_and_dynamic_paths() {
    let ctx = SQLContext::new();
    let docs = [
        Some("{\"a\":1,\"b\":2}"),
        Some("{\"a\":3,\"b\":4}"),
        None,
        Some("bad"),
    ];
    for array in [
        Arc::new(StringArray::from(docs.to_vec())) as ArrayRef,
        Arc::new(LargeStringArray::from(docs.to_vec())),
        Arc::new(StringViewArray::from(docs.to_vec())),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc", array.data_type().clone(), true),
            Field::new("path", DataType::Utf8, true),
        ]));
        let paths = Arc::new(StringArray::from(vec!["$.a", "$.b", "$", "$"]));
        ctx.ctx()
            .register_batch(
                "json_inputs",
                RecordBatch::try_new(schema, vec![array, paths]).unwrap(),
            )
            .unwrap();
        let batches = ctx
            .sql("SELECT json_value(doc, path), json_valid(doc) FROM json_inputs")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let result = &batches[0];
        for (row, expected) in [Some("1"), Some("4"), None, None].into_iter().enumerate() {
            assert_eq!(
                ScalarValue::try_from_array(result.column(0), row).unwrap(),
                ScalarValue::Utf8(expected.map(str::to_string))
            );
        }
        assert_eq!(
            ScalarValue::try_from_array(result.column(1), 3).unwrap(),
            ScalarValue::Boolean(Some(false))
        );
        ctx.ctx().deregister_table("json_inputs").unwrap();
    }
}

#[tokio::test]
async fn json_format_accepts_dictionary_encoded_text() {
    use datafusion::arrow::array::{Array, DictionaryArray, Int8Array};
    use datafusion::arrow::datatypes::Int8Type;
    let ctx = SQLContext::new();
    let array = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0), Some(1), None]),
        Arc::new(StringArray::from(vec!["{\"a\":1}", "[2,3]"])),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "doc",
        array.data_type().clone(),
        true,
    )]));
    ctx.ctx()
        .register_batch(
            "dictionary_json",
            RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap(),
        )
        .unwrap();
    let batches = ctx
        .sql(
            "SELECT json_format(doc), json_value(doc, '$.a'), json_valid(doc) FROM dictionary_json",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for (row, expected) in [Some("{\"a\":1}"), Some("[2,3]"), None]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), row).unwrap(),
            ScalarValue::Utf8(expected.map(str::to_string))
        );
    }
}
