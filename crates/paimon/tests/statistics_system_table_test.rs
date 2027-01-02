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

mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::DataType as ArrowType;
use common::incremental_helpers::memory_table;
use paimon::spec::{
    CommitKind, DataType, Datum, IntType, PredicateBuilder, Schema, Snapshot, TableSchema,
    VarCharType,
};
use paimon::table::{SystemRead, Table};
use paimon::Result;

fn table() -> Table {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("tag", DataType::VarChar(VarCharType::string_type()))
        .build()
        .unwrap();
    memory_table("memory:/stats", TableSchema::new(0, &schema)).1
}

fn snapshot(id: i64, file: Option<&str>) -> Snapshot {
    Snapshot::builder()
        .version(3)
        .id(id)
        .schema_id(1)
        .base_manifest_list("base".into())
        .delta_manifest_list("delta".into())
        .commit_user("test".into())
        .commit_identifier(id)
        .commit_kind(CommitKind::APPEND)
        .time_millis(1000)
        .statistics(file.map(str::to_owned))
        .build()
}

#[tokio::test]
async fn statistics_follow_the_selected_snapshot_and_report_the_analyzed_ids() -> Result<()> {
    let table = table();
    let mut read = table.new_system_read("statistics")?;
    let fields = SystemRead::declared_fields("statistics")?;
    assert_eq!(fields, read.read_type());
    let expected = [
        ("snapshot_id", ArrowType::Int64, false),
        ("schema_id", ArrowType::Int64, false),
        ("mergedRecordCount", ArrowType::Int64, true),
        ("mergedRecordSize", ArrowType::Int64, true),
        ("colstat", ArrowType::Utf8, true),
    ];
    assert_eq!(fields.len(), expected.len());
    for (i, (name, ty, nullable)) in expected.into_iter().enumerate() {
        assert_eq!((fields[i].id(), fields[i].name()), (i as i32, name));
        assert_eq!(read.schema().field(i).data_type(), &ty);
        assert_eq!(read.schema().field(i).is_nullable(), nullable);
    }
    let empty = read.read().await?;
    assert_eq!(empty.schema(), read.schema());
    assert_eq!(empty.num_rows(), 0);

    // An ANALYZE commit and later snapshots can reference statistics for an older snapshot.
    let analyzed = snapshot(2, Some("stats-1"));
    let manager = table.snapshot_manager();
    manager.commit_snapshot(&analyzed).await?;
    let json = br#"{
        "snapshotId":1, "schemaId":0, "mergedRecordCount":10, "mergedRecordSize":1000,
        "colStats":{
            "tag":{"colId":1,"distinctCount":1,"nullCount":0},
            "id":{"colId":0,"distinctCount":2,"min":"3","max":"9","nullCount":1,"avgLen":4,"maxLen":4}
        }
    }"#;
    table
        .file_io()
        .new_output("memory:/stats/statistics/stats-1")?
        .write(json.as_slice().into())
        .await?;
    let batch = read.read().await?;
    assert_eq!(batch.num_rows(), 1);
    for (i, value) in [1, 0, 10, 1000].into_iter().enumerate() {
        assert_eq!(batch.column(i).as_primitive::<Int64Type>().value(0), value);
    }
    // Java 2.1 JsonSerdeUtil.toJson(statistics.colStats()).
    assert_eq!(
        batch.column(4).as_string::<i32>().value(0),
        r#"{
  "tag" : {
    "colId" : 1,
    "distinctCount" : 1,
    "nullCount" : 0
  },
  "id" : {
    "colId" : 0,
    "distinctCount" : 2,
    "min" : "3",
    "max" : "9",
    "nullCount" : 1,
    "avgLen" : 4,
    "maxLen" : 4
  }
}"#
    );

    manager.commit_snapshot(&snapshot(3, None)).await?;
    assert_eq!(read.read().await?.num_rows(), 0);
    read.with_snapshot(Some(&analyzed));
    let predicates = PredicateBuilder::new(read.full_row_type().fields());
    read.with_filter(predicates.equal("mergedRecordCount", Datum::Long(10))?)?;
    read.with_projection(&["mergedRecordSize", "snapshot_id"])?;
    let batch = read.read().await?;
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), 1000);
    assert_eq!(batch.column(1).as_primitive::<Int64Type>().value(0), 1);
    read.with_projection(&[])?;
    assert_eq!(read.read().await?.num_rows(), 1);
    read.with_filter(predicates.equal("snapshot_id", Datum::Long(2))?)?;
    assert_eq!(read.read().await?.num_rows(), 0);
    Ok(())
}

#[tokio::test]
async fn statistics_distinguish_missing_references_from_unreadable_files() -> Result<()> {
    let table = table();
    let mut read = table.new_system_read("statistics")?;
    let selected = snapshot(1, Some("bad"));
    table.snapshot_manager().commit_snapshot(&selected).await?;
    assert_eq!(read.with_snapshot(None).read().await?.num_rows(), 0);
    read.with_snapshot(Some(&selected));
    assert!(read.read().await.is_err());
    for data in ["not JSON", r#"{"snapshotId":1,"schemaId":0,"colStats":{}}"#] {
        table
            .file_io()
            .new_output("memory:/stats/statistics/bad")?
            .write(data.as_bytes().into())
            .await?;
        assert!(matches!(
            read.read().await,
            Err(paimon::Error::DataInvalid { .. })
        ));
    }
    Ok(())
}
