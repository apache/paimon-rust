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

use super::*;
use crate::spec::{DataType, IntType};
use crate::{CatalogFactory, FileSystemCatalog};
use arrow_array::{Int32Array, RecordBatch};
use futures::TryStreamExt;

fn options(path: &str) -> Options {
    let mut options = Options::new();
    options.set("metastore", "hive");
    options.set("uri", "thrift://localhost:9083, thrift://localhost:9084");
    options.set("warehouse", path);
    options
}

#[tokio::test]
async fn factory_and_read_only_ddl() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(dir.path().to_str().unwrap());
    let catalog = CatalogFactory::create(opts.clone()).await?;
    assert!(catalog.as_any().unwrap().is::<HiveCatalog>());
    assert!(matches!(
        catalog.drop_table(&Identifier::new("db", "t"), true).await,
        Err(Error::Unsupported { .. })
    ));
    for (key, value) in [
        ("uri", "thrift://localhost:0"),
        ("uri", "http://localhost"),
        ("warehouse", " "),
    ] {
        let mut invalid = opts.clone();
        invalid.set(key, value);
        assert!(matches!(
            HiveCatalog::new(invalid),
            Err(Error::ConfigInvalid { .. })
        ));
    }
    for key in ["scan.primary-branch", "scan.fallback-branch"] {
        let mut invalid = opts.clone();
        invalid.set(key, "dev");
        assert!(matches!(
            HiveCatalog::new(invalid),
            Err(Error::Unsupported { .. })
        ));
    }
    opts.remove("uri");
    assert!(HiveCatalog::new(opts).is_err());
    Ok(())
}

#[tokio::test]
async fn registered_table_reads_paimon_files_without_allowing_mutations() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(dir.path().to_str().unwrap());
    let fs = FileSystemCatalog::new(opts.clone())?;
    let id = Identifier::new("db", "t");
    fs.create_database("db", false, HashMap::new()).await?;
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .option("file.format", "parquet")
        .build()?;
    fs.create_table(&id, schema, false).await?;
    let table = fs.get_table(&id).await?;
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int32Array::from(vec![7, 7])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let writer = table.new_write_builder();
    let mut write = writer.new_write()?;
    write.write_arrow_batch(&batch).await?;
    writer
        .new_commit()
        .commit(write.prepare_commit().await?)
        .await?;
    fs.create_branch(&id, "dev", None).await?;

    let hive = HiveCatalog::new(opts.clone())?;
    let mut hms = HiveTable::builder("db", "t").build();
    hms.sd.input_format = "org.apache.paimon.hive.mapred.PaimonInputFormat".into();
    assert!(matches!(
        hive.open_table(&id, hms.clone()).await,
        Err(Error::TableNotExist { .. })
    ));
    hms.sd.output_format = "org.apache.paimon.hive.mapred.PaimonOutputFormat".into();
    let view = hive.open_table(&id, hms.clone()).await?;
    assert_eq!(view.location(), table.location());
    let read = view.new_read_builder();
    let plan = read.new_scan().plan().await?;
    let batches: Vec<_> = read
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].column(0), batch.column(0));

    for key in ["scan.primary-branch", "scan.fallback-branch"] {
        let configured = view.copy_with_options(HashMap::from([(key.into(), "dev".into())]));
        assert!(matches!(
            configured.new_read_builder().new_scan().plan().await,
            Err(Error::Unsupported { .. })
        ));
    }
    let path = view.schema_manager().schema_path(0);
    assert!(view.file_io().delete_file(&path).await.is_err());
    assert!(view.file_io().new_output(&path).is_err());
    assert!(view.consumer_manager().reset("test", 1).await.is_err());
    assert!(view.file_io().exists(&path).await?);

    let branch = Identifier::new("db", "t$branch_dev");
    hms.sd.location = Some(table.location().into());
    hms.parameters
        .insert("paimon_location".into(), "unused".into());
    fs.alter_table(
        &branch,
        vec![SchemaChange::set_option("test.branch".into(), "dev".into())],
        false,
    )
    .await?;
    let dev = hive.open_table(&branch, hms.clone()).await?;
    assert_eq!(dev.branch(), "dev");
    assert_eq!(dev.schema().options()["test.branch"], "dev");
    assert!(view.drop_branch("dev").await.is_err());
    assert_eq!(fs.list_branches(&id).await?, ["dev"]);

    opts.set("location-in-properties", "true");
    opts.set("local-cache.enabled", "true");
    hms.parameters
        .insert("paimon_location".into(), table.location().into());
    hms.sd.location = Some("unused".into());
    let hive = HiveCatalog::new(opts)?;
    let cached = hive.open_table(&id, hms.clone()).await?;
    assert_eq!(cached.location(), table.location());
    assert!(cached.file_io().has_local_cache());
    fs.alter_table(
        &id,
        vec![SchemaChange::set_option(
            "scan.fallback-branch".into(),
            "dev".into(),
        )],
        false,
    )
    .await?;
    assert!(matches!(
        hive.open_table(&id, hms).await,
        Err(Error::Unsupported { .. })
    ));
    Ok(())
}
