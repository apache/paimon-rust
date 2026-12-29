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

#[test]
fn table_location_preserves_root() {
    assert_eq!(table_location("/"), "/");
    assert_eq!(table_location("oss://bucket/t/"), "oss://bucket/t");
}

#[tokio::test]
async fn database_location_in_properties() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    for (enabled, uri, property, expected) in [
        ("false", true, true, "hdfs://hive/db"),
        ("true", true, true, "s3://data/db"),
        ("true", false, true, "s3://data/db"),
        ("true", true, false, "hdfs://hive/db"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut opts = options("/warehouse");
        let addr = listener.local_addr().unwrap();
        opts.set("uri", format!("thrift://{addr}"));
        opts.set("location-in-properties", enabled);
        let hive = HiveCatalog::new(opts)?;

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Binary protocol CALL header, sequence ID, and string argument.
            let mut request = [0; 34];
            stream.read_exact(&mut request).await.unwrap();
            assert_eq!(&request[8..20], b"get_database");
            assert_eq!(&request[31..33], b"db");
            let mut reply = request[..24].to_vec();
            reply[3] = 2; // REPLY

            // get_database_result.success with name (1), locationUri (3) and parameters (4).
            reply.extend_from_slice(b"\x0c\0\0\x0b\0\x01\0\0\0\x02db");
            if uri {
                reply.extend_from_slice(b"\x0b\0\x03\0\0\0\x0ehdfs://hive/db");
            }
            if property {
                reply.extend_from_slice(
                    b"\x0d\0\x04\x0b\x0b\0\0\0\x01\0\0\0\x0fpaimon_location\0\0\0\x0cs3://data/db",
                );
            }
            reply.extend_from_slice(&[0, 0]);
            stream.write_all(&reply).await.unwrap();
        });

        let db = tokio::time::timeout(std::time::Duration::from_secs(5), hive.get_database("db"))
            .await
            .unwrap()?;
        server.await.unwrap();
        assert_eq!(db.options[DB_LOCATION_PROP], expected);
        if property {
            assert_eq!(db.options["paimon_location"], "s3://data/db");
        }
    }
    Ok(())
}

#[tokio::test]
async fn factory_and_read_only_ddl() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(dir.path().to_str().unwrap());
    let catalog = CatalogFactory::create(opts.clone()).await?;
    assert!(catalog.as_any().unwrap().is::<HiveCatalog>());
    let id = Identifier::new("db", "t");
    assert!(matches!(
        catalog.drop_table(&id, true).await,
        Err(Error::Unsupported { .. })
    ));
    let partitions = vec![HashMap::from([("pt".into(), "1".into())])];
    assert!(matches!(
        catalog.drop_partitions(&id, partitions).await,
        Err(Error::Unsupported { message }) if message == "Hive catalog is read-only"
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
    opts.remove("uri");
    assert!(HiveCatalog::new(opts).is_err());
    Ok(())
}

#[tokio::test]
async fn registered_table_reads_paimon_files_and_branches() -> Result<()> {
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
    write_batch(&table, &batch).await?;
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
    assert!(!view.hive_external);
    hms.table_type = "EXTERNAL_TABLE".into();
    assert_eq!(view.location(), table.location());
    assert_batch(&view, &batch).await?;

    let branch = Identifier::new("db", "t$branch_dev");
    hms.sd.location = Some(format!("{}/", table.location()));
    let view = hive.open_table(&id, hms.clone()).await?;
    assert_eq!(
        view.snapshot_manager().snapshot_dir(),
        table.snapshot_manager().snapshot_dir()
    );
    assert_batch(&view, &batch).await?;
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
    assert!(matches!(
        hive.drop_branch(&id, "dev").await,
        Err(Error::Unsupported { .. })
    ));
    assert_eq!(fs.list_branches(&id).await?, ["dev"]);

    opts.set("location-in-properties", "true");
    opts.set("local-cache.enabled", "true");
    hms.parameters
        .insert("paimon_location".into(), format!("{}//", table.location()));
    hms.sd.location = Some("unused".into());
    let hive = HiveCatalog::new(opts)?;
    let cached = hive.open_table(&id, hms).await?;
    assert_eq!(cached.location(), table.location());
    assert!(cached.file_io().has_local_cache());
    assert!(cached.hive_external);
    assert_batch(&cached, &batch).await?;
    Ok(())
}

#[tokio::test]
async fn blob_views_require_explicit_reference_reads() -> Result<()> {
    use crate::spec::{BlobType, BlobViewStruct};
    use arrow_array::LargeBinaryArray;

    let dir = tempfile::tempdir().unwrap();
    let opts = options(dir.path().to_str().unwrap());
    let fs = FileSystemCatalog::new(opts.clone())?;
    let hive = HiveCatalog::new(opts)?;
    let id = Identifier::new("db", "views");
    fs.create_database("db", false, HashMap::new()).await?;
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("picture", DataType::Blob(BlobType::new()))
        .option("data-evolution.enabled", "true")
        .option("row-tracking.enabled", "true")
        .option("blob-view-field", "picture")
        .build()?;
    fs.create_table(&id, schema, false).await?;
    let mut hms = HiveTable::builder("db", "views").build();
    hms.sd.input_format = "org.apache.paimon.hive.mapred.PaimonInputFormat".into();
    hms.sd.output_format = "org.apache.paimon.hive.mapred.PaimonOutputFormat".into();
    assert!(matches!(
        hive.open_table(&id, hms.clone()).await,
        Err(Error::Unsupported { message }) if message.contains("blob-view.resolve.enabled=false")
    ));

    fs.alter_table(
        &id,
        vec![SchemaChange::set_option(
            "blob-view.resolve.enabled".into(),
            "false".into(),
        )],
        false,
    )
    .await?;
    let table = fs.get_table(&id).await?;
    let reference = BlobViewStruct::new(Identifier::new("db", "src"), 1, 0).serialize()?;
    let pictures = LargeBinaryArray::from(vec![Some(reference.as_slice())]);
    let batch = RecordBatch::try_new(
        crate::arrow::build_target_arrow_schema(table.schema().fields())?,
        vec![Arc::new(Int32Array::from(vec![1])), Arc::new(pictures)],
    )
    .unwrap();
    write_batch(&table, &batch).await?;
    let view = hive.open_table(&id, hms).await?;
    assert_batch(&view, &batch).await
}

async fn write_batch(table: &Table, batch: &RecordBatch) -> Result<()> {
    let writer = table.new_write_builder();
    let mut write = writer.new_write()?;
    write.write_arrow_batch(batch).await?;
    writer
        .new_commit()
        .commit(write.prepare_commit().await?)
        .await?;
    Ok(())
}

async fn assert_batch(view: &Table, batch: &RecordBatch) -> Result<()> {
    let read = view.new_read_builder();
    let plan = read.new_scan().plan().await?;
    let batches: Vec<_> = read
        .new_read()?
        .to_arrow(plan.splits())?
        .try_collect()
        .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].columns(), batch.columns());
    Ok(())
}
