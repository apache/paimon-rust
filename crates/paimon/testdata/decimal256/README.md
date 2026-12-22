# Java Decimal256 golden tables

These tables were written through Apache Paimon Java's filesystem catalog and
batch writer at [commit `1f7d7f48`](https://github.com/apache/paimon/commit/1f7d7f48da25c078f8c7d1d7506aabe50b0d2eaf)
from [PR #12180](https://github.com/apache/paimon/pull/12180).
Each snapshot records the full commit in `writerVersion`.

The Rust [compatibility test](../../tests/decimal_java_fixture_test.rs) unpacks
`decimal256-java.tar.gz` into a temporary warehouse. It needs no JDK or Maven.
The archive stores the ROW file's Zstd blocks and uncompressed index/footer
separately so standard Zstd tools can read the stream. The test concatenates
the two parts to restore the exact Java file.

```bash
cargo test --locked -p paimon --test decimal_java_fixture_test
```

- `decimal_parquet`, `decimal_avro` and `decimal_row` store the same five rows.
  The columns cover `DECIMAL(38, 2)`, `DECIMAL(39, 0)`, `DECIMAL(76, 38)`,
  `DECIMAL(76, 76)` and an array of nullable `DECIMAL(39, 0)` values.
  Rust checks the Arrow types, exact unscaled integers, nulls and manifest
  bounds. Filtering on `amount` distinguishes rows 1 and 5, which differ by
  `10^-38`.
- `decimal_pk` uses a `DECIMAL(76, 38)` primary key and eight Parquet buckets.
  Java writes keys `10^37` and `10^37 + 10^-38` with values 1 and 2, then
  updates the first value to 3 in a second commit. Rust verifies the merged
  rows and the bucket selected for each key (1 and 7, respectively).

## Regeneration

Use JDK 8, Maven, Python 3 and a local Apache Paimon checkout containing the pinned
commit. The script builds a temporary clone and requires an empty output
directory. Run it from the Rust repository root.

```bash
git clone https://github.com/apache/paimon.git /tmp/paimon-java
git -C /tmp/paimon-java fetch origin pull/12180/head
crates/paimon/testdata/decimal256/regenerate.sh \
  /tmp/paimon-java /tmp/paimon-decimal-fixtures
cp /tmp/paimon-decimal-fixtures/decimal256-java.tar.gz crates/paimon/testdata/decimal256/
```

Rerun the Rust test after regenerating the archive. File names, UUIDs and
timestamps vary between runs. The [generator](java/JavaDecimalFixtureGeneratorTest.java)
defines the schema and row values.
