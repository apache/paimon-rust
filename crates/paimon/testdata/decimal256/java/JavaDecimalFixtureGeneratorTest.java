/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.fixture;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Paths;
import java.util.Objects;

import static org.apache.paimon.options.CatalogOptions.WAREHOUSE;

/** Writes Java tables consumed by the Rust Decimal256 compatibility test. */
public class JavaDecimalFixtureGeneratorTest {

    @Test
    public void generate() throws Exception {
        String output = System.getProperty("generate.decimal.fixture.output");
        Options options = new Options();
        options.set(WAREHOUSE, Paths.get(output).toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("default", false);
            for (String format : new String[] {"parquet", "avro", "row"}) {
                writeAppendTable(catalog, format);
            }
            writePrimaryKeyTable(catalog);
        }
    }

    private static void writeAppendTable(Catalog catalog, String format) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.DECIMAL(38, 2))
                        .column("units", DataTypes.DECIMAL(39, 0))
                        .column("amount", DataTypes.DECIMAL(76, 38))
                        .column("fraction", DataTypes.DECIMAL(76, 76))
                        .column("items", DataTypes.ARRAY(DataTypes.DECIMAL(39, 0)))
                        .option("bucket", "-1")
                        .option("file.format", format)
                        .build();
        Identifier id = Identifier.create("default", "decimal_" + format);
        catalog.createTable(id, schema, false);
        BigInteger max38 = BigInteger.TEN.pow(38).subtract(BigInteger.ONE);
        BigInteger max39 = BigInteger.TEN.pow(39).subtract(BigInteger.ONE);
        BigInteger max76 = BigInteger.TEN.pow(76).subtract(BigInteger.ONE);
        write(
                catalog.getTable(id),
                row(1, max38, max39, max76, BigInteger.ONE),
                row(2, max38.negate(), max39.negate(), max76.negate(), BigInteger.ONE.negate()),
                GenericRow.of(3, null, null, null, null, null),
                row(4, BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO),
                row(5, BigInteger.ONE, BigInteger.valueOf(-129), max76.subtract(BigInteger.ONE), max76));
    }

    private static void writePrimaryKeyTable(Catalog catalog) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("amount", DataTypes.DECIMAL(76, 38).notNull())
                        .column("value", DataTypes.INT())
                        .primaryKey("amount")
                        .option("bucket", "8")
                        .option("file.format", "parquet")
                        .option("write-only", "true")
                        .build();
        Identifier id = Identifier.create("default", "decimal_pk");
        catalog.createTable(id, schema, false);
        Table table = catalog.getTable(id);
        BigInteger base = BigInteger.TEN.pow(75);
        Decimal first = decimal(base, 76, 38);
        Decimal second = decimal(base.add(BigInteger.ONE), 76, 38);
        write(table, GenericRow.of(first, 1), GenericRow.of(second, 2));
        write(table, GenericRow.of(first, 3));
    }

    private static void write(Table table, GenericRow... rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static GenericRow row(
            int id, BigInteger price, BigInteger units, BigInteger amount, BigInteger fraction) {
        Decimal count = decimal(units, 39, 0);
        return GenericRow.of(
                id,
                decimal(price, 38, 2),
                count,
                decimal(amount, 76, 38),
                decimal(fraction, 76, 76),
                new GenericArray(new Decimal[] {count, null}));
    }

    private static Decimal decimal(BigInteger unscaled, int precision, int scale) {
        return Objects.requireNonNull(
                Decimal.fromBigDecimal(new BigDecimal(unscaled, scale), precision, scale));
    }
}
