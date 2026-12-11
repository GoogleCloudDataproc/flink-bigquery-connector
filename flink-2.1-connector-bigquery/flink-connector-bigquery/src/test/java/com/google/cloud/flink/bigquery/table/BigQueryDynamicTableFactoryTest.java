/*
 * Copyright (C) 2023 Google Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package com.google.cloud.flink.bigquery.table;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.FunctionIdentifier;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.util.ExceptionUtils;

import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.common.config.CredentialsOptions;
import com.google.cloud.flink.bigquery.fakes.StorageClientFaker;
import com.google.cloud.flink.bigquery.sink.WriteMode;
import com.google.cloud.flink.bigquery.sink.serializer.AvroSchemaConvertor;
import com.google.cloud.flink.bigquery.sink.serializer.RowDataToProtoSerializer;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import com.google.cloud.flink.bigquery.table.config.BigQueryConnectorOptions;
import com.google.cloud.flink.bigquery.table.config.BigQueryReadTableConfig;
import org.apache.avro.Schema;
import org.assertj.core.api.Assertions;
import org.junit.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

/** Tests for the {@link BigQueryDynamicTableSource} factory class. */
public class BigQueryDynamicTableFactoryTest {

    @Test
    public void testProjectedAvroBatchOption() {
        Map<String, String> properties = getRequiredOptions();
        BigQueryDynamicTableSource source =
                (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        assertThat(source.getReadOptions().getAvroProjectedBatchSize()).isEqualTo(0);
        properties.put(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE.key(), "137");
        source = (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        assertThat(source.getReadOptions().getAvroProjectedBatchSize()).isEqualTo(137);
        assertThat(source.copy()).isEqualTo(source);
    }

    @Test
    public void testRejectsNegativeProjectedAvroBatchSize() {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE.key(), "-1");
        Throwable error =
                assertThrows(
                        Throwable.class, () -> FactoryMocks.createTableSource(SCHEMA, properties));
        assertThat(
                        ExceptionUtils.findThrowableWithMessage(
                                error, "projected Avro batch size must be zero or positive"))
                .isPresent();
    }

    @Test
    public void testReadTableConfigSetsProjectedAvroBatchSize() {
        TableDescriptor descriptor = TableDescriptor.forConnector("bigquery").build();
        BigQueryReadTableConfig.Builder config =
                BigQueryReadTableConfig.newBuilder()
                        .project("project")
                        .dataset("dataset")
                        .table("table");
        assertThat(config.build().updateTableDescriptor(descriptor).getOptions())
                .doesNotContainKey(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE.key());
        assertThat(
                        config.avroProjectedBatchSize(137)
                                .build()
                                .updateTableDescriptor(descriptor)
                                .getOptions())
                .containsEntry(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE.key(), "137");
    }

    @Test
    public void testColumnsProjectionIgnoresSpacesAndBlankEntries() {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.COLUMNS_PROJECTION.key(), " aaa, ,bbb ,");
        BigQueryDynamicTableSource source =
                (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        assertThat(source.getReadOptions().getColumnNames()).containsExactly("aaa", "bbb");

        // a blank option selects the same columns as no option
        properties.put(BigQueryConnectorOptions.COLUMNS_PROJECTION.key(), " ");
        source = (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        BigQueryDynamicTableSource unprojected =
                (BigQueryDynamicTableSource)
                        FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());
        assertThat(source.getReadOptions().getColumnNames())
                .isEqualTo(unprojected.getReadOptions().getColumnNames());
    }

    private static final ResolvedSchema SCHEMA =
            new ResolvedSchema(
                    Arrays.asList(
                            Column.physical("aaa", DataTypes.INT().notNull()),
                            Column.physical("bbb", DataTypes.STRING().notNull()),
                            Column.physical("ccc", DataTypes.DOUBLE()),
                            Column.physical("ddd", DataTypes.DECIMAL(31, 18)),
                            Column.physical("eee", DataTypes.TIMESTAMP(3))),
                    Collections.emptyList(),
                    UniqueConstraint.primaryKey("name", Arrays.asList("bbb", "aaa")));

    @Test
    public void testBigQuerySourceCommonProperties() throws IOException {
        DynamicTableSource actualSource =
                FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());

        BigQueryDynamicTableSource expectedSource =
                new BigQueryDynamicTableSource(
                        getConnectorOptions(), SCHEMA.toPhysicalRowDataType(), null);
        assertThat(actualSource).isEqualTo(expectedSource);
    }

    @Test
    public void testBigQueryReadProperties() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.COLUMNS_PROJECTION.key(), "aaa,bbb");
        properties.put(BigQueryConnectorOptions.MAX_STREAM_COUNT.key(), "100");
        properties.put(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT.key(), "1");
        properties.put(
                BigQueryConnectorOptions.ROW_RESTRICTION.key(), "aaa > 10 AND NOT bbb IS NULL");
        properties.put(
                BigQueryConnectorOptions.SNAPSHOT_TIMESTAMP.key(),
                "" + Instant.EPOCH.toEpochMilli());

        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, properties);

        BigQueryReadOptions connectorOptions = getConnectorOptions();
        BigQueryReadOptions readOptions =
                BigQueryReadOptions.builder()
                        .setColumnNames(Arrays.asList("aaa", "bbb"))
                        .setMaxStreamCount(100)
                        .setPreferredMinStreamCount(1)
                        .setRowRestriction("aaa > 10 AND NOT bbb IS NULL")
                        .setSnapshotTimestampInMillis(Instant.EPOCH.toEpochMilli())
                        .setBigQueryConnectOptions(connectorOptions.getBigQueryConnectOptions())
                        .build();

        BigQueryDynamicTableSource expected =
                new BigQueryDynamicTableSource(readOptions, SCHEMA.toPhysicalRowDataType(), null);

        assertThat(actual).isEqualTo(expected);
        assertThat(actual.hashCode()).isEqualTo(expected.hashCode());
    }

    @Test
    public void testPreferredMinStreamCountIsAbsentByDefault() throws IOException {
        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());

        assertThat(
                        ((BigQueryDynamicTableSource) actual)
                                .getReadOptions()
                                .getPreferredMinStreamCount())
                .isNull();
    }

    @Test
    public void testReadTableConfigSetsPreferredMinStreamCount() {
        TableDescriptor descriptor = TableDescriptor.forConnector("bigquery").build();
        BigQueryReadTableConfig.Builder config =
                BigQueryReadTableConfig.newBuilder()
                        .project("project")
                        .dataset("dataset")
                        .table("table");
        assertThat(config.build().updateTableDescriptor(descriptor).getOptions())
                .doesNotContainKey(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT.key());
        assertThat(
                        config.preferredMinStreamCount(1)
                                .build()
                                .updateTableDescriptor(descriptor)
                                .getOptions())
                .containsEntry(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT.key(), "1");
        // zero means "no preferred minimum", so it must reach the table instead of being dropped
        assertThat(
                        config.preferredMinStreamCount(0)
                                .build()
                                .updateTableDescriptor(descriptor)
                                .getOptions())
                .containsEntry(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT.key(), "0");
    }

    @Test
    public void testFlinkConfigurationPreferredMinStreamCountReachesTheSource() {
        Configuration flinkConfig = new Configuration();
        flinkConfig.set(BigQueryConnectorOptions.TABLE_EXEC_PREFERRED_MIN_STREAM_COUNT, 1);

        assertThat(
                        createTableSource(getRequiredOptions(), flinkConfig)
                                .getReadOptions()
                                .getPreferredMinStreamCount())
                .isEqualTo(1);

        Map<String, String> options = getRequiredOptions();
        options.put(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT.key(), "0");
        assertThat(
                        createTableSource(options, flinkConfig)
                                .getReadOptions()
                                .getPreferredMinStreamCount())
                .isEqualTo(0);
    }

    @Test
    public void testFlinkConfigurationPreferredMinStreamCountIsRejectedAsTableOption() {
        String key = BigQueryConnectorOptions.TABLE_EXEC_PREFERRED_MIN_STREAM_COUNT.key();
        Map<String, String> options = getRequiredOptions();
        options.put(key, "1");

        Throwable error =
                assertThrows(
                        ValidationException.class,
                        () -> createTableSource(options, new Configuration()));
        String message =
                ExceptionUtils.findThrowableWithMessage(error, "Unsupported options found")
                        .orElseThrow(AssertionError::new)
                        .getMessage();
        assertThat(
                        message.substring(
                                message.indexOf("Unsupported options:"),
                                message.indexOf("Supported options:")))
                .contains(key);
    }

    @Test
    public void testBigQueryReadPropertiesWithViews() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.VIEWS_ENABLED.key(), "true");
        properties.put(BigQueryConnectorOptions.MATERIALIZATION_PROJECT.key(), "temp-project");
        properties.put(BigQueryConnectorOptions.MATERIALIZATION_DATASET.key(), "temp_dataset");
        properties.put(BigQueryConnectorOptions.MATERIALIZATION_EXPIRATION_HOURS.key(), "6");
        properties.put(BigQueryConnectorOptions.BILLING_PROJECT.key(), "billing-project");

        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, properties);

        BigQueryReadOptions readOptions =
                BigQueryReadOptions.builder()
                        .setBigQueryConnectOptions(
                                BigQueryConnectOptions.builder()
                                        .setDataset("dataset")
                                        .setProjectId("project")
                                        .setTable("table")
                                        .setCredentialsOptions(CredentialsOptions.builder().build())
                                        .setViewsEnabled(true)
                                        .setMaterializationProject("temp-project")
                                        .setMaterializationDataset("temp_dataset")
                                        .setMaterializedTableExpirationHours(6)
                                        .setBillingProject("billing-project")
                                        .build())
                        .build();

        BigQueryDynamicTableSource expected =
                new BigQueryDynamicTableSource(readOptions, SCHEMA.toPhysicalRowDataType(), null);

        assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testBigQueryReadPropertiesWithViewsMissingDataset() {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.VIEWS_ENABLED.key(), "true");
        properties.put(BigQueryConnectorOptions.MATERIALIZATION_PROJECT.key(), "temp-project");

        Assertions.assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, properties))
                .isInstanceOf(ValidationException.class)
                .getCause()
                .hasMessageContaining(
                        String.format(
                                "Option '%s' must be set when '%s' is set to true.",
                                BigQueryConnectorOptions.MATERIALIZATION_DATASET.key(),
                                BigQueryConnectorOptions.VIEWS_ENABLED.key()));
    }

    @Test
    public void testDefaultColumnNamesAreAllDdlColumns() throws IOException {
        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());

        // ensure that column names are used when not specified is all 'physical' columns
        assertThat(((BigQueryDynamicTableSource) actual).getReadOptions().getColumnNames())
                .containsExactly("aaa", "bbb", "ccc", "ddd", "eee")
                .inOrder();
    }

    @Test
    public void testApplyProjectionNarrowsSeededColumnNames() throws IOException {
        DynamicTableSource source = FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());
        BigQueryDynamicTableSource bqSource = (BigQueryDynamicTableSource) source;

        assertThat(bqSource.getReadOptions().getColumnNames())
                .containsExactly("aaa", "bbb", "ccc", "ddd", "eee")
                .inOrder();

        // Narrower projection
        bqSource.applyProjection(
                new int[][] {{0}, {2}},
                DataTypes.ROW(
                        DataTypes.FIELD("aaa", DataTypes.INT().notNull()),
                        DataTypes.FIELD("ccc", DataTypes.DOUBLE())));

        assertThat(bqSource.getReadOptions().getColumnNames())
                .containsExactly("aaa", "ccc")
                .inOrder();
    }

    @Test
    public void testSupportsNestedProjection() throws IOException {
        DynamicTableSource source = FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());
        assertThat(((BigQueryDynamicTableSource) source).supportsNestedProjection()).isTrue();
    }

    @Test
    public void testApplyProjectionNestedFieldsProducesDottedPaths() throws IOException {
        BigQueryDynamicTableSource source =
                new BigQueryDynamicTableSource(
                        getConnectorOptions(),
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        "payload",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("event_name", DataTypes.STRING()),
                                                DataTypes.FIELD(
                                                        "buyer",
                                                        DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "id", DataTypes.STRING()),
                                                                DataTypes.FIELD(
                                                                        "email",
                                                                        DataTypes.STRING())))))),
                        null);

        source.applyProjection(
                new int[][] {{0, 0}, {0, 1, 0}},
                DataTypes.ROW(
                        DataTypes.FIELD("event_name", DataTypes.STRING()),
                        DataTypes.FIELD("id", DataTypes.STRING())));

        assertThat(source.getReadOptions().getColumnNames())
                .containsExactly("payload.event_name", "payload.buyer.id")
                .inOrder();
    }

    @Test
    public void testApplyProjectionMixedFlatAndNestedPreservesOrder() throws IOException {
        BigQueryDynamicTableSource source =
                new BigQueryDynamicTableSource(
                        getConnectorOptions(),
                        DataTypes.ROW(
                                DataTypes.FIELD("id", DataTypes.BIGINT()),
                                DataTypes.FIELD(
                                        "address",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("city", DataTypes.STRING()),
                                                DataTypes.FIELD("zip", DataTypes.STRING())))),
                        null);

        source.applyProjection(
                new int[][] {{1, 0}, {0}},
                DataTypes.ROW(
                        DataTypes.FIELD("city", DataTypes.STRING()),
                        DataTypes.FIELD("id", DataTypes.BIGINT())));

        assertThat(source.getReadOptions().getColumnNames())
                .containsExactly("address.city", "id")
                .inOrder();
    }

    @Test
    public void testCopyAfterApplyProjectionPreservesPaths() throws IOException {
        BigQueryDynamicTableSource source =
                new BigQueryDynamicTableSource(
                        getConnectorOptions(),
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        "payload",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("event_name", DataTypes.STRING()),
                                                DataTypes.FIELD("buyer_id", DataTypes.STRING())))),
                        null);

        source.applyProjection(
                new int[][] {{0, 0}, {0, 1}},
                DataTypes.ROW(
                        DataTypes.FIELD("event_name", DataTypes.STRING()),
                        DataTypes.FIELD("buyer_id", DataTypes.STRING())));

        BigQueryDynamicTableSource copy = (BigQueryDynamicTableSource) source.copy();

        assertThat(copy.getReadOptions().getColumnNames())
                .containsExactly("payload.event_name", "payload.buyer_id")
                .inOrder();
    }

    @Test
    public void testBigQuerySourceValidation() {
        // max num of streams should be positive
        assertSourceValidationRejects(
                BigQueryConnectorOptions.MAX_STREAM_COUNT.key(),
                "-5",
                "The max number of streams should be zero or positive.");
        // the snapshot timestamp in millis should at least be equal to epoch
        assertSourceValidationRejects(
                BigQueryConnectorOptions.SNAPSHOT_TIMESTAMP.key(),
                "-1000",
                "The oldest timestamp should be equal or bigger than epoch.");
    }

    @Test
    public void testBigQuerySourceWithParallelism() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        Integer sourceParallelism = 100;
        properties.put(
                BigQueryConnectorOptions.SOURCE_PARALLELISM.key(),
                String.valueOf(sourceParallelism));

        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, properties);

        assertThat(actual).isInstanceOf(BigQueryDynamicTableSource.class);
        assertEquals(
                sourceParallelism, ((BigQueryDynamicTableSource) actual).getSourceParallelism());
    }

    @Test
    public void testBigQuerySourceParallelismInferenceIsOnByDefault() throws IOException {
        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());

        BigQueryDynamicTableSource source = (BigQueryDynamicTableSource) actual;
        assertThat(BigQueryConnectorOptions.SOURCE_PARALLELISM_INFER.defaultValue()).isTrue();
        assertThat(source.getReadOptions().getInferParallelism()).isTrue();
        // no ceiling of its own: the scheduler's bound applies
        assertNull(source.getReadOptions().getMaxInferredParallelism());
        assertNull(source.getSourceParallelism());
    }

    @Test
    public void testBigQuerySourceParallelismInferenceOptOut() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.SOURCE_PARALLELISM_INFER.key(), "false");

        BigQueryDynamicTableSource source =
                (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        assertThat(source.getReadOptions().getInferParallelism()).isFalse();
        // opting out of inference does not fix a plan-time parallelism either
        assertNull(source.getSourceParallelism());
    }

    @Test
    public void testBigQuerySourceParallelismInferenceFlinkConfigDefault() throws IOException {
        // table.exec.bigquery.infer-source-parallelism (Flink config) is the cluster-wide default;
        // a table's own scan.parallelism.infer always wins over it
        assertThat(inferParallelismWith(null, null)).isTrue();
        assertThat(inferParallelismWith(false, null)).isFalse();
        assertThat(inferParallelismWith(false, true)).isTrue();
        assertThat(inferParallelismWith(true, false)).isFalse();
    }

    /**
     * The inference flag of a source created with {@code flinkConfigDefault} as the Flink
     * configuration's {@code table.exec.bigquery.infer-source-parallelism} and {@code tableOption}
     * as the DDL's {@code scan.parallelism.infer} ({@code null}: unset).
     */
    private static boolean inferParallelismWith(Boolean flinkConfigDefault, Boolean tableOption) {
        Configuration flinkConfig = new Configuration();
        if (flinkConfigDefault != null) {
            flinkConfig.set(
                    BigQueryConnectorOptions.TABLE_EXEC_INFER_SOURCE_PARALLELISM,
                    flinkConfigDefault);
        }
        Map<String, String> properties = getRequiredOptions();
        if (tableOption != null) {
            properties.put(
                    BigQueryConnectorOptions.SOURCE_PARALLELISM_INFER.key(),
                    tableOption.toString());
        }
        BigQueryDynamicTableSource source =
                (BigQueryDynamicTableSource)
                        FactoryMocks.createTableSource(SCHEMA, properties, flinkConfig);
        return source.getReadOptions().getInferParallelism();
    }

    @Test
    public void testBigQuerySourceWithParallelismInferenceCeiling() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.SOURCE_PARALLELISM_MAX.key(), "160");

        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, properties);

        assertThat(actual).isInstanceOf(BigQueryDynamicTableSource.class);
        BigQueryDynamicTableSource source = (BigQueryDynamicTableSource) actual;
        // a ceiling on inference, not a plan-time parallelism: the source stays chainable
        assertNull(source.getSourceParallelism());
        assertThat(source.getReadOptions().getInferParallelism()).isTrue();
        assertEquals(Integer.valueOf(160), source.getReadOptions().getMaxInferredParallelism());
    }

    @Test
    public void testBigQuerySourceWithBytesPerReader() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        properties.put(BigQueryConnectorOptions.SOURCE_PARALLELISM_BYTES_PER_READER.key(), "2gb");

        BigQueryDynamicTableSource source =
                (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        assertEquals(Long.valueOf(2L << 30), source.getReadOptions().getInferenceBytesPerReader());

        // 0 is the documented way to fall back to the scheduler's data volume per task
        properties.put(BigQueryConnectorOptions.SOURCE_PARALLELISM_BYTES_PER_READER.key(), "0");
        source = (BigQueryDynamicTableSource) FactoryMocks.createTableSource(SCHEMA, properties);
        assertEquals(Long.valueOf(0L), source.getReadOptions().getInferenceBytesPerReader());
    }

    @Test
    public void testBigQuerySourceRejectsNonPositiveMaxInferredParallelism() throws IOException {
        assertSourceValidationRejects(
                BigQueryConnectorOptions.SOURCE_PARALLELISM_MAX.key(),
                "0",
                "The max inferred parallelism should be positive when set.");
    }

    @Test
    public void testBigQuerySourceWithoutParallelism() throws IOException {
        DynamicTableSource actual = FactoryMocks.createTableSource(SCHEMA, getRequiredOptions());

        assertThat(actual).isInstanceOf(BigQueryDynamicTableSource.class);
        assertNull(((BigQueryDynamicTableSource) actual).getSourceParallelism());
    }

    @Test
    public void testApplyFiltersReturnsOnlyUntranslatedFiltersForCalcNode() throws IOException {
        BigQueryDynamicTableSource source =
                new BigQueryDynamicTableSource(
                        getConnectorOptions(), SCHEMA.toPhysicalRowDataType(), null);
        ResolvedExpression translatableFilter =
                createCallExpression(
                        "greaterThan",
                        BuiltInFunctionDefinitions.GREATER_THAN,
                        createField("aaa", DataTypes.INT().notNull()),
                        createLiteral(10, DataTypes.INT().notNull()));
        ResolvedExpression untranslatableFilter =
                createCallExpression(
                        "equals",
                        BuiltInFunctionDefinitions.EQUALS,
                        createUnaryCallExpression(
                                "upper",
                                BuiltInFunctionDefinitions.UPPER,
                                createField("bbb", DataTypes.STRING().notNull()),
                                DataTypes.STRING().notNull()),
                        createLiteral("ABC", DataTypes.STRING().notNull()));

        SupportsFilterPushDown.Result result =
                source.applyFilters(Arrays.asList(translatableFilter, untranslatableFilter));

        assertThat(result.getAcceptedFilters()).containsExactly(translatableFilter);
        assertThat(result.getRemainingFilters()).containsExactly(untranslatableFilter);
        assertThat(source.getReadOptions().getRowRestriction()).isEqualTo("(aaa > 10)");
    }

    @Test
    public void testBigQuerySinkProperties() throws IOException {
        Map<String, String> properties = getRequiredOptions();
        Integer sinkParallelism = 5;
        properties.put(
                BigQueryConnectorOptions.SINK_PARALLELISM.key(), String.valueOf(sinkParallelism));

        DynamicTableSink actual = FactoryMocks.createTableSink(SCHEMA, properties);
        BigQueryReadOptions connectorOptions = getConnectorOptions();
        LogicalType logicalType = SCHEMA.toPhysicalRowDataType().getLogicalType();

        assertEquals(((BigQueryDynamicTableSink) actual).getSinkParallelism(), sinkParallelism);
        assertEquals(((BigQueryDynamicTableSink) actual).getLogicalType(), logicalType);
        assertEquals(
                DeliveryGuarantee.AT_LEAST_ONCE,
                ((BigQueryDynamicTableSink) actual).getSinkConfig().getDeliveryGuarantee());
        assertEquals(
                ((BigQueryDynamicTableSink) actual).getSinkConfig().getConnectOptions(),
                connectorOptions.getBigQueryConnectOptions());

        // Check the avroSchema initialization as well.
        Schema actualAvroSchema =
                ((BigQueryDynamicTableSink) actual)
                        .getSinkConfig()
                        .getSchemaProvider()
                        .getAvroSchema();
        AvroSchemaConvertor avroSchemaConvertor = new AvroSchemaConvertor();
        Schema expectedAvroSchema = avroSchemaConvertor.convertToSchema(logicalType);
        assertEquals(expectedAvroSchema, actualAvroSchema);

        // check if RowDataToProtoSerializer is the Serializer.
        assertThat(((BigQueryDynamicTableSink) actual).getSinkConfig().getSerializer())
                .isInstanceOf(RowDataToProtoSerializer.class);
    }

    @Test
    public void testBigQuerySinkExactlyOnceProperties() throws IOException {
        Map<String, String> properties =
                getRequiredOptionsWithSetting(
                        BigQueryConnectorOptions.DELIVERY_GUARANTEE.key(),
                        String.valueOf(DeliveryGuarantee.EXACTLY_ONCE));

        DynamicTableSink actual = FactoryMocks.createTableSink(SCHEMA, properties);

        BigQueryReadOptions connectorOptions = getConnectorOptions();
        LogicalType logicalType = SCHEMA.toPhysicalRowDataType().getLogicalType();

        assertEquals(((BigQueryDynamicTableSink) actual).getLogicalType(), logicalType);
        assertEquals(
                DeliveryGuarantee.EXACTLY_ONCE,
                ((BigQueryDynamicTableSink) actual).getSinkConfig().getDeliveryGuarantee());
        assertEquals(
                ((BigQueryDynamicTableSink) actual).getSinkConfig().getConnectOptions(),
                connectorOptions.getBigQueryConnectOptions());
    }

    private void assertSourceValidationRejects(String key, String value, String errorMessage) {
        Assertions.assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        SCHEMA, getRequiredOptionsWithSetting(key, value)))
                .hasStackTraceContaining(errorMessage);
    }

    private static Map<String, String> getRequiredOptionsWithSetting(String key, String value) {
        Map<String, String> requiredOptions = getRequiredOptions();
        requiredOptions.put(key, value);
        return requiredOptions;
    }

    private static BigQueryDynamicTableSource createTableSource(
            Map<String, String> options, Configuration flinkConfig) {
        return (BigQueryDynamicTableSource)
                FactoryUtil.createDynamicTableSource(
                        null,
                        FactoryMocks.IDENTIFIER,
                        new ResolvedCatalogTable(
                                CatalogTable.newBuilder()
                                        .schema(
                                                org.apache.flink.table.api.Schema.newBuilder()
                                                        .fromResolvedSchema(SCHEMA)
                                                        .build())
                                        .comment("mock source")
                                        .options(options)
                                        .build(),
                                SCHEMA),
                        Collections.emptyMap(),
                        flinkConfig,
                        BigQueryDynamicTableFactoryTest.class.getClassLoader(),
                        false);
    }

    private static Map<String, String> getRequiredOptions() {
        Map<String, String> options = new HashMap<>();
        options.put(FactoryUtil.CONNECTOR.key(), "bigquery");
        options.put(BigQueryConnectorOptions.PROJECT.key(), "project");
        options.put(BigQueryConnectorOptions.DATASET.key(), "dataset");
        options.put(BigQueryConnectorOptions.TABLE.key(), "table");
        return options;
    }

    private static BigQueryReadOptions getConnectorOptions() throws IOException {
        return BigQueryReadOptions.builder()
                .setBigQueryConnectOptions(
                        BigQueryConnectOptions.builder()
                                .setDataset("dataset")
                                .setProjectId("project")
                                .setTable("table")
                                .setCredentialsOptions(CredentialsOptions.builder().build())
                                .build())
                .build();
    }

    private FieldReferenceExpression createField(String name, DataType type) {
        return new FieldReferenceExpression(name, type, 0, 0);
    }

    private <T> ValueLiteralExpression createLiteral(T value, DataType type) {
        return new ValueLiteralExpression(value, type);
    }

    private CallExpression createUnaryCallExpression(
            String functionName,
            FunctionDefinition functionDefinition,
            ResolvedExpression child,
            DataType outputDataType) {
        return new CallExpression(
                false,
                FunctionIdentifier.of(functionName),
                functionDefinition,
                Collections.singletonList(child),
                outputDataType);
    }

    private CallExpression createCallExpression(
            String functionName,
            FunctionDefinition functionDefinition,
            ResolvedExpression left,
            ResolvedExpression right) {
        return new CallExpression(
                false,
                FunctionIdentifier.of(functionName),
                functionDefinition,
                Arrays.asList(left, right),
                DataTypes.BOOLEAN());
    }

    @Test
    public void testApplyPartitionsWithEmptyPartitions() {
        BigQueryDynamicTableSource source = createSourceWithFakeServices("");

        source.applyPartitions(Collections.emptyList());

        assertThat(source.getReadOptions().getRowRestriction()).isEqualTo("");
    }

    @Test
    public void testApplyPartitionsWithEmptyPartitionsPreservesExistingRestriction() {
        BigQueryDynamicTableSource source = createSourceWithFakeServices("id > 10");

        source.applyPartitions(Collections.emptyList());

        assertThat(source.getReadOptions().getRowRestriction()).isEqualTo("id > 10");
    }

    @Test
    public void testApplyPartitionsWithNullPartitionValue() {
        BigQueryDynamicTableSource source = createSourceWithFakeServices("");

        source.applyPartitions(Arrays.asList(Collections.singletonMap("ts", null)));

        assertThat(source.getReadOptions().getRowRestriction()).isEqualTo("(ts IS NULL)");
    }

    @Test
    public void testApplyPartitionsWithSinglePartition() {
        BigQueryDynamicTableSource source = createSourceWithFakeServices("");

        source.applyPartitions(
                Arrays.asList(Collections.singletonMap("ts", "2026-01-01 00:00:00")));

        assertThat(source.getReadOptions().getRowRestriction())
                .isEqualTo("(ts >= '2026-01-01 00:00:00' AND ts < '2026-01-01 01:00:00')");
    }

    @Test
    public void testApplyPartitionsWithExistingRestriction() {
        BigQueryDynamicTableSource source = createSourceWithFakeServices("id > 10");

        source.applyPartitions(
                Arrays.asList(Collections.singletonMap("ts", "2026-01-01 00:00:00")));

        assertThat(source.getReadOptions().getRowRestriction())
                .isEqualTo(
                        "id > 10 AND (ts >= '2026-01-01 00:00:00' AND ts < '2026-01-01 01:00:00')");
    }

    @Test
    public void testApplyPartitionsWithMultiplePartitions() {
        BigQueryDynamicTableSource source = createSourceWithFakeServices("");

        source.applyPartitions(
                Arrays.asList(
                        Collections.singletonMap("ts", "2026-01-01 00:00:00"),
                        Collections.singletonMap("ts", "2026-01-01 01:00:00")));

        assertThat(source.getReadOptions().getRowRestriction())
                .isEqualTo(
                        "(ts >= '2026-01-01 00:00:00' AND ts < '2026-01-01 01:00:00' OR "
                                + "ts >= '2026-01-01 01:00:00' AND ts < '2026-01-01 02:00:00')");
    }

    /**
     * Creates a BigQueryDynamicTableSource with fake services that return partition info for column
     * "ts" with TIMESTAMP type and HOUR partitioning.
     */
    private BigQueryDynamicTableSource createSourceWithFakeServices(String initialRowRestriction) {
        StorageClientFaker.FakeBigQueryServices.FakeQueryDataClient queryClient =
                new StorageClientFaker.FakeBigQueryServices.FakeQueryDataClient(
                        true, null, null, null);
        BigQueryConnectOptions connectOptions =
                StorageClientFaker.createConnectOptions(null, null, queryClient);

        BigQueryReadOptions readOptions =
                BigQueryReadOptions.builder()
                        .setBigQueryConnectOptions(connectOptions)
                        .setRowRestriction(initialRowRestriction)
                        .build();

        DataType dataType = SCHEMA.toPhysicalRowDataType();
        return new BigQueryDynamicTableSource(readOptions, dataType, null);
    }

    @Test
    public void testIndirectWriteModeBatchModeCreatesSinkWithIndirectMode() {
        Map<String, String> options = getRequiredOptions();
        options.put(BigQueryConnectorOptions.WRITE_MODE.key(), "INDIRECT");
        options.put(BigQueryConnectorOptions.TEMP_GCS_PATH.key(), "gs://bucket/tmp");

        Configuration config = new Configuration();
        config.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);

        DynamicTableSink sink =
                FactoryUtil.createDynamicTableSink(
                        null,
                        FactoryMocks.IDENTIFIER,
                        new ResolvedCatalogTable(
                                CatalogTable.newBuilder()
                                        .schema(
                                                org.apache.flink.table.api.Schema.newBuilder()
                                                        .fromResolvedSchema(SCHEMA)
                                                        .build())
                                        .comment("mock sink")
                                        .options(options)
                                        .build(),
                                SCHEMA),
                        Collections.emptyMap(),
                        config,
                        getClass().getClassLoader(),
                        false);

        assertThat(sink).isInstanceOf(BigQueryDynamicTableSink.class);
        BigQueryDynamicTableSink dynamicSink = (BigQueryDynamicTableSink) sink;
        assertEquals(WriteMode.INDIRECT, dynamicSink.getSinkConfig().getWriteMode());
        assertEquals("gs://bucket/tmp", dynamicSink.getSinkConfig().getTempGcsPath());
    }

    @Test
    public void testDefaultWriteModeIsDirect() {
        DynamicTableSink sink =
                FactoryUtil.createDynamicTableSink(
                        null,
                        FactoryMocks.IDENTIFIER,
                        new ResolvedCatalogTable(
                                CatalogTable.newBuilder()
                                        .schema(
                                                org.apache.flink.table.api.Schema.newBuilder()
                                                        .fromResolvedSchema(SCHEMA)
                                                        .build())
                                        .comment("mock sink")
                                        .options(getRequiredOptions())
                                        .build(),
                                SCHEMA),
                        Collections.emptyMap(),
                        new Configuration(),
                        getClass().getClassLoader(),
                        false);

        assertThat(sink).isInstanceOf(BigQueryDynamicTableSink.class);
        BigQueryDynamicTableSink dynamicSink = (BigQueryDynamicTableSink) sink;
        assertEquals(WriteMode.STORAGE_WRITE_API, dynamicSink.getSinkConfig().getWriteMode());
        assertNull(dynamicSink.getSinkConfig().getTempGcsPath());
    }

    @Test
    public void testApplyLimitActuallyAppliesLimit() throws IOException {
        // Create a source without a limit
        BigQueryReadOptions readOptionsWithoutLimit = getConnectorOptions();
        BigQueryDynamicTableSource source =
                new BigQueryDynamicTableSource(
                        readOptionsWithoutLimit, SCHEMA.toPhysicalRowDataType(), null);

        // Verify the initial state has no limit
        assertThat(source.getReadOptions().getLimit()).isEqualTo(Optional.empty());

        // Apply a limit to the source
        source.applyLimit(100);

        // Verify the limit is now set
        assertThat(source.getReadOptions().getLimit()).isEqualTo(Optional.of(100));
    }
}
