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

package com.google.cloud.flink.bigquery.table.config;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.function.SerializableSupplier;

import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.common.config.CredentialsOptions;
import com.google.cloud.flink.bigquery.services.BigQueryServices;
import com.google.cloud.flink.bigquery.sink.WriteMode;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * A BigQuery Configuration class which can be used to transform to the option objects the source
 * implementation expects.
 */
@Internal
public class BigQueryTableConfigurationProvider {
    /** The table's options (DDL {@code WITH}, hints, enrichment). */
    private final ReadableConfig config;

    /** The Flink configuration the table is created under; supplies cluster-wide defaults. */
    private final ReadableConfig flinkConfig;

    private Optional<SerializableSupplier<BigQueryServices>> testingServices = Optional.empty();

    /** Table options only; Flink-configuration defaults take their declared default values. */
    public BigQueryTableConfigurationProvider(ReadableConfig config) {
        this(config, new Configuration());
    }

    public BigQueryTableConfigurationProvider(ReadableConfig config, ReadableConfig flinkConfig) {
        this.config = Preconditions.checkNotNull(config, "Table options must not be null.");
        this.flinkConfig =
                Preconditions.checkNotNull(flinkConfig, "Flink configuration must not be null.");
    }

    public BigQueryTableConfigurationProvider withTestingServices(
            SerializableSupplier<BigQueryServices> testingServices) {
        this.testingServices = Optional.of(testingServices);
        return this;
    }

    public boolean isTestModeEnabled() {
        return config.get(BigQueryConnectorOptions.TEST_MODE);
    }

    public DeliveryGuarantee getDeliveryGuarantee() {
        return config.get(BigQueryConnectorOptions.DELIVERY_GUARANTEE);
    }

    public Optional<Integer> getParallelism() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.SINK_PARALLELISM));
    }

    public Optional<Integer> getSourceParallelism() {
        return config.getOptional(BigQueryConnectorOptions.SOURCE_PARALLELISM);
    }

    public boolean enableTableCreation() {
        return config.get(BigQueryConnectorOptions.ENABLE_TABLE_CREATION);
    }

    public Optional<String> getPartitionField() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.PARTITION_FIELD));
    }

    public Optional<TimePartitioning.Type> getPartitionType() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.PARTITION_TYPE));
    }

    public Optional<Long> getPartitionExpirationMillis() {
        return Optional.ofNullable(
                config.get(BigQueryConnectorOptions.PARTITION_EXPIRATION_MILLIS));
    }

    public Optional<List<String>> getClusteredFields() {
        String clusteredFields = config.get(BigQueryConnectorOptions.CLUSTERED_FIELDS);
        if (clusteredFields == null) {
            return Optional.empty();
        }
        return Optional.of(Arrays.asList(clusteredFields.split(",")));
    }

    public Optional<String> getRegion() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.REGION));
    }

    public boolean fatalizeSerializer() {
        return config.get(BigQueryConnectorOptions.FATALIZE_SERIALIZER);
    }

    public boolean isCdcEnabled() {
        return config.get(BigQueryConnectorOptions.CDC_ENABLED);
    }

    public Optional<String> getCdcSequenceField() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.CDC_SEQUENCE_FIELD));
    }

    public Optional<List<String>> getCdcPrimaryKeyColumns() {
        String primaryKeyColumns = config.get(BigQueryConnectorOptions.CDC_PRIMARY_KEY_COLUMNS);
        if (primaryKeyColumns == null) {
            return Optional.empty();
        }
        return Optional.of(
                Arrays.stream(primaryKeyColumns.split(","))
                        .map(String::trim)
                        .filter(entry -> !entry.isEmpty())
                        .collect(Collectors.toList()));
    }

    public Optional<String> getCdcMaxStaleness() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.CDC_MAX_STALENESS));
    }

    public WriteMode getWriteMode() {
        String writeModeStr = config.get(BigQueryConnectorOptions.WRITE_MODE);
        return WriteMode.valueOf(writeModeStr.toUpperCase());
    }

    public Optional<String> getTempGcsPath() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.TEMP_GCS_PATH));
    }

    public Optional<String> getTempProject() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.WRITE_TEMP_PROJECT));
    }

    public Optional<String> getTempDataset() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.WRITE_TEMP_DATASET));
    }

    public Optional<String> getJobProject() {
        return Optional.ofNullable(config.get(BigQueryConnectorOptions.WRITE_JOB_PROJECT));
    }

    public Optional<Integer> getPreferredMinStreamCount() {
        return config.getOptional(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT)
                .or(
                        () ->
                                flinkConfig.getOptional(
                                        BigQueryConnectorOptions
                                                .TABLE_EXEC_PREFERRED_MIN_STREAM_COUNT));
    }

    public BigQueryReadOptions toBigQueryReadOptions() {
        return BigQueryReadOptions.builder()
                .setSnapshotTimestampInMillis(
                        config.get(BigQueryConnectorOptions.SNAPSHOT_TIMESTAMP))
                .setMaxStreamCount(config.get(BigQueryConnectorOptions.MAX_STREAM_COUNT))
                .setPreferredMinStreamCount(getPreferredMinStreamCount().orElse(null))
                .setAvroProjectedBatchSize(
                        config.get(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE))
                .setInferParallelism(getInferParallelism())
                .setMaxInferredParallelism(
                        config.getOptional(BigQueryConnectorOptions.SOURCE_PARALLELISM_MAX)
                                .orElse(null))
                .setInferenceBytesPerReader(
                        config.get(BigQueryConnectorOptions.SOURCE_PARALLELISM_BYTES_PER_READER)
                                .getBytes())
                .setRowRestriction(config.get(BigQueryConnectorOptions.ROW_RESTRICTION))
                .setColumnNames(
                        Optional.ofNullable(config.get(BigQueryConnectorOptions.COLUMNS_PROJECTION))
                                .map(
                                        cols ->
                                                Arrays.stream(cols.split(","))
                                                        .map(String::trim)
                                                        .filter(col -> !col.isEmpty())
                                                        .collect(Collectors.toList()))
                                .orElse(new ArrayList<>()))
                .setBigQueryConnectOptions(translateBigQueryConnectOptions())
                .setLimit(config.get(BigQueryConnectorOptions.LIMIT))
                .build();
    }

    /**
     * Whether the source infers its parallelism: the table's {@code scan.parallelism.infer} when
     * set, else the Flink configuration's {@code table.exec.bigquery.infer-source-parallelism}.
     */
    public boolean getInferParallelism() {
        return config.getOptional(BigQueryConnectorOptions.SOURCE_PARALLELISM_INFER)
                .orElseGet(
                        () ->
                                flinkConfig.get(
                                        BigQueryConnectorOptions
                                                .TABLE_EXEC_INFER_SOURCE_PARALLELISM));
    }

    public BigQueryConnectOptions translateBigQueryConnectOptions() {
        return BigQueryConnectOptions.builder()
                .setProjectId(config.get(BigQueryConnectorOptions.PROJECT))
                .setDataset(config.get(BigQueryConnectorOptions.DATASET))
                .setTable(config.get(BigQueryConnectorOptions.TABLE))
                .setTestingBigQueryServices(testingServices.orElse(null))
                .setCredentialsOptions(
                        CredentialsOptions.builder()
                                .setAccessToken(
                                        config.get(
                                                BigQueryConnectorOptions.CREDENTIALS_ACCESS_TOKEN))
                                .setCredentialsFile(
                                        config.get(BigQueryConnectorOptions.CREDENTIALS_FILE))
                                .setCredentialsKey(
                                        config.get(BigQueryConnectorOptions.CREDENTIALS_KEY))
                                .setQuotaProjectId(
                                        config.get(BigQueryConnectorOptions.QUOTA_PROJECT_ID))
                                .build())
                .setViewsEnabled(config.get(BigQueryConnectorOptions.VIEWS_ENABLED))
                .setMaterializedTableExpirationHours(
                        config.get(BigQueryConnectorOptions.MATERIALIZATION_EXPIRATION_HOURS))
                .setMaterializationProject(
                        config.get(BigQueryConnectorOptions.MATERIALIZATION_PROJECT))
                .setMaterializationDataset(
                        config.get(BigQueryConnectorOptions.MATERIALIZATION_DATASET))
                .setBillingProject(config.get(BigQueryConnectorOptions.BILLING_PROJECT))
                .build();
    }
}
