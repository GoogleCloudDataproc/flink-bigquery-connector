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

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.util.function.SerializableSupplier;

import com.google.cloud.flink.bigquery.services.BigQueryServices;
import com.google.cloud.flink.bigquery.table.config.BigQueryConnectorOptions;
import com.google.cloud.flink.bigquery.table.config.BigQueryTableConfigurationProvider;

import java.util.HashSet;
import java.util.Set;

/**
 * Factory class to create configured instances of {@link BigQueryDynamicTableSource} and {@link
 * BigQueryDynamicTableSink}.
 */
@Internal
public class BigQueryDynamicTableFactory
        implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    public static final String IDENTIFIER = "bigquery";

    private static SerializableSupplier<BigQueryServices> testingServices = null;

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        final Set<ConfigOption<?>> requiredOptions = new HashSet<>();

        requiredOptions.add(BigQueryConnectorOptions.PROJECT);
        requiredOptions.add(BigQueryConnectorOptions.DATASET);
        requiredOptions.add(BigQueryConnectorOptions.TABLE);

        return requiredOptions;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        final Set<ConfigOption<?>> additionalOptions = new HashSet<>();

        additionalOptions.add(BigQueryConnectorOptions.LIMIT);
        additionalOptions.add(BigQueryConnectorOptions.ROW_RESTRICTION);
        additionalOptions.add(BigQueryConnectorOptions.COLUMNS_PROJECTION);
        additionalOptions.add(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE);
        additionalOptions.add(BigQueryConnectorOptions.MAX_STREAM_COUNT);
        additionalOptions.add(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT);
        additionalOptions.add(BigQueryConnectorOptions.SNAPSHOT_TIMESTAMP);
        additionalOptions.add(BigQueryConnectorOptions.CREDENTIALS_ACCESS_TOKEN);
        additionalOptions.add(BigQueryConnectorOptions.CREDENTIALS_FILE);
        additionalOptions.add(BigQueryConnectorOptions.CREDENTIALS_KEY);
        additionalOptions.add(BigQueryConnectorOptions.QUOTA_PROJECT_ID);
        additionalOptions.add(BigQueryConnectorOptions.TEST_MODE);
        additionalOptions.add(BigQueryConnectorOptions.DELIVERY_GUARANTEE);
        additionalOptions.add(BigQueryConnectorOptions.SINK_PARALLELISM);
        additionalOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM);
        additionalOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM_INFER);
        additionalOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM_MAX);
        additionalOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM_BYTES_PER_READER);
        additionalOptions.add(BigQueryConnectorOptions.ENABLE_TABLE_CREATION);
        additionalOptions.add(BigQueryConnectorOptions.PARTITION_FIELD);
        additionalOptions.add(BigQueryConnectorOptions.PARTITION_TYPE);
        additionalOptions.add(BigQueryConnectorOptions.PARTITION_EXPIRATION_MILLIS);
        additionalOptions.add(BigQueryConnectorOptions.CLUSTERED_FIELDS);
        additionalOptions.add(BigQueryConnectorOptions.REGION);
        additionalOptions.add(BigQueryConnectorOptions.CDC_ENABLED);
        additionalOptions.add(BigQueryConnectorOptions.CDC_SEQUENCE_FIELD);
        additionalOptions.add(BigQueryConnectorOptions.CDC_PRIMARY_KEY_COLUMNS);
        additionalOptions.add(BigQueryConnectorOptions.CDC_MAX_STALENESS);
        additionalOptions.add(BigQueryConnectorOptions.WRITE_MODE);
        additionalOptions.add(BigQueryConnectorOptions.TEMP_GCS_PATH);
        additionalOptions.add(BigQueryConnectorOptions.WRITE_TEMP_PROJECT);
        additionalOptions.add(BigQueryConnectorOptions.WRITE_TEMP_DATASET);
        additionalOptions.add(BigQueryConnectorOptions.WRITE_JOB_PROJECT);
        additionalOptions.add(BigQueryConnectorOptions.VIEWS_ENABLED);
        additionalOptions.add(BigQueryConnectorOptions.MATERIALIZATION_PROJECT);
        additionalOptions.add(BigQueryConnectorOptions.MATERIALIZATION_DATASET);
        additionalOptions.add(BigQueryConnectorOptions.MATERIALIZATION_EXPIRATION_HOURS);
        additionalOptions.add(BigQueryConnectorOptions.BILLING_PROJECT);

        return additionalOptions;
    }

    @Override
    public Set<ConfigOption<?>> forwardOptions() {
        final Set<ConfigOption<?>> forwardOptions = new HashSet<>();

        forwardOptions.add(BigQueryConnectorOptions.PROJECT);
        forwardOptions.add(BigQueryConnectorOptions.DATASET);
        forwardOptions.add(BigQueryConnectorOptions.TABLE);
        forwardOptions.add(BigQueryConnectorOptions.LIMIT);
        forwardOptions.add(BigQueryConnectorOptions.ROW_RESTRICTION);
        forwardOptions.add(BigQueryConnectorOptions.COLUMNS_PROJECTION);
        forwardOptions.add(BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE);
        forwardOptions.add(BigQueryConnectorOptions.MAX_STREAM_COUNT);
        forwardOptions.add(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT);
        forwardOptions.add(BigQueryConnectorOptions.SNAPSHOT_TIMESTAMP);
        forwardOptions.add(BigQueryConnectorOptions.CREDENTIALS_ACCESS_TOKEN);
        forwardOptions.add(BigQueryConnectorOptions.CREDENTIALS_FILE);
        forwardOptions.add(BigQueryConnectorOptions.CREDENTIALS_KEY);
        forwardOptions.add(BigQueryConnectorOptions.QUOTA_PROJECT_ID);
        forwardOptions.add(BigQueryConnectorOptions.DELIVERY_GUARANTEE);
        forwardOptions.add(BigQueryConnectorOptions.SINK_PARALLELISM);
        forwardOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM);
        forwardOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM_INFER);
        forwardOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM_MAX);
        forwardOptions.add(BigQueryConnectorOptions.SOURCE_PARALLELISM_BYTES_PER_READER);
        forwardOptions.add(BigQueryConnectorOptions.ENABLE_TABLE_CREATION);
        forwardOptions.add(BigQueryConnectorOptions.PARTITION_FIELD);
        forwardOptions.add(BigQueryConnectorOptions.PARTITION_TYPE);
        forwardOptions.add(BigQueryConnectorOptions.PARTITION_EXPIRATION_MILLIS);
        forwardOptions.add(BigQueryConnectorOptions.CLUSTERED_FIELDS);
        forwardOptions.add(BigQueryConnectorOptions.REGION);
        forwardOptions.add(BigQueryConnectorOptions.FATALIZE_SERIALIZER);
        forwardOptions.add(BigQueryConnectorOptions.CDC_ENABLED);
        forwardOptions.add(BigQueryConnectorOptions.CDC_SEQUENCE_FIELD);
        forwardOptions.add(BigQueryConnectorOptions.CDC_PRIMARY_KEY_COLUMNS);
        forwardOptions.add(BigQueryConnectorOptions.CDC_MAX_STALENESS);
        forwardOptions.add(BigQueryConnectorOptions.WRITE_MODE);
        forwardOptions.add(BigQueryConnectorOptions.TEMP_GCS_PATH);
        forwardOptions.add(BigQueryConnectorOptions.WRITE_TEMP_PROJECT);
        forwardOptions.add(BigQueryConnectorOptions.WRITE_TEMP_DATASET);
        forwardOptions.add(BigQueryConnectorOptions.WRITE_JOB_PROJECT);
        forwardOptions.add(BigQueryConnectorOptions.VIEWS_ENABLED);
        forwardOptions.add(BigQueryConnectorOptions.MATERIALIZATION_PROJECT);
        forwardOptions.add(BigQueryConnectorOptions.MATERIALIZATION_DATASET);
        forwardOptions.add(BigQueryConnectorOptions.MATERIALIZATION_EXPIRATION_HOURS);
        forwardOptions.add(BigQueryConnectorOptions.BILLING_PROJECT);

        return forwardOptions;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);

        // context.getConfiguration() is the TableConfig, which falls back to the environment's
        // configuration (flink-conf), so cluster-wide defaults such as
        // table.exec.bigquery.infer-source-parallelism are read from there.
        BigQueryTableConfigurationProvider configProvider =
                new BigQueryTableConfigurationProvider(
                        helper.getOptions(), context.getConfiguration());
        helper.validate();

        Boolean viewsEnabled = helper.getOptions().get(BigQueryConnectorOptions.VIEWS_ENABLED);
        if (Boolean.TRUE.equals(viewsEnabled)) {
            String materializationDataset =
                    helper.getOptions().get(BigQueryConnectorOptions.MATERIALIZATION_DATASET);
            if (materializationDataset == null || materializationDataset.trim().isEmpty()) {
                throw new ValidationException(
                        String.format(
                                "Option '%s' must be set when '%s' is set to true.",
                                BigQueryConnectorOptions.MATERIALIZATION_DATASET.key(),
                                BigQueryConnectorOptions.VIEWS_ENABLED.key()));
            }
        }

        if (configProvider.isTestModeEnabled()) {
            configProvider = configProvider.withTestingServices(testingServices);
        }

        Integer sourceParallelism = configProvider.getSourceParallelism().orElse(null);

        // Create a Source depending on the boundedness.
        return new BigQueryDynamicTableSource(
                configProvider.toBigQueryReadOptions(),
                context.getPhysicalRowDataType(),
                sourceParallelism);
    }

    static void setTestingServices(SerializableSupplier<BigQueryServices> testingServices) {
        BigQueryDynamicTableFactory.testingServices = testingServices;
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);

        BigQueryTableConfigurationProvider configProvider =
                new BigQueryTableConfigurationProvider(helper.getOptions());
        helper.validate();

        if (configProvider.isTestModeEnabled()) {
            configProvider = configProvider.withTestingServices(testingServices);
        }

        return new BigQueryDynamicTableSink(
                configProvider.translateBigQueryConnectOptions(),
                configProvider.getDeliveryGuarantee(),
                context.getPhysicalRowDataType().getLogicalType(),
                configProvider.getParallelism().orElse(null),
                configProvider.enableTableCreation(),
                configProvider.getPartitionField().orElse(null),
                configProvider.getPartitionType().orElse(null),
                configProvider.getPartitionExpirationMillis().orElse(null),
                configProvider.getClusteredFields().orElse(null),
                configProvider.getRegion().orElse(null),
                configProvider.fatalizeSerializer(),
                configProvider.isCdcEnabled(),
                configProvider.getCdcSequenceField().orElse(null),
                configProvider.getCdcPrimaryKeyColumns().orElse(null),
                configProvider.getCdcMaxStaleness().orElse(null),
                null,
                configProvider.getWriteMode(),
                configProvider.getTempGcsPath().orElse(null),
                configProvider.getTempProject().orElse(null),
                configProvider.getTempDataset().orElse(null),
                configProvider.getJobProject().orElse(null));
    }
}
