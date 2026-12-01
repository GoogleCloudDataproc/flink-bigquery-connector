/*
 * Copyright (C) 2024 Google Inc.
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

import org.apache.flink.table.api.TableDescriptor;

/**
 * Configurations for a BigQuery Table API Read.
 *
 * <p>Inherits {@link BigQueryTableConfig} for general options and defines read specific options.
 *
 * <p>Uses static inner builder to initialize new instances.
 */
public class BigQueryReadTableConfig extends BigQueryTableConfig {

    private final Integer limit;
    private final String rowRestriction;
    private final String columnProjection;
    private final Integer maxStreamCount;
    private final Integer preferredMinStreamCount;
    private final Integer avroProjectedBatchSize;
    private final Long snapshotTimestamp;
    private final Boolean viewsEnabled;
    private final String materializationProject;
    private final String materializationDataset;
    private final Integer materializationExpirationHours;
    private final String billingProject;

    BigQueryReadTableConfig(
            String project,
            String quotaProjectId,
            String dataset,
            String table,
            String credentialAccessToken,
            String credentialFile,
            String credentialKey,
            Boolean testMode,
            String columnProjection,
            Integer maxStreamCount,
            Integer preferredMinStreamCount,
            String rowRestriction,
            Integer limit,
            Long snapshotTimestamp,
            Boolean viewsEnabled,
            String materializationProject,
            String materializationDataset,
            Integer materializationExpirationHours,
            String billingProject,
            Integer avroProjectedBatchSize) {
        super(
                project,
                quotaProjectId,
                dataset,
                table,
                credentialAccessToken,
                credentialFile,
                credentialKey,
                testMode);

        this.columnProjection = columnProjection;
        this.rowRestriction = rowRestriction;
        this.limit = limit;
        this.maxStreamCount = maxStreamCount;
        this.preferredMinStreamCount = preferredMinStreamCount;
        this.snapshotTimestamp = snapshotTimestamp;
        this.viewsEnabled = viewsEnabled;
        this.materializationProject = materializationProject;
        this.materializationDataset = materializationDataset;
        this.materializationExpirationHours = materializationExpirationHours;
        this.billingProject = billingProject;
        this.avroProjectedBatchSize = avroProjectedBatchSize;
    }

    public static BigQueryReadTableConfig.Builder newBuilder() {
        return new BigQueryReadTableConfig.Builder();
    }

    @Override
    public TableDescriptor updateTableDescriptor(TableDescriptor tableDescriptor) {
        tableDescriptor = super.updateTableDescriptor(tableDescriptor);
        TableDescriptor.Builder tableDescriptorBuilder = tableDescriptor.toBuilder();
        if (this.limit != null) {
            tableDescriptorBuilder.option(BigQueryConnectorOptions.LIMIT, this.limit);
        }
        if (this.maxStreamCount != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.MAX_STREAM_COUNT, this.maxStreamCount);
        }
        if (this.preferredMinStreamCount != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT,
                    this.preferredMinStreamCount);
        }
        if (this.columnProjection != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.COLUMNS_PROJECTION, this.columnProjection);
        }
        if (this.rowRestriction != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.ROW_RESTRICTION, this.rowRestriction);
        }
        if (this.snapshotTimestamp != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.SNAPSHOT_TIMESTAMP, this.snapshotTimestamp);
        }
        if (this.viewsEnabled != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.VIEWS_ENABLED, this.viewsEnabled);
        }
        if (this.materializationProject != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.MATERIALIZATION_PROJECT, this.materializationProject);
        }
        if (this.materializationDataset != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.MATERIALIZATION_DATASET, this.materializationDataset);
        }
        if (this.materializationExpirationHours != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.MATERIALIZATION_EXPIRATION_HOURS,
                    this.materializationExpirationHours);
        }
        if (this.billingProject != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.BILLING_PROJECT, this.billingProject);
        }
        if (this.avroProjectedBatchSize != null) {
            tableDescriptorBuilder.option(
                    BigQueryConnectorOptions.AVRO_PROJECTED_BATCH_SIZE,
                    this.avroProjectedBatchSize);
        }
        return tableDescriptorBuilder.build();
    }

    /** Builder for BigQueryReadTableConfig. */
    public static class Builder extends BigQueryTableConfig.Builder {

        private Integer limit;
        private String rowRestriction;

        private String columnProjection;
        private Integer maxStreamCount;
        private Integer preferredMinStreamCount;
        private Integer avroProjectedBatchSize;
        private Long snapshotTimestamp;
        private Boolean viewsEnabled;
        private String materializationProject;
        private String materializationDataset;
        private Integer materializationExpirationHours;
        private String billingProject;

        @Override
        public BigQueryReadTableConfig.Builder project(String project) {
            super.project = project;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder quotaProjectId(String quotaProjectId) {
            super.quotaProjectId = quotaProjectId;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder dataset(String dataset) {
            super.dataset = dataset;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder table(String table) {
            super.table = table;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder credentialAccessToken(String credentialAccessToken) {
            super.credentialAccessToken = credentialAccessToken;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder credentialKey(String credentialKey) {
            super.credentialKey = credentialKey;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder credentialFile(String credentialFile) {
            super.credentialFile = credentialFile;
            return this;
        }

        @Override
        public BigQueryReadTableConfig.Builder testMode(Boolean testMode) {
            super.testMode = testMode;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] Integer value indicating the maximum number of
         * rows/records to be read from source. <br>
         * Default: -1 - Reads all rows from the source table.
         */
        public BigQueryReadTableConfig.Builder limit(Integer limit) {
            this.limit = limit;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] String value indicating any filter or restriction on the
         * rows to be read from the source. <br>
         * Default: None - No filter/restriction on the rows read.
         */
        public BigQueryReadTableConfig.Builder rowRestriction(String rowRestriction) {
            this.rowRestriction = rowRestriction;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] String value indicating any the columns to be included as
         * part of the data retrieved from the source. <br>
         * Default: None - All columns are included.
         */
        public BigQueryReadTableConfig.Builder columnProjection(String columnProjection) {
            this.columnProjection = columnProjection;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] Integer value indicating the maximum number of streams
         * used to read from the underlying source table.<br>
         * Default: 0 - BigQuery decides the optimal amount.
         */
        public BigQueryReadTableConfig.Builder maxStreamCount(Integer maxStreamCount) {
            this.maxStreamCount = maxStreamCount;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] Integer value enabling projected, incremental Avro
         * decoding, with at most this many decoded rows per fetch. The decoder skips the fields
         * outside the projected columns. Values above 10000 log a memory-use warning but are not
         * rejected. <br>
         * Default: 0 - The existing decoder and fetch behavior are used.
         */
        public BigQueryReadTableConfig.Builder avroProjectedBatchSize(
                Integer avroProjectedBatchSize) {
            this.avroProjectedBatchSize = avroProjectedBatchSize;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] Integer value indicating the minimum number of streams the
         * read session should ask BigQuery for, whatever the max stream count is. <br>
         * Default: None - the max stream count decides it; 0 asks for no preferred minimum.
         */
        public BigQueryReadTableConfig.Builder preferredMinStreamCount(
                Integer preferredMinStreamCount) {
            this.preferredMinStreamCount = preferredMinStreamCount;
            return this;
        }

        /**
         * [OPTIONAL, Read Configuration] Long value indicating the millis since epoch for the
         * underlying table snapshot. Connector would read records from this snapshot instance
         * table. <br>
         * Default: latest snapshot is read.
         */
        public BigQueryReadTableConfig.Builder snapshotTimestamp(Long snapshotTimestamp) {
            this.snapshotTimestamp = snapshotTimestamp;
            return this;
        }

        public BigQueryReadTableConfig.Builder viewsEnabled(Boolean viewsEnabled) {
            this.viewsEnabled = viewsEnabled;
            return this;
        }

        public BigQueryReadTableConfig.Builder materializationProject(
                String materializationProject) {
            this.materializationProject = materializationProject;
            return this;
        }

        public BigQueryReadTableConfig.Builder materializationDataset(
                String materializationDataset) {
            this.materializationDataset = materializationDataset;
            return this;
        }

        public BigQueryReadTableConfig.Builder materializationExpirationHours(
                Integer materializationExpirationHours) {
            this.materializationExpirationHours = materializationExpirationHours;
            return this;
        }

        public BigQueryReadTableConfig.Builder billingProject(String billingProject) {
            this.billingProject = billingProject;
            return this;
        }

        public BigQueryReadTableConfig build() {
            return new BigQueryReadTableConfig(
                    project,
                    quotaProjectId,
                    dataset,
                    table,
                    credentialAccessToken,
                    credentialFile,
                    credentialKey,
                    testMode,
                    columnProjection,
                    maxStreamCount,
                    preferredMinStreamCount,
                    rowRestriction,
                    limit,
                    snapshotTimestamp,
                    viewsEnabled,
                    materializationProject,
                    materializationDataset,
                    materializationExpirationHours,
                    billingProject,
                    avroProjectedBatchSize);
        }
    }
}
