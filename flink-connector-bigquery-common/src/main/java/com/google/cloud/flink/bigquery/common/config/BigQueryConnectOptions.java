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

package com.google.cloud.flink.bigquery.common.config;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.util.function.SerializableSupplier;

import com.google.auto.value.AutoValue;
import com.google.auto.value.extension.serializable.SerializableAutoValue;
import com.google.cloud.flink.bigquery.services.BigQueryServices;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

/** BigQuery client connection configuration. */
@AutoValue
@SerializableAutoValue
@PublicEvolving
public abstract class BigQueryConnectOptions implements Serializable {

    public abstract String getProjectId();

    public abstract String getDataset();

    public abstract String getTable();

    @Nullable
    public abstract CredentialsOptions getCredentialsOptions();

    @Nullable
    public abstract SerializableSupplier<BigQueryServices> getTestingBigQueryServices();

    public abstract Boolean getViewsEnabled();

    public abstract Integer getMaterializedTableExpirationHours();

    @Nullable
    public abstract String getMaterializationProject();

    @Nullable
    public abstract String getMaterializationDataset();

    @Nullable
    public abstract String getBillingProject();

    /** Customization of the StreamWriters of the Storage Write API sink. */
    @Nullable
    public abstract StreamWriterCustomizer getStreamWriterCustomizer();

    @Override
    public final String toString() {
        return String.format(
                "[project : %s, dataset : %s, table : %s]",
                getProjectId(), getDataset(), getTable());
    }

    @Override
    public final int hashCode() {
        int hash = 5;
        hash = 61 * hash + Objects.hashCode(getProjectId());
        hash = 61 * hash + Objects.hashCode(getDataset());
        hash = 61 * hash + Objects.hashCode(getTable());
        hash = 61 * hash + Objects.hashCode(getCredentialsOptions());
        return hash;
    }

    @Override
    public final boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        final BigQueryConnectOptions other = (BigQueryConnectOptions) obj;
        return Objects.equals(this.getProjectId(), other.getProjectId())
                && Objects.equals(this.getDataset(), other.getDataset())
                && Objects.equals(this.getTable(), other.getTable())
                && Objects.equals(this.getCredentialsOptions(), other.getCredentialsOptions());
    }

    /**
     * Creates a builder for the instance.
     *
     * @return A Builder instance.
     */
    public static Builder builder() {
        return new AutoValue_BigQueryConnectOptions.Builder()
                .setCredentialsOptions(CredentialsOptions.builder().build())
                .setViewsEnabled(false)
                .setMaterializedTableExpirationHours(24)
                .setMaterializationProject(null)
                .setMaterializationDataset(null)
                .setBillingProject(null);
    }

    public static Builder builderForQuerySource() {
        return new AutoValue_BigQueryConnectOptions.Builder()
                .setCredentialsOptions(CredentialsOptions.builder().build())
                .setProjectId("")
                .setDataset("")
                .setTable("")
                .setViewsEnabled(false)
                .setMaterializedTableExpirationHours(24)
                .setMaterializationProject(null)
                .setMaterializationDataset(null)
                .setBillingProject(null);
    }

    /**
     * Transforms the instance into a builder instance for property modification.
     *
     * @return A {@link Builder} instance for the type.
     */
    public abstract Builder toBuilder();

    /** Builder class for BigQueryConnectOptions. */
    @AutoValue.Builder
    public abstract static class Builder {
        /**
         * Sets the project for the BigQuery resource.
         *
         * @param projectId A GCP project name
         * @return A BigQueryConnectOptions builder instance
         */
        public abstract Builder setProjectId(String projectId);

        /**
         * Sets the dataset for the BigQuery resource.
         *
         * @param dataset A BigQuery dataset name
         * @return A BigQueryConnectOptions builder instance
         */
        public abstract Builder setDataset(String dataset);

        /**
         * Sets the BigQuery table resource name.
         *
         * @param table A BigQuery table name
         * @return A BigQueryConnectOptions builder instance
         */
        public abstract Builder setTable(String table);

        /**
         * Sets the GCP credentials options.
         *
         * @param options A credentials option instance.
         * @return A BigQueryConnectOptions builder instance
         */
        public abstract Builder setCredentialsOptions(CredentialsOptions options);

        /**
         * Sets a testing implementation for the BigQuery services, needs to be supplied in runtime
         * to avoid serialization problems.
         *
         * @param bqServices An test instance of the {@link BigQueryServices} class.
         * @return A BigQueryConnectOptions builder instance
         */
        public abstract Builder setTestingBigQueryServices(
                SerializableSupplier<BigQueryServices> bqServices);

        public abstract Builder setViewsEnabled(Boolean viewsEnabled);

        public abstract Builder setMaterializedTableExpirationHours(Integer hours);

        public abstract Builder setMaterializationProject(@Nullable String materializationProject);

        public abstract Builder setMaterializationDataset(@Nullable String materializationDataset);

        public abstract Builder setBillingProject(@Nullable String billingProject);

        /**
         * Sets a customizer for the StreamWriters of the Storage Write API sink, for instance to
         * set the default missing value interpretation or the compression. It is not considered by
         * {@code equals} and {@code hashCode}.
         *
         * @param customizer The customizer, or null to keep the connector settings.
         * @return A BigQueryConnectOptions builder instance
         */
        public abstract Builder setStreamWriterCustomizer(
                @Nullable StreamWriterCustomizer customizer);

        /**
         * Creates the BigQueryConnectOptions object.
         *
         * @return the options instance.
         */
        public abstract BigQueryConnectOptions build();
    }
}
