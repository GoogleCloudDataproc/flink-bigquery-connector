/*
 * Copyright (C) 2026 Google Inc.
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

import org.apache.flink.configuration.Configuration;

import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import org.junit.Test;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

/** Tests for {@link BigQueryTableConfigurationProvider}'s preferred minimum stream count. */
public class BigQueryTableConfigurationProviderTest {

    @Test
    public void nullFlinkConfigurationIsRejectedInsteadOfDroppingTheDefault() {
        NullPointerException error =
                assertThrows(
                        NullPointerException.class,
                        () -> new BigQueryTableConfigurationProvider(tableConfiguration(), null));
        assertThat(error).hasMessageThat().contains("Flink configuration");
    }

    @Test
    public void preferredMinStreamCountIsAbsentWithoutEitherConfiguration() {
        assertThat(tableOptions().toBigQueryReadOptions().getPreferredMinStreamCount()).isNull();
        assertThat(
                        new BigQueryTableConfigurationProvider(
                                        tableConfiguration(), new Configuration())
                                .toBigQueryReadOptions()
                                .getPreferredMinStreamCount())
                .isNull();
    }

    @Test
    public void globalPreferredMinStreamCountAppliesAndKeepsTheMaxStreamCount() {
        Configuration flinkConfig = new Configuration();
        flinkConfig.set(BigQueryConnectorOptions.TABLE_EXEC_PREFERRED_MIN_STREAM_COUNT, 1);
        Configuration tableConfig = tableConfiguration();
        tableConfig.set(BigQueryConnectorOptions.MAX_STREAM_COUNT, 20);

        BigQueryReadOptions readOptions =
                new BigQueryTableConfigurationProvider(tableConfig, flinkConfig)
                        .toBigQueryReadOptions();

        assertThat(readOptions.getMaxStreamCount()).isEqualTo(20);
        assertThat(readOptions.getPreferredMinStreamCount()).isEqualTo(1);
    }

    @Test
    public void tablePreferredMinStreamCountWinsOverTheGlobalOne() {
        Configuration flinkConfig = new Configuration();
        flinkConfig.set(BigQueryConnectorOptions.TABLE_EXEC_PREFERRED_MIN_STREAM_COUNT, 5);
        Configuration tableConfig = tableConfiguration();
        tableConfig.set(BigQueryConnectorOptions.PREFERRED_MIN_STREAM_COUNT, 2);

        assertThat(
                        new BigQueryTableConfigurationProvider(tableConfig, flinkConfig)
                                .toBigQueryReadOptions()
                                .getPreferredMinStreamCount())
                .isEqualTo(2);
    }

    private static BigQueryTableConfigurationProvider tableOptions() {
        return new BigQueryTableConfigurationProvider(tableConfiguration());
    }

    private static Configuration tableConfiguration() {
        Configuration tableConfig = new Configuration();
        tableConfig.set(BigQueryConnectorOptions.PROJECT, "project");
        tableConfig.set(BigQueryConnectorOptions.DATASET, "dataset");
        tableConfig.set(BigQueryConnectorOptions.TABLE, "table");
        return tableConfig;
    }
}
