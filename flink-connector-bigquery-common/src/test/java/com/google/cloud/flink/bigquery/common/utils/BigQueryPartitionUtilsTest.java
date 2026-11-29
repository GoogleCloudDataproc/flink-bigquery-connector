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

package com.google.cloud.flink.bigquery.common.utils;

import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.flink.bigquery.fakes.StorageClientFaker;
import com.google.cloud.flink.bigquery.services.TablePartitionInfo;
import com.google.cloud.flink.bigquery.services.TablePartitionInfo.PartitionType;
import org.assertj.core.api.Assertions;
import org.junit.Test;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** */
public class BigQueryPartitionUtilsTest {

    @Test
    public void testConcurrentPartitionListing() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> tasks = new ArrayList<>();
        try {
            for (int worker = 0; worker < 8; worker++) {
                final int year = 2020 + worker;
                tasks.add(
                        executor.submit(
                                () -> {
                                    start.await();
                                    for (int iteration = 0; iteration < 500; iteration++) {
                                        for (String suffix :
                                                new String[] {"", "06", "0628", "062823"}) {
                                            String expected =
                                                    year
                                                            + (suffix.isEmpty()
                                                                    ? "-01-01"
                                                                    : suffix.length() == 2
                                                                            ? "-06-01"
                                                                            : suffix.length() == 4
                                                                                    ? "-06-28"
                                                                                    : "-06-28 23:00:00");
                                            Assertions.assertThat(
                                                            BigQueryPartitionUtils
                                                                    .partitionValuesFromIdAndDataType(
                                                                            Collections
                                                                                    .singletonList(
                                                                                            year
                                                                                                    + suffix),
                                                                            StandardSQLTypeName
                                                                                    .TIMESTAMP))
                                                    .containsExactly(expected);
                                        }
                                    }
                                    return null;
                                }));
            }
            start.countDown();
            for (Future<?> task : tasks) {
                task.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentDatePartitionRestrictions() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> tasks = new ArrayList<>();
        try {
            for (int worker = 0; worker < 8; worker++) {
                final int year = 2020 + worker;
                tasks.add(
                        executor.submit(
                                () -> {
                                    start.await();
                                    for (int iteration = 0; iteration < 500; iteration++) {
                                        assertDateRestriction(
                                                PartitionType.DAY,
                                                year + "-06-28",
                                                year + "-06-28",
                                                year + "-06-29");
                                        assertDateRestriction(
                                                PartitionType.MONTH,
                                                year + "-06-01",
                                                year + "-06-01",
                                                year + "-07-01");
                                        assertDateRestriction(
                                                PartitionType.YEAR,
                                                year + "-01-01",
                                                year + "-01-01",
                                                (year + 1) + "-01-01");
                                    }
                                    return null;
                                }));
            }
            start.countDown();
            for (Future<?> task : tasks) {
                task.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static void assertDateRestriction(
            PartitionType partitionType, String value, String lower, String upper) {
        Assertions.assertThat(
                        BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                                Optional.of(
                                        new TablePartitionInfo(
                                                "dragon",
                                                partitionType,
                                                StandardSQLTypeName.DATE,
                                                Instant.now())),
                                "dragon",
                                value))
                .isEqualTo(String.format("dragon >= '%s' AND dragon < '%s'", lower, upper));
    }

    @Test
    public void testPartitionHour() {
        List<String> partitionIds = Arrays.asList("2023062822", "2023062823");
        // ISO formatted dates as single quote string literals at the beginning of the hour.
        List<String> expectedValues = Arrays.asList("2023-06-28 22:00:00", "2023-06-28 23:00:00");
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.TIMESTAMP);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionDay() {
        List<String> partitionIds = Arrays.asList("20230628", "20230628");
        // ISO formatted dates as single quote string literals.
        List<String> expectedValues = Arrays.asList("2023-06-28", "2023-06-28");
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.DATETIME);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionMonth() {
        List<String> partitionIds = Arrays.asList("202306", "202307");
        // ISO formatted dates as single quote string literals
        List<String> expectedValues = Arrays.asList("2023-06-01", "2023-07-01");
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.DATE);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionYear() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        // ISO formatted dates as single quote string literals
        List<String> expectedValues = Arrays.asList("2023-01-01", "2022-01-01");
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.TIMESTAMP);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionInteger() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        // ISO formatted dates as single quote string literals
        List<String> expectedValues = Arrays.asList("2023", "2022");
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.INT64);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionWithOnlyNull() {
        List<String> partitionIds = Collections.singletonList("__NULL__");
        List<String> expectedValues = Collections.singletonList(null);
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.TIMESTAMP);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionHourWithNull() {
        List<String> partitionIds = Arrays.asList("2023062822", "2023062823", "__NULL__");
        // ISO formatted dates plus null for the __NULL__ partition
        List<String> expectedValues =
                Arrays.asList("2023-06-28 22:00:00", "2023-06-28 23:00:00", null);
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.TIMESTAMP);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test
    public void testPartitionIntegerWithNull() {
        List<String> partitionIds = Arrays.asList("2023", "2022", "__NULL__");
        List<String> expectedValues = Arrays.asList("2023", "2022", null);
        List<String> values =
                BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                        partitionIds, StandardSQLTypeName.INT64);

        Assertions.assertThat(values).isEqualTo(expectedValues);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testPartitionWithOnlyWithUnpartitionedThrowsError() {
        List<String> partitionIds = Collections.singletonList("__UNPARTITIONED__");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.TIMESTAMP);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testPartitionHourWithUnpartitionedThrowsError() {
        List<String> partitionIds = Arrays.asList("2023062822", "__UNPARTITIONED__");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.TIMESTAMP);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testPartitionIntegerWithUnpartitionedThrowsError() {
        List<String> partitionIds = Arrays.asList("2023", "__UNPARTITIONED__");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.INT64);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongTemporalPartition() {
        List<String> partitionIds = Arrays.asList("202308101112");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.TIMESTAMP);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongArrayPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.ARRAY);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongStructPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.STRUCT);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongJsonPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.JSON);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongGeoPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.GEOGRAPHY);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongBigNumPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.BIGNUMERIC);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongBoolPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.BOOL);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongBytesPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.BYTES);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongFloatPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.FLOAT64);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongStringPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.STRING);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongTimePartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.TIME);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongIntervalPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.INTERVAL);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testWrongNumericPartition() {
        List<String> partitionIds = Arrays.asList("2023", "2022");
        BigQueryPartitionUtils.partitionValuesFromIdAndDataType(
                partitionIds, StandardSQLTypeName.NUMERIC);
    }

    @Test
    public void testPartitionValueInteger() {
        Assertions.assertThat(
                        BigQueryPartitionUtils.partitionValueToValueGivenType(
                                "2023", StandardSQLTypeName.INT64))
                .isEqualTo("2023");
    }

    @Test
    public void testPartitionValueDate() {
        Assertions.assertThat(
                        BigQueryPartitionUtils.partitionValueToValueGivenType(
                                "2023", StandardSQLTypeName.DATE))
                .isEqualTo("'2023'");
    }

    @Test
    public void testPartitionValueDateTime() {
        Assertions.assertThat(
                        BigQueryPartitionUtils.partitionValueToValueGivenType(
                                "2023", StandardSQLTypeName.DATETIME))
                .isEqualTo("'2023'");
    }

    @Test
    public void testPartitionValueTimestamp() {
        Assertions.assertThat(
                        BigQueryPartitionUtils.partitionValueToValueGivenType(
                                "2023", StandardSQLTypeName.TIMESTAMP))
                .isEqualTo("'2023'");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testPartitionValueFailsWithOtherType() {
        Assertions.assertThat(
                        BigQueryPartitionUtils.partitionValueToValueGivenType(
                                "2023", StandardSQLTypeName.NUMERIC))
                .isEqualTo("'2023'");
    }

    @Test
    public void testRetrievePartitionColumnType() {
        StandardSQLTypeName retrieved =
                BigQueryPartitionUtils.retrievePartitionColumnType(
                        StorageClientFaker.SIMPLE_BQ_TABLE_SCHEMA, "ts");

        Assertions.assertThat(retrieved).isEqualTo(StandardSQLTypeName.TIMESTAMP);
    }

    @Test(expected = IllegalStateException.class)
    public void testRetrieveTypeOfNonExistentColumn() {
        BigQueryPartitionUtils.retrievePartitionColumnType(
                StorageClientFaker.SIMPLE_BQ_TABLE_SCHEMA, "address");
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoEmpty() {
        String expected = "dragon = verde";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.empty(), "dragon", "verde");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoInteger() {
        String expected = "dragon = 5";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.INT_RANGE,
                                        StandardSQLTypeName.INT64,
                                        Instant.now())),
                        "dragon",
                        "5");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoDateDay() {
        String expected = "dragon >= '2023-01-02' AND dragon < '2023-01-03'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.DAY,
                                        StandardSQLTypeName.DATE,
                                        Instant.now())),
                        "dragon",
                        "2023-01-02");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoDateMonth() {
        String expected = "dragon >= '2023-01-01' AND dragon < '2023-02-01'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.MONTH,
                                        StandardSQLTypeName.DATE,
                                        Instant.now())),
                        "dragon",
                        "2023-01-01");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoDateYear() {
        String expected = "dragon >= '2023-01-01' AND dragon < '2024-01-01'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.YEAR,
                                        StandardSQLTypeName.DATE,
                                        Instant.now())),
                        "dragon",
                        "2023-01-01");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoTimestampHour() {
        String expected = "dragon >= '2023-01-01 03:00:00' AND dragon < '2023-01-01 04:00:00'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.HOUR,
                                        StandardSQLTypeName.TIMESTAMP,
                                        Instant.now())),
                        "dragon",
                        "2023-01-01 03:00:00");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoTimestampDay() {
        String expected = "dragon >= '2023-01-01' AND dragon < '2023-01-02'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.DAY,
                                        StandardSQLTypeName.TIMESTAMP,
                                        Instant.now())),
                        "dragon",
                        "2023-01-01 03:00:00");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoTimestampMonth() {
        String expected = "dragon >= '2023-01-01' AND dragon < '2023-02-01'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.MONTH,
                                        StandardSQLTypeName.TIMESTAMP,
                                        Instant.now())),
                        "dragon",
                        "2023-01-01 03:00:00");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoTimestampYear() {
        String expected = "dragon >= '2023-01-01' AND dragon < '2024-01-01'";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.YEAR,
                                        StandardSQLTypeName.TIMESTAMP,
                                        Instant.now())),
                        "dragon",
                        "2023-01-01 03:00:00");

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testFormatPartitionRestrictionBasedOnInfoNullValue() {
        String expected = "dragon IS NULL";
        String actual =
                BigQueryPartitionUtils.formatPartitionRestrictionBasedOnInfo(
                        Optional.of(
                                new TablePartitionInfo(
                                        "dragon",
                                        PartitionType.DAY,
                                        StandardSQLTypeName.TIMESTAMP,
                                        Instant.now())),
                        "dragon",
                        null);

        Assertions.assertThat(actual).isEqualTo(expected);
    }

    private Instant tsStringToInstant(String ts) {
        try {
            return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss zzz").parse(ts).toInstant();
        } catch (ParseException e) {
            throw new IllegalStateException(
                    "Invalid date format in test. This should never happen!");
        }
    }
}
