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
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.flink.bigquery.source.config;

import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.common.config.CredentialsOptions;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.UnaryOperator;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

/** Tests for {@link BigQueryReadOptions}. */
public class BigQueryReadOptionsTest {

    @Test(expected = IllegalStateException.class)
    public void rejectsNegativeProjectedAvroBatchSize() {
        optionsBuilder().setAvroProjectedBatchSize(-1).build();
    }

    @Test
    public void acceptsProjectedAvroBatchSizeAboveWarningThreshold() {
        BigQueryReadOptions options =
                optionsBuilder()
                        .setAvroProjectedBatchSize(
                                BigQueryReadOptions.AVRO_PROJECTED_BATCH_SIZE_WARNING_THRESHOLD + 1)
                        .build();

        assertThat(options.getAvroProjectedBatchSize())
                .isEqualTo(BigQueryReadOptions.AVRO_PROJECTED_BATCH_SIZE_WARNING_THRESHOLD + 1);
    }

    @Test
    public void preferredMinimumOverridesOnlyTheMinimum() {
        assertStreamCounts(20, null, 20, 20);
        assertStreamCounts(0, null, 400, 12);
        assertStreamCounts(1, null, 1, 1);
        assertStreamCounts(20, 1, 20, 1);
        assertStreamCounts(0, 1, 400, 1);
        assertStreamCounts(20, 0, 20, 0);
    }

    private static void assertStreamCounts(
            int max, Integer preferredMin, int expectedMax, int expectedMin) {
        BigQueryReadOptions options =
                optionsBuilder()
                        .setParallelism(4)
                        .setMaxStreamCount(max)
                        .setPreferredMinStreamCount(preferredMin)
                        .build();
        assertThat(options.getEffectiveMaxStreamCount()).isEqualTo(expectedMax);
        assertThat(options.getEffectivePreferredMinStreamCount()).isEqualTo(expectedMin);
        assertThat(options.toBuilder().build()).isEqualTo(options);
        assertThat(options.toBuilder().build().getPreferredMinStreamCount())
                .isEqualTo(preferredMin);
    }

    @Test
    public void preferredMinimumParticipatesInEqualityAndHashCode() {
        BigQueryReadOptions absent = optionsBuilder().build();
        BigQueryReadOptions zero = optionsBuilder().setPreferredMinStreamCount(0).build();
        BigQueryReadOptions one = optionsBuilder().setPreferredMinStreamCount(1).build();
        assertThat(absent).isNotEqualTo(zero);
        assertThat(zero).isNotEqualTo(one);
        assertThat(one.toBuilder().build().hashCode()).isEqualTo(one.hashCode());
    }

    @Test
    public void rejectsPreferredMinimumAboveDerivedMaximumOnceParallelismIsKnown() {
        BigQueryReadOptions options =
                optionsBuilder().setParallelism(1).setPreferredMinStreamCount(500).build();

        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class, options::getEffectivePreferredMinStreamCount);
        assertThat(error)
                .hasMessageThat()
                .isEqualTo(
                        "The preferred min number of streams (500) should not exceed the effective"
                                + " max number of streams (100) at parallelism 1.");
    }

    @Test
    public void rejectsNegativePreferredMinimum() {
        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class,
                        () -> optionsBuilder().setPreferredMinStreamCount(-1).build());
        assertThat(error)
                .hasMessageThat()
                .isEqualTo("The preferred min number of streams (-1) should be zero or positive.");
    }

    @Test
    public void rejectsPreferredMinimumAboveExplicitMaximum() {
        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                optionsBuilder()
                                        .setMaxStreamCount(20)
                                        .setPreferredMinStreamCount(21)
                                        .build());
        assertThat(error)
                .hasMessageThat()
                .isEqualTo(
                        "The preferred min number of streams (21) should not exceed the max"
                                + " number of streams (20).");
    }

    @Test
    public void avroDecodePathsDefaultToEmptyAndTakePartInEquality() {
        BigQueryReadOptions defaults = optionsBuilder().build();
        assertThat(defaults.getAvroDecodePaths()).isEmpty();
        BigQueryReadOptions withPaths =
                defaults.toBuilder().setAvroDecodePaths(Arrays.asList("id")).build();
        BigQueryReadOptions samePaths =
                defaults.toBuilder()
                        .setAvroDecodePaths(new ArrayList<>(Arrays.asList("id")))
                        .build();
        assertThat(withPaths).isNotEqualTo(defaults);
        assertThat(withPaths).isEqualTo(samePaths);
        assertThat(withPaths.hashCode()).isEqualTo(samePaths.hashCode());
    }

    @Test
    public void projectedAvroPathsFallBackToTheColumnNames() {
        BigQueryReadOptions options =
                optionsBuilder().setColumnNames(Arrays.asList("id", "items")).build();
        assertThat(options.getProjectedAvroPaths()).containsExactly("id", "items").inOrder();
        options = options.toBuilder().setAvroDecodePaths(Arrays.asList("id", "items.keep")).build();
        assertThat(options.getProjectedAvroPaths()).containsExactly("id", "items.keep").inOrder();
    }

    @Test
    public void keepsACopyOfTheAvroDecodePaths() {
        List<String> paths = new ArrayList<>(Arrays.asList("id", "items.keep"));
        BigQueryReadOptions options = optionsBuilder().setAvroDecodePaths(paths).build();
        paths.add("items.drop");
        assertThat(options.getAvroDecodePaths()).containsExactly("id", "items.keep").inOrder();
        assertThrows(
                UnsupportedOperationException.class,
                () -> options.getAvroDecodePaths().add("items.drop"));
    }

    @Test
    public void rejectsNullAvroDecodePaths() {
        assertThrows(
                IllegalArgumentException.class,
                () -> optionsBuilder().setAvroDecodePaths(Arrays.asList("id", null)).build());
        assertThrows(NullPointerException.class, () -> optionsBuilder().setAvroDecodePaths(null));
    }

    private static BigQueryReadOptions.Builder optionsBuilder() {
        return BigQueryReadOptions.builder()
                .setBigQueryConnectOptions(
                        BigQueryConnectOptions.builder()
                                .setProjectId("project")
                                .setDataset("dataset")
                                .setTable("table")
                                .build());
    }

    // Runtime parallelism inference options.

    private static BigQueryReadOptions.Builder baseBuilder() throws IOException {
        return BigQueryReadOptions.builder()
                .setBigQueryConnectOptions(
                        BigQueryConnectOptions.builder()
                                .setProjectId("project")
                                .setDataset("dataset")
                                .setTable("table")
                                .setCredentialsOptions(CredentialsOptions.builder().build())
                                .build());
    }

    /** Options differing only in what {@code change} sets must be unequal and hash differently. */
    private static void assertDiscriminates(UnaryOperator<BigQueryReadOptions.Builder> change)
            throws IOException {
        BigQueryReadOptions base = baseBuilder().build();
        BigQueryReadOptions changed = change.apply(baseBuilder()).build();
        assertThat(baseBuilder().build()).isEqualTo(base);
        assertThat(changed).isNotEqualTo(base);
        assertThat(changed.hashCode()).isNotEqualTo(base.hashCode());
    }

    @Test
    public void testInferParallelismIsOnByDefault() throws IOException {
        assertThat(baseBuilder().build().getInferParallelism()).isTrue();
    }

    @Test
    public void testEqualsAndHashCodeDiscriminateTheInferenceOptions() throws IOException {
        // the planner relies on equals to tell sources apart
        assertDiscriminates(builder -> builder.setInferParallelism(false));
        assertDiscriminates(builder -> builder.setMaxInferredParallelism(6));
        assertDiscriminates(builder -> builder.setInferenceBytesPerReader(2L << 30));
    }

    private static void assertRejects(
            UnaryOperator<BigQueryReadOptions.Builder> change, String message) throws IOException {
        BigQueryReadOptions.Builder builder = change.apply(baseBuilder());
        IllegalStateException ex = assertThrows(IllegalStateException.class, builder::build);
        assertThat(ex).hasMessageThat().isEqualTo(message);
    }

    @Test
    public void testBuilderRejectsInvalidInferenceOptions() throws IOException {
        String positive = "The max inferred parallelism should be positive when set.";
        assertRejects(builder -> builder.setMaxInferredParallelism(0), positive);
        assertRejects(builder -> builder.setMaxInferredParallelism(-1), positive);
        assertRejects(
                builder -> builder.setInferenceBytesPerReader(-1L),
                "The inference bytes per reader should be zero or positive.");
        // 0 is the documented "use the scheduler's value"
        assertThat(
                        baseBuilder()
                                .setInferenceBytesPerReader(0L)
                                .build()
                                .getInferenceBytesPerReader())
                .isEqualTo(0L);
    }
}
