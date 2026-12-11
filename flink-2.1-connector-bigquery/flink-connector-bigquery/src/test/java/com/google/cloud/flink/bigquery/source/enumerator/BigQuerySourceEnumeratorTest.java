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

package com.google.cloud.flink.bigquery.source.enumerator;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;

import com.google.cloud.flink.bigquery.fakes.StorageClientFaker;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import com.google.cloud.flink.bigquery.source.split.BigQuerySourceSplit;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

/** Tests for {@link BigQuerySourceEnumerator}. */
public class BigQuerySourceEnumeratorTest {

    private BigQueryReadOptions readOptions;

    @Before
    public void beforeTest() throws IOException {
        this.readOptions =
                StorageClientFaker.createReadOptions(
                                0, 2, StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING)
                        .toBuilder()
                        .setParallelism(1)
                        .build();
    }

    @Test
    public void noMoreSplitsIsOnlySentToTheRequestingReader() throws Exception {
        BigQuerySourceEnumState seed = seedWithOneRemainingStream();

        try (MockSplitEnumeratorContext<BigQuerySourceSplit> ctx =
                new MockSplitEnumeratorContext<>(2)) {
            BigQuerySourceEnumerator enumerator =
                    new BigQuerySourceEnumerator(Boundedness.BOUNDED, ctx, readOptions, seed);
            enumerator.start();
            ctx.registerReader(new ReaderInfo(0, host(0)));
            ctx.registerReader(new ReaderInfo(1, host(1)));

            // Reader 0 picks up the only available split.
            enumerator.handleSplitRequest(0, host(0));
            // Reader 1 asks while reader 0 is still processing stream-0.
            enumerator.handleSplitRequest(1, host(1));

            // The requesting reader is told no-more-splits.
            assertThat(ctx.hasNoMoreSplits(1)).isTrue();

            // The reader that is still processing a split must NOT be signaled until it requests a
            // split
            assertThat(ctx.hasNoMoreSplits(0)).isFalse();
            enumerator.handleSplitRequest(0, host(0));
            assertThat(ctx.hasNoMoreSplits(0)).isTrue();
        }
    }

    @Test
    public void readerSignaledNoMoreSplitsIsNotAssignedOnPoolRefill() throws Exception {
        BigQuerySourceEnumState seed = seedWithOneRemainingStream();

        try (MockSplitEnumeratorContext<BigQuerySourceSplit> ctx =
                new MockSplitEnumeratorContext<>(2)) {
            BigQuerySourceEnumerator enumerator =
                    new BigQuerySourceEnumerator(Boundedness.BOUNDED, ctx, readOptions, seed);
            enumerator.start();
            ctx.registerReader(new ReaderInfo(0, host(0)));
            ctx.registerReader(new ReaderInfo(1, host(1)));

            // Reader 0 picks up the only split; reader 1 then requests and gets no-more-splits.
            enumerator.handleSplitRequest(0, host(0));
            SplitsAssignment<BigQuerySourceSplit> firstAssignment =
                    ctx.getSplitsAssignmentSequence().get(0);
            List<BigQuerySourceSplit> splitsAssignedToReader0 = firstAssignment.assignment().get(0);
            assertThat(splitsAssignedToReader0).hasSize(1);
            BigQuerySourceSplit returnedSplit = splitsAssignedToReader0.get(0);

            enumerator.handleSplitRequest(1, host(1));
            assertThat(ctx.hasNoMoreSplits(1)).isTrue();
            int assignmentsBeforeRefill = ctx.getSplitsAssignmentSequence().size();

            // Reader 0's subtask fails; its split comes back to the pool.
            enumerator.addSplitsBack(Collections.singletonList(returnedSplit), 0);

            // Next split-discovery tick runs assignSplits with a refilled pool.
            enumerator.notifySplits();

            // Reader 1 never re-requested, so it must not be assigned the returned split.
            assertThat(ctx.getSplitsAssignmentSequence()).hasSize(assignmentsBeforeRefill);
        }
    }

    /**
     * The stream request {@link BigQuerySourceEnumerator#readOptionsForParallelism} builds for a
     * vertex at {@code currentParallelism} whose source inferred {@code inferred} ({@code null}:
     * inference did not run or used its bound) with {@code maxStreamCount} configured.
     */
    private void assertStreamRequest(
            Integer inferred,
            int currentParallelism,
            int maxStreamCount,
            int expectedMax,
            int expectedPreferredMin) {
        BigQueryReadOptions options =
                BigQuerySourceEnumerator.readOptionsForParallelism(
                        readOptions.toBuilder().setMaxStreamCount(maxStreamCount).build(),
                        currentParallelism,
                        inferred);
        String inputs =
                String.format(
                        "inferred %s, parallelism %d, maxStreamCount %d",
                        inferred, currentParallelism, maxStreamCount);
        assertWithMessage(inputs).that(options.getParallelism()).isEqualTo(currentParallelism);
        assertWithMessage(inputs).that(options.getEffectiveMaxStreamCount()).isEqualTo(expectedMax);
        assertWithMessage(inputs)
                .that(options.getEffectivePreferredMinStreamCount())
                .isEqualTo(expectedPreferredMin);
    }

    @Test
    public void streamsAreRequestedPerInferredReader() {
        // (inferred, settled parallelism, maxStreamCount) -> (max, preferred min)
        // inference sized six readers: 3 streams each, as both max and min
        assertStreamRequest(6, 6, 0, 18, 18);
        // the scheduler clamped the vertex to 8 readers: 8 x 3, not 12 x 3
        assertStreamRequest(12, 8, 0, 24, 24);
        // the Storage Read API creates at most 1000 streams per session
        assertStreamRequest(400, 400, 0, 1000, 1000);
        assertStreamRequest(Integer.MAX_VALUE, Integer.MAX_VALUE, 0, 1000, 1000);
        // no inference, or inference that fell back to its bound: the pre-existing [3p, 100p]
        assertStreamRequest(null, 6, 0, 600, 18);
        // an explicit read.streams.max-count governs the session as before
        assertStreamRequest(6, 6, 9, 9, 9);
        assertStreamRequest(null, 6, 9, 9, 9);
    }

    @Test
    public void anExplicitPreferredMinimumSurvivesInference() {
        // read.streams.preferred-min-count = 1, the row-access-policy workaround: the inferred
        // maximum stands and the minimum stays 1
        BigQueryReadOptions one =
                BigQuerySourceEnumerator.readOptionsForParallelism(
                        readOptions.toBuilder().setPreferredMinStreamCount(1).build(), 6, 6);
        assertThat(one.getEffectiveMaxStreamCount()).isEqualTo(18);
        assertThat(one.getEffectivePreferredMinStreamCount()).isEqualTo(1);
        // a minimum above the inferred 3 x 6 raises the maximum to it instead of failing
        BigQueryReadOptions fifty =
                BigQuerySourceEnumerator.readOptionsForParallelism(
                        readOptions.toBuilder().setPreferredMinStreamCount(50).build(), 6, 6);
        assertThat(fifty.getEffectiveMaxStreamCount()).isEqualTo(50);
        assertThat(fifty.getEffectivePreferredMinStreamCount()).isEqualTo(50);
    }

    private static String host(int subtaskId) {
        return "host-" + subtaskId;
    }

    private BigQuerySourceEnumState seedWithOneRemainingStream() {
        return new BigQuerySourceEnumState(
                Collections.emptyList(),
                Collections.singletonList("stream-0"),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyMap(),
                true);
    }
}
