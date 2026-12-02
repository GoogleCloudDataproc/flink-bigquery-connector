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

package com.google.cloud.flink.bigquery.source.split.assigner;

import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.fakes.StorageClientFaker;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import com.google.cloud.flink.bigquery.source.enumerator.BigQuerySourceEnumState;
import com.google.cloud.flink.bigquery.source.split.BigQuerySourceSplit;
import com.google.common.truth.Truth8;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;

import static com.google.common.truth.Truth.assertThat;

/** */
public class BigQuerySourceSplitAssignerTest {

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
    public void testBoundedAssignment() {
        // initialize the assigner with default options since we are faking the bigquery services
        BigQuerySourceSplitAssigner assigner =
                BigQuerySourceSplitAssigner.createBounded(
                        this.readOptions, BigQuerySourceEnumState.initialState());
        // request the retrieval of the bigquery table info
        assigner.openAndDiscoverSplits();

        // should retrieve the first split representing the firt stream
        Optional<BigQuerySourceSplit> maybeSplit = assigner.getNext();
        Truth8.assertThat(maybeSplit).isPresent();
        // should retrieve the second split representing the second stream
        maybeSplit = assigner.getNext();
        Truth8.assertThat(maybeSplit).isPresent();
        BigQuerySourceSplit split = maybeSplit.get();
        // no more splits should be available
        maybeSplit = assigner.getNext();
        Truth8.assertThat(maybeSplit).isEmpty();
        assertThat(assigner.noMoreSplits()).isTrue();
        // lets check on the enum state
        BigQuerySourceEnumState state = assigner.snapshotState(0);
        assertThat(state.getRemaniningTableStreams()).isEmpty();
        assertThat(state.getRemainingSourceSplits()).isEmpty();
        // add some splits back
        assigner.addSplitsBack(Arrays.asList(split));
        // check again on the enum state
        state = assigner.snapshotState(0);
        assertThat(state.getRemaniningTableStreams()).isEmpty();
        assertThat(state.getRemainingSourceSplits()).isNotEmpty();
        // empty it again and check
        assigner.getNext();
        maybeSplit = assigner.getNext();
        Truth8.assertThat(maybeSplit).isEmpty();
        assertThat(assigner.noMoreSplits()).isTrue();
    }

    @Test
    public void
            testOptimizeStreamCountSetsMaxToHundredTimesAndPreferredMinToThreeTimesParallelism() {
        assertStreamCounts(0, 1, 100, 3);
        assertStreamCounts(0, 2, 200, 6);
        assertStreamCounts(0, 4, 400, 12);
    }

    @Test
    public void testOptimizeReadStreamCountDisabledWhenMaxStreamCountSet() {
        // When max-count is explicitly set, optimization is skipped
        assertStreamCounts(20, 4, 20, 20);
    }

    @Test
    public void testPreferredMinStreamCountAbsentKeepsTheDerivedRequest() {
        assertStreamCounts(null, 0, 2, 200, 6);
        assertStreamCounts(null, 20, 4, 20, 20);
        assertStreamCounts(null, 1, 4, 1, 1);
    }

    @Test
    public void testPreferredMinStreamCountLowersTheMinimumOnly() {
        // a small preferred minimum under a max that stays as configured
        assertStreamCounts(1, 20, 4, 20, 1);
        // the max BigQuery derives is untouched as well
        assertStreamCounts(1, 0, 4, 400, 1);
        // 0 asks BigQuery for no preferred minimum, and leaves the max alone
        assertStreamCounts(0, 20, 4, 20, 0);
    }

    private void assertStreamCounts(
            int configuredMaxStreamCount,
            int parallelism,
            int expectedMaxStreamCount,
            int expectedPreferredMin) {
        assertStreamCounts(
                null,
                configuredMaxStreamCount,
                parallelism,
                expectedMaxStreamCount,
                expectedPreferredMin);
    }

    private void assertStreamCounts(
            Integer configuredPreferredMinStreamCount,
            int configuredMaxStreamCount,
            int parallelism,
            int expectedMaxStreamCount,
            int expectedPreferredMin) {
        StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient readClient =
                new StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient(
                        StorageClientFaker.fakeReadSession(
                                0, 2, StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING),
                        params -> StorageClientFaker.createRecordList(params));
        BigQueryConnectOptions connectOptions =
                StorageClientFaker.createConnectOptions(readClient, null);
        BigQueryReadOptions options =
                BigQueryReadOptions.builder()
                        .setBigQueryConnectOptions(connectOptions)
                        .setMaxStreamCount(configuredMaxStreamCount)
                        .setPreferredMinStreamCount(configuredPreferredMinStreamCount)
                        .setParallelism(parallelism)
                        .build();

        BigQuerySourceSplitAssigner assigner =
                BigQuerySourceSplitAssigner.createBounded(
                        options, BigQuerySourceEnumState.initialState());
        assigner.openAndDiscoverSplits();

        CreateReadSessionRequest request = readClient.getLastCreateReadSessionRequest();
        assertThat(request.getMaxStreamCount()).isEqualTo(expectedMaxStreamCount);
        assertThat(request.getPreferredMinStreamCount()).isEqualTo(expectedPreferredMin);
    }
}
