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

package com.google.cloud.flink.bigquery.source;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.DynamicFilteringInfo;
import org.apache.flink.api.connector.source.DynamicParallelismInference;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.lineage.DatasetConfigFacet;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageDatasetFacet;
import org.apache.flink.util.function.SerializableSupplier;

import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.fakes.StorageClientFaker;
import com.google.cloud.flink.bigquery.services.BigQueryServices;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import com.google.cloud.flink.bigquery.source.enumerator.BigQuerySourceEnumState;
import com.google.cloud.flink.bigquery.source.split.BigQuerySourceSplit;
import com.google.protobuf.Timestamp;
import org.apache.avro.generic.GenericRecord;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

/** Tests for {@link BigQuerySource}. */
public class BigQuerySourceTest {

    @Test
    public void testReadAvros() throws IOException {
        BigQueryReadOptions readOptions =
                StorageClientFaker.createReadOptions(
                        10, 2, StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING);
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(readOptions);
        TypeInformation<GenericRecord> expected =
                new GenericRecordAvroTypeInfo(StorageClientFaker.SIMPLE_AVRO_SCHEMA);
        assertThat(source.getDeserializationSchema().getProducedType()).isEqualTo(expected);
    }

    @Test
    public void testGetLineageVertex() throws IOException {
        BigQueryReadOptions readOptions =
                StorageClientFaker.createReadOptions(
                        10, 2, StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING);
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(readOptions);

        List<LineageDataset> datasets = source.getLineageVertex().datasets();
        assertThat(datasets).hasSize(1);
        LineageDataset dataset = datasets.get(0);
        assertThat(dataset.namespace()).isEqualTo("bigquery");
        assertThat(dataset.name()).isEqualTo("project.dataset.table");

        // The BigQuery coordinates are also published in a config facet so they survive the Table
        // planner overriding name() with the Flink object identifier for FlinkSQL jobs.
        LineageDatasetFacet facet = dataset.facets().get("bigquery");
        assertThat(facet).isInstanceOf(DatasetConfigFacet.class);
        Map<String, String> config = ((DatasetConfigFacet) facet).config();
        assertThat(config).containsEntry("project", "project");
        assertThat(config).containsEntry("dataset", "dataset");
        assertThat(config).containsEntry("table", "table");
    }

    private static DynamicParallelismInference.Context inferenceContext(
            int upperBound, long dataVolumePerTask) {
        return new DynamicParallelismInference.Context() {
            @Override
            public Optional<DynamicFilteringInfo> getDynamicFilteringInfo() {
                return Optional.empty();
            }

            @Override
            public int getParallelismInferenceUpperBound() {
                return upperBound;
            }

            @Override
            public long getDataVolumePerTask() {
                return dataVolumePerTask;
            }
        };
    }

    /**
     * Read options against a fake session that estimates {@code estimatedBytes}; inference is on,
     * as by default.
     */
    private static BigQueryReadOptions readOptionsEstimating(long estimatedBytes)
            throws IOException {
        return StorageClientFaker.createReadOptions(
                10,
                2,
                StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING,
                params -> StorageClientFaker.createRecordList(params),
                0D,
                -1,
                estimatedBytes);
    }

    /**
     * Infers against a fake session estimating {@code estimatedBytes}, with {@code bytesPerReader}
     * configured ({@code null}: the default) and the scheduler offering {@code dataVolumePerTask}
     * and {@code upperBound}, and checks the answer and what the source remembers for the
     * enumerator ({@code null}: nothing).
     */
    private static void assertInfers(
            long estimatedBytes,
            Long bytesPerReader,
            long dataVolumePerTask,
            int upperBound,
            int expected,
            Integer remembered)
            throws IOException {
        BigQueryReadOptions.Builder options = readOptionsEstimating(estimatedBytes).toBuilder();
        if (bytesPerReader != null) {
            options.setInferenceBytesPerReader(bytesPerReader);
        }
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(options.build());
        String inputs =
                String.format(
                        "%d bytes over %s per reader (scheduler: %d per task), bound %d",
                        estimatedBytes, bytesPerReader, dataVolumePerTask, upperBound);
        assertWithMessage(inputs)
                .that(source.inferParallelism(inferenceContext(upperBound, dataVolumePerTask)))
                .isEqualTo(expected);
        assertWithMessage(inputs)
                .that(source.lastInferredParallelism())
                .isEqualTo(Optional.ofNullable(remembered));
    }

    @Test
    public void testInferParallelismFromEstimatedBytes() throws IOException {
        // 10 GiB over the default 1 GiB per reader -> 10, under the scheduler's bound of 128; the
        // scheduler's 16 MiB avg-data-volume-per-task, a shuffle target, would have hit the bound
        assertInfers(10L << 30, null, 16L << 20, 128, 10, 10);
        // 10 GiB over 2 GiB per reader -> 5
        assertInfers(10L << 30, 2L << 30, 16L << 20, 128, 5, 5);
        // rounds up: one byte short of 1 GiB per reader needs an eleventh reader
        assertInfers(10L << 30, (1L << 30) - 1, 16L << 20, 128, 11, 11);
        // 0 divides by the scheduler's value instead: 10 GiB over 4 GiB -> 3
        assertInfers(10L << 30, 0L, 4L << 30, 128, 3, 3);
        // one byte still takes a reader
        assertInfers(1L, null, 16L << 20, 128, 1, 1);
        // the bound wins over a larger byte-derived answer; the estimate then decided nothing, so
        // the enumerator keeps BigQuery's stream choice rather than pinning 3 streams per reader
        assertInfers(10L << 30, null, 16L << 20, 4, 4, null);
        // an estimate near Long.MAX_VALUE does not overflow: the bound applies
        assertInfers(Long.MAX_VALUE, null, 16L << 20, 128, 128, null);
    }

    @Test
    public void testInferenceBound() throws IOException {
        BigQueryReadOptions options = recordingReadOptions();
        // all three caps present: the smallest wins
        assertThat(
                        BigQuerySource.inferenceBound(
                                options.toBuilder()
                                        .setMaxInferredParallelism(6)
                                        .setMaxStreamCount(2)
                                        .build(),
                                128))
                .isEqualTo(2);
        // read.streams.max-count = 0 does not cap; the scheduler's 3 beats the ceiling of 6
        assertThat(
                        BigQuerySource.inferenceBound(
                                options.toBuilder()
                                        .setMaxInferredParallelism(6)
                                        .setMaxStreamCount(0)
                                        .build(),
                                3))
                .isEqualTo(3);
        // the ceiling alone
        assertThat(
                        BigQuerySource.inferenceBound(
                                options.toBuilder().setMaxInferredParallelism(6).build(), 128))
                .isEqualTo(6);
        // no ceiling, no stream cap, and a scheduler bound of 0: floored at 1
        assertThat(BigQuerySource.inferenceBound(options, 0)).isEqualTo(1);
        // a session has at most 1000 streams, so more readers than that would idle, whether the
        // scheduler or an explicit read.streams.max-count asks for them
        assertThat(BigQuerySource.inferenceBound(options, 4000)).isEqualTo(1000);
        assertThat(
                        BigQuerySource.inferenceBound(
                                options.toBuilder().setMaxStreamCount(1500).build(), 4000))
                .isEqualTo(1000);
    }

    // The fakes below are static because the connect options' services supplier is serializable
    // and must not capture a test instance; the lambdas reference these fields only.

    /** A fake storage client whose session estimates 10 GiB and has 2 streams. */
    private static StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient
            tenGiBClient() {
        return new StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient(
                StorageClientFaker.fakeReadSession(
                        10, 2, StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING, 10L << 30),
                params -> StorageClientFaker.createRecordList(params));
    }

    /** Records every session request. */
    private static final StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient
            RECORDING_CLIENT = tenGiBClient();

    /** Fails every session request. */
    private static final StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient
            FAILING_CLIENT =
                    tenGiBClient()
                            .withCreateReadSessionError(
                                    new RuntimeException("CreateReadSession: PERMISSION_DENIED"));

    /** Takes two hours to answer any session request, as the storage client would allow. */
    private static final StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient
            SLOW_CLIENT = tenGiBClient().withCreateReadSessionLatency(Duration.ofHours(2));

    /** Reports the table as a table and counts the view lookups. */
    private static final StorageClientFaker.FakeBigQueryServices.FakeQueryDataClient
            TABLE_QUERY_CLIENT =
                    new StorageClientFaker.FakeBigQueryServices.FakeQueryDataClient(
                            true, null, null, null);

    /** Reports the table as a view. */
    private static final StorageClientFaker.FakeBigQueryServices.FakeQueryDataClient
            VIEW_QUERY_CLIENT =
                    new StorageClientFaker.FakeBigQueryServices.FakeQueryDataClient(
                                    true, null, null, null)
                            .withIsView(true);

    @Before
    public void resetRecordedRequests() {
        RECORDING_CLIENT.clearCreateReadSessionRequests();
        FAILING_CLIENT.clearCreateReadSessionRequests();
        SLOW_CLIENT.clearCreateReadSessionRequests();
    }

    /**
     * Inference on, no stream cap, against the given fake services. On is the default, but set
     * explicitly so the mechanism tests do not depend on it; {@link
     * #testInferParallelismIsOnByDefault} covers the default.
     */
    private static BigQueryReadOptions readOptionsAgainst(
            SerializableSupplier<BigQueryServices> services) {
        return BigQueryReadOptions.builder()
                .setBigQueryConnectOptions(connectOptionsAgainst(services))
                .setInferParallelism(true)
                .build();
    }

    private static BigQueryConnectOptions connectOptionsAgainst(
            SerializableSupplier<BigQueryServices> services) {
        return BigQueryConnectOptions.builder()
                .setDataset("dataset")
                .setProjectId("project")
                .setTable("table")
                .setCredentialsOptions(null)
                .setTestingBigQueryServices(services)
                .build();
    }

    /** Inference on, against {@link #RECORDING_CLIENT} (10 GiB estimate), no stream cap. */
    private static BigQueryReadOptions recordingReadOptions() {
        return readOptionsAgainst(
                () ->
                        StorageClientFaker.FakeBigQueryTableServices.getInstance(
                                RECORDING_CLIENT, null));
    }

    @Test
    public void testInferParallelismIsOnByDefault() throws IOException {
        // nothing set but the connection: the builder turns inference on
        BigQueryReadOptions readOptions =
                BigQueryReadOptions.builder()
                        .setBigQueryConnectOptions(
                                connectOptionsAgainst(
                                        () ->
                                                StorageClientFaker.FakeBigQueryTableServices
                                                        .getInstance(RECORDING_CLIENT, null)))
                        .build();
        assertThat(readOptions.getInferParallelism()).isTrue();
    }

    @Test
    public void testInferParallelismOptOut() throws IOException {
        // inference off: the answer is "no opinion", as from a source without inference, and
        // BigQuery is not called, so opting out costs neither quota nor latency
        BigQueryReadOptions readOptions =
                recordingReadOptions()
                        .toBuilder()
                        .setInferParallelism(false)
                        .setMaxInferredParallelism(6)
                        .build();
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(readOptions);
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30)))
                .isEqualTo(ExecutionConfig.PARALLELISM_DEFAULT);
        assertThat(RECORDING_CLIENT.getCreateReadSessionRequests()).isEmpty();
        assertThat(source.lastInferredParallelism()).isEmpty();
    }

    @Test
    public void testEstimationSessionCarriesTheReadOptionsAndAsksForOneStream() throws IOException {
        // the estimate must reflect the same projection, filter and snapshot as the real read;
        // read.streams.max-count = 7, deliberately not 1, must not reach the estimation request
        long snapshotMillis = 1_700_000_000_123L;
        BigQuerySource<GenericRecord> source =
                BigQuerySource.readAvros(
                        recordingReadOptions()
                                .toBuilder()
                                .setColumnNames(Arrays.asList("name"))
                                .setRowRestriction("number > 1")
                                .setSnapshotTimestampInMillis(snapshotMillis)
                                .setMaxStreamCount(7)
                                .build());
        // the scheduler offers 128; the stream cap holds the answer at 7 ...
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(7);

        // ... and the estimation session asked for one stream, not 7 or 128
        List<CreateReadSessionRequest> requests = RECORDING_CLIENT.getCreateReadSessionRequests();
        assertThat(requests).hasSize(1);
        CreateReadSessionRequest request = requests.get(0);
        assertThat(request.getParent()).isEqualTo("projects/project");
        assertThat(request.getReadSession().getTable())
                .isEqualTo("projects/project/datasets/dataset/tables/table");
        assertThat(request.getReadSession().getDataFormat()).isEqualTo(DataFormat.AVRO);
        assertThat(request.getReadSession().getReadOptions().getSelectedFieldsList())
                .containsExactly("name");
        assertThat(request.getReadSession().getReadOptions().getRowRestriction())
                .isEqualTo("number > 1");
        Timestamp snapshot = request.getReadSession().getTableModifiers().getSnapshotTime();
        assertThat(snapshot.getSeconds()).isEqualTo(1_700_000_000L);
        assertThat(snapshot.getNanos()).isEqualTo(123_000_000);
        assertThat(request.getMaxStreamCount()).isEqualTo(1);
        assertThat(request.getPreferredMinStreamCount()).isEqualTo(0);
    }

    @Test
    public void testViewGetsTheBoundWithoutAnEstimationSession() throws IOException {
        // estimating a view would materialize it, which the enumerator does once later
        BigQuerySource<GenericRecord> source =
                BigQuerySource.readAvros(
                        readOptionsAgainst(
                                () ->
                                        StorageClientFaker.FakeBigQueryTableServices.getInstance(
                                                RECORDING_CLIENT, null, VIEW_QUERY_CLIENT)));
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(128);
        assertThat(RECORDING_CLIENT.getCreateReadSessionRequests()).isEmpty();
        assertThat(source.lastInferredParallelism()).isEmpty();
    }

    @Test
    public void testEstimationLooksUpTheViewOnce() throws IOException {
        BigQuerySource<GenericRecord> source =
                BigQuerySource.readAvros(
                        readOptionsAgainst(
                                () ->
                                        StorageClientFaker.FakeBigQueryTableServices.getInstance(
                                                RECORDING_CLIENT, null, TABLE_QUERY_CLIENT)));
        int lookupsBefore = TABLE_QUERY_CLIENT.getIsViewInvocations();
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(10);
        // one lookup finds a table; creating the estimation session does not repeat it
        assertThat(TABLE_QUERY_CLIENT.getIsViewInvocations() - lookupsBefore).isEqualTo(1);
    }

    @Test
    public void testEstimationFailureFallsBackToTheBound() throws IOException {
        BigQuerySource<GenericRecord> source =
                BigQuerySource.readAvros(
                        readOptionsAgainst(
                                () ->
                                        StorageClientFaker.FakeBigQueryTableServices.getInstance(
                                                FAILING_CLIENT, null)));
        // BigQuery refused the session: the bound is used rather than failing the job, and the
        // enumerator is left to BigQuery's stream choice
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(128);
        assertThat(FAILING_CLIENT.getCreateReadSessionRequests()).hasSize(1);
        assertThat(source.lastInferredParallelism()).isEmpty();
    }

    @Test
    public void testEstimationThatOutlivesTheDeadlineFallsBackToTheBound() throws IOException {
        BigQuerySource<GenericRecord> source =
                BigQuerySource.readAvros(
                        readOptionsAgainst(
                                () ->
                                        StorageClientFaker.FakeBigQueryTableServices.getInstance(
                                                SLOW_CLIENT, null)));
        // the session RPC carries the inference deadline, which is what bounds the call against
        // the real client; when it passes the source takes the bound, as for any other failure
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(128);
        assertThat(SLOW_CLIENT.getCreateReadSessionRequests()).hasSize(1);
        assertThat(SLOW_CLIENT.getCreateReadSessionDeadlines())
                .containsExactly(BigQuerySource.INFERENCE_DEADLINE);
        assertThat(source.lastInferredParallelism()).isEmpty();
    }

    @Test
    public void testNothingToReadInfersOneReader() throws IOException {
        // BigQuery creates no streams for an empty table or a restriction that prunes every
        // partition; one reader finishes the empty read, the bound (128) would idle 127 slots
        BigQueryReadOptions empty =
                StorageClientFaker.createReadOptions(
                        0,
                        0,
                        StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING,
                        params -> StorageClientFaker.createRecordList(params),
                        0D,
                        -1,
                        0L);
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(empty);
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(1);
        assertThat(source.lastInferredParallelism()).hasValue(1);
    }

    @Test
    public void testInferParallelismWithoutAnEstimateUsesTheBound() throws IOException {
        // the default fake session carries no byte estimate but has streams: "no estimate" (as a
        // BigLake table or stale metadata reports), not "empty", so the bound applies
        BigQueryReadOptions readOptions =
                StorageClientFaker.createReadOptions(
                        10, 2, StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING);
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(readOptions);
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(128);
        assertThat(source.lastInferredParallelism()).isEmpty();
    }

    @Test
    public void testEnumeratorOpensStreamsPerInferredReader() throws Exception {
        // Flink's SourceCoordinator uses one Source instance for both calls, in this order.
        BigQuerySource<GenericRecord> source = BigQuerySource.readAvros(recordingReadOptions());
        assertThat(source.inferParallelism(inferenceContext(128, 1L << 30))).isEqualTo(10);

        try (MockSplitEnumeratorContext<BigQuerySourceSplit> ctx =
                new MockSplitEnumeratorContext<>(10)) {
            source.createEnumerator(ctx).start();
        }
        // two sessions: the estimation, then the real one asking for 3 streams per reader rather
        // than leaving the count to BigQuery
        List<CreateReadSessionRequest> requests = RECORDING_CLIENT.getCreateReadSessionRequests();
        assertThat(requests).hasSize(2);
        assertThat(requests.get(0).getMaxStreamCount()).isEqualTo(1);
        assertThat(requests.get(1).getMaxStreamCount()).isEqualTo(30);
        assertThat(requests.get(1).getPreferredMinStreamCount()).isEqualTo(30);

        // a coordinator reset within the same JobManager restores the enumerator from the same
        // instance; the scheduler settled on 8 readers here, so 8 x 3 streams, not 10 x 3
        try (MockSplitEnumeratorContext<BigQuerySourceSplit> ctx =
                new MockSplitEnumeratorContext<>(8)) {
            source.restoreEnumerator(ctx, BigQuerySourceEnumState.initialState()).start();
        }
        requests = RECORDING_CLIENT.getCreateReadSessionRequests();
        assertThat(requests).hasSize(3);
        assertThat(requests.get(2).getMaxStreamCount()).isEqualTo(24);
        assertThat(requests.get(2).getPreferredMinStreamCount()).isEqualTo(24);
    }
}
