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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.DynamicParallelismInference;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;

import com.google.api.services.bigquery.model.TableSchema;
import com.google.auto.value.AutoValue;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.common.utils.SchemaTransform;
import com.google.cloud.flink.bigquery.lineage.BigQueryLineageUtil;
import com.google.cloud.flink.bigquery.services.BigQueryServices;
import com.google.cloud.flink.bigquery.services.BigQueryServicesFactory;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import com.google.cloud.flink.bigquery.source.emitter.BigQueryRecordEmitter;
import com.google.cloud.flink.bigquery.source.enumerator.BigQuerySourceEnumState;
import com.google.cloud.flink.bigquery.source.enumerator.BigQuerySourceEnumStateSerializer;
import com.google.cloud.flink.bigquery.source.enumerator.BigQuerySourceEnumerator;
import com.google.cloud.flink.bigquery.source.reader.BigQuerySourceReader;
import com.google.cloud.flink.bigquery.source.reader.BigQuerySourceReaderContext;
import com.google.cloud.flink.bigquery.source.reader.deserializer.AvroDeserializationSchema;
import com.google.cloud.flink.bigquery.source.reader.deserializer.BigQueryDeserializationSchema;
import com.google.cloud.flink.bigquery.source.split.BigQuerySourceSplit;
import com.google.cloud.flink.bigquery.source.split.BigQuerySourceSplitSerializer;
import com.google.cloud.flink.bigquery.source.split.SplitDiscoverer;
import com.google.cloud.flink.bigquery.source.split.reader.BigQuerySourceSplitReader;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The DataStream {@link Source} implementation for Google BigQuery. It reads data directly from a
 * BigQuery table. Only bounded source is supported right now.
 *
 * <p>Review the option classes and their builders for more details on the configurable options.
 *
 * <p>The following example demonstrates how to create a bounded source to read {@link
 * GenericRecord} data from a BigQuery table.
 *
 * <pre>{@code
 * BigQuerySource<GenericRecord> source =
 *       BigQuerySource.readAvros(
 *           BigQueryReadOptions.builder()
 *             .setBigQueryConnectOptions(
 *               BigQueryConnectOptions.builder()
 *                 .setProjectId("some-gcp-project")
 *                 .setDataset("some-bq-dataset")
 *                 .setTable("some-bq-table")
 *                 .build())
 *             .build());
 * }</pre>
 *
 * @param <OUT> The type of the data returned by this source implementation.
 */
@AutoValue
@PublicEvolving
public abstract class BigQuerySource<OUT>
        implements Source<OUT, BigQuerySourceSplit, BigQuerySourceEnumState>,
                ResultTypeQueryable<OUT>,
                LineageVertexProvider,
                DynamicParallelismInference {
    private static final Logger LOG = LoggerFactory.getLogger(BigQuerySource.class);

    /** Streams requested by the estimation-only read session. */
    static final int ESTIMATION_STREAM_COUNT = 1;

    /**
     * Deadline of the estimation session RPC, retries included. The scheduler waits for every
     * source's answer before it deploys any, and the storage client would otherwise allow two
     * hours. The view lookup that precedes it keeps the BigQuery client's default retry budget.
     */
    static final Duration INFERENCE_DEADLINE = Duration.ofSeconds(60);

    /**
     * The parallelism {@link #inferParallelism} derived from BigQuery's estimate, or {@code null}
     * when inference did not run or used the bound. {@link #createEnumerator} reads it to request 3
     * streams per reader, which is only an optimization. This relies on Flink 2.1's {@code
     * SourceCoordinator} calling both on one source instance, which is not a documented contract.
     * If that changes, this is {@code null} and the stream request is the same as without
     * inference: nothing breaks, only the optimization is lost.
     */
    private transient volatile Integer inferredParallelism;

    public abstract BigQueryDeserializationSchema<GenericRecord, OUT> getDeserializationSchema();

    public abstract BigQueryReadOptions getReadOptions();

    public abstract Boundedness getSourceBoundedness();

    @Override
    public Boundedness getBoundedness() {
        return getSourceBoundedness();
    }

    /**
     * Exposes this source's BigQuery table as FLIP-314 lineage metadata, with the {@code
     * (namespace, name)} pair {@code ("bigquery", "project.dataset.table")} a downstream {@link
     * org.apache.flink.core.execution.JobStatusChangedListener} can consume. Implemented on the
     * source (not the pipeline) so lineage is emitted for pure FlinkSQL jobs too. See {@link
     * BigQueryLineageUtil} for details.
     */
    @Override
    public LineageVertex getLineageVertex() {
        return BigQueryLineageUtil.sourceVertexOf(
                getReadOptions().getBigQueryConnectOptions(), getBoundedness());
    }

    /**
     * Answers the adaptive batch scheduler's request for this source's parallelism (FLIP-379). The
     * scheduler only asks a source whose parallelism is undecided at plan time, so unlike {@code
     * scan.parallelism} the source stays chained with the operators after it.
     *
     * <ul>
     *   <li>Inference off ({@link BigQueryReadOptions#getInferParallelism()}): {@link
     *       ExecutionConfig#PARALLELISM_DEFAULT}, as for a source without inference.
     *   <li>Inference on: BigQuery's estimate of the bytes the read will scan, divided by {@link
     *       BigQueryReadOptions#getInferenceBytesPerReader()}, rounded up and clamped to {@code [1,
     *       bound]}. The bound is the scheduler's, capped by {@link
     *       BigQueryReadOptions#getMaxInferredParallelism()}, an explicit {@code maxStreamCount}
     *       and BigQuery's 1000 streams per session.
     *   <li>A session without streams infers 1. A view, a missing estimate, a failure or a passed
     *       {@link #INFERENCE_DEADLINE} gets the bound.
     * </ul>
     *
     * <p>The scheduler uses a positive answer as the parallelism of a standalone source vertex, as
     * the minimum of a vertex with inputs, and as one operand of the max over co-located sources.
     * When the estimate, not the bound, decided the answer, the enumerator requests {@link
     * BigQueryReadOptions#PREFERRED_MIN_STREAM_COUNT_MULTIPLIER 3} streams per reader.
     */
    @Override
    public int inferParallelism(Context context) {
        BigQueryReadOptions readOptions = getReadOptions();
        if (!Boolean.TRUE.equals(readOptions.getInferParallelism())) {
            // Off: no opinion, as for a source without inference.
            return ExecutionConfig.PARALLELISM_DEFAULT;
        }
        // A repeated call that falls back must not leave an earlier estimate behind.
        this.inferredParallelism = null;
        int bound = inferenceBound(readOptions, context.getParallelismInferenceUpperBound());
        int parallelism = estimateParallelism(readOptions, context.getDataVolumePerTask(), bound);
        if (parallelism < bound) {
            // The estimate, not the bound, decided: the enumerator sizes its stream request by it.
            this.inferredParallelism = parallelism;
        }
        return parallelism;
    }

    /** The inferred parallelism, or empty when inference did not run or used the bound. */
    @VisibleForTesting
    Optional<Integer> lastInferredParallelism() {
        return Optional.ofNullable(inferredParallelism);
    }

    /** The parallelism BigQuery's estimate gives the read, or {@code bound} without one. */
    private static int estimateParallelism(
            BigQueryReadOptions readOptions, long dataVolumePerTask, int bound) {
        BigQueryConnectOptions connectOptions = readOptions.getBigQueryConnectOptions();
        try {
            BigQueryServices.QueryDataClient queryClient =
                    BigQueryServicesFactory.instance(connectOptions).queryClient();
            if (queryClient.isView(
                    connectOptions.getProjectId(),
                    connectOptions.getDataset(),
                    connectOptions.getTable())) {
                // Estimating a view would materialize it; the enumerator does that once.
                LOG.info(
                        "Source {} is a view; inferred parallelism {} (upper bound).",
                        connectOptions.getTable(),
                        bound);
                return bound;
            }
            // Only the estimate is wanted, so request a single stream: a wider throwaway session
            // would hold unused streams until it expires and count against Storage Read API quotas.
            // The table is not a view (checked above), so the lookup is not repeated.
            ReadSession session =
                    SplitDiscoverer.createReadSession(
                            connectOptions,
                            DataFormat.AVRO,
                            readOptions.getColumnNames(),
                            readOptions.getRowRestriction(),
                            readOptions.getSnapshotTimestampInMillis(),
                            ESTIMATION_STREAM_COUNT,
                            null,
                            false,
                            INFERENCE_DEADLINE);
            if (session.getStreamsCount() == 0) {
                // No streams: the table is empty or the row restriction pruned every partition.
                // Unlike a zero byte estimate, which can also mean "unknown", this is unambiguous.
                LOG.info(
                        "Source {} has nothing to read (BigQuery created no streams); inferred"
                                + " parallelism 1.",
                        connectOptions.getTable());
                return 1;
            }
            // The scheduler's data volume per task is a shuffle-stage target (16 MiB by default),
            // far too small for a Storage Read stream, hence the connector's own default.
            long bytesPerReader =
                    readOptions.getInferenceBytesPerReader() > 0
                            ? readOptions.getInferenceBytesPerReader()
                            : dataVolumePerTask;
            int parallelism =
                    inferredParallelism(
                            session.getEstimatedTotalBytesScanned(), bytesPerReader, bound);
            LOG.info(
                    "Source {} inferred parallelism {}: estimated {} bytes over {} bytes per"
                            + " reader, upper bound {}.",
                    connectOptions.getTable(),
                    parallelism,
                    session.getEstimatedTotalBytesScanned(),
                    bytesPerReader,
                    bound);
            return parallelism;
        } catch (RuntimeException ex) {
            LOG.warn(
                    "Could not estimate source {}; inferred parallelism {} (upper bound).",
                    connectOptions.getTable(),
                    bound,
                    ex);
            return bound;
        }
    }

    /**
     * The scheduler's upper bound, capped by the source's own ceiling when one is configured and by
     * an explicit maximum stream count ({@code read.streams.max-count}): one Storage Read stream
     * feeds one subtask, so readers beyond the stream cap, or beyond the {@link
     * BigQueryReadOptions#MAX_STREAMS_PER_SESSION 1000} streams a session can have, would only
     * idle.
     */
    static int inferenceBound(BigQueryReadOptions readOptions, int schedulerUpperBound) {
        int bound = Math.min(schedulerUpperBound, BigQueryReadOptions.MAX_STREAMS_PER_SESSION);
        Integer cap = readOptions.getMaxInferredParallelism();
        if (cap != null) {
            bound = Math.min(bound, cap);
        }
        Integer maxStreams = readOptions.getMaxStreamCount();
        if (maxStreams != null && maxStreams > 0) {
            bound = Math.min(bound, maxStreams);
        }
        return Math.max(1, bound);
    }

    /**
     * Estimated bytes over bytes per reader, rounded up and clamped to {@code [1, bound]}; the
     * bound when there is no estimate. A zero estimate does not prove an empty table (BigLake
     * tables and stale metadata report it too), so the caller checks the stream count first.
     */
    static int inferredParallelism(long estimatedBytes, long bytesPerReader, int bound) {
        if (estimatedBytes <= 0 || bytesPerReader <= 0) {
            return bound;
        }
        long readers =
                estimatedBytes / bytesPerReader + (estimatedBytes % bytesPerReader == 0 ? 0 : 1);
        return (int) Math.max(1, Math.min(bound, readers));
    }

    @Override
    public SimpleVersionedSerializer<BigQuerySourceSplit> getSplitSerializer() {
        return BigQuerySourceSplitSerializer.INSTANCE;
    }

    @Override
    public SimpleVersionedSerializer<BigQuerySourceEnumState> getEnumeratorCheckpointSerializer() {
        return BigQuerySourceEnumStateSerializer.INSTANCE;
    }

    @Override
    public TypeInformation<OUT> getProducedType() {
        return getDeserializationSchema().getProducedType();
    }

    @Override
    public SourceReader<OUT, BigQuerySourceSplit> createReader(SourceReaderContext readerContext)
            throws Exception {
        BigQuerySourceReaderContext bqReaderContext =
                new BigQuerySourceReaderContext(
                        readerContext, getReadOptions().getLimit().orElse(-1));

        Supplier<SplitReader<GenericRecord, BigQuerySourceSplit>> splitReaderSupplier =
                () -> new BigQuerySourceSplitReader(getReadOptions(), bqReaderContext);

        return new BigQuerySourceReader<>(
                splitReaderSupplier,
                new BigQueryRecordEmitter<>(getDeserializationSchema()),
                bqReaderContext);
    }

    @Override
    public SplitEnumerator<BigQuerySourceSplit, BigQuerySourceEnumState> createEnumerator(
            SplitEnumeratorContext<BigQuerySourceSplit> enumContext) throws Exception {
        return new BigQuerySourceEnumerator(
                getBoundedness(),
                enumContext,
                getReadOptions(),
                BigQuerySourceEnumState.initialState(),
                inferredParallelism);
    }

    @Override
    public SplitEnumerator<BigQuerySourceSplit, BigQuerySourceEnumState> restoreEnumerator(
            SplitEnumeratorContext<BigQuerySourceSplit> enumContext,
            BigQuerySourceEnumState checkpoint)
            throws Exception {
        LOG.debug("Restoring enumerator with state {}", checkpoint);
        return new BigQuerySourceEnumerator(
                getBoundedness(), enumContext, getReadOptions(), checkpoint, inferredParallelism);
    }

    /**
     * Transforms the instance into a builder instance for property modification.
     *
     * @return A {@link Builder} instance for the type.
     */
    public abstract Builder<OUT> toBuilder();

    /**
     * Creates an instance of this class builder.
     *
     * @param <OUT> The expected return type of this source.
     * @return the BigQuerySource builder instance.
     */
    public static <OUT> Builder<OUT> builder() {
        return new AutoValue_BigQuerySource.Builder<OUT>()
                .setSourceBoundedness(Boundedness.BOUNDED);
    }

    /**
     * Creates an instance of the source, setting Avro {@link GenericRecord} as the return type for
     * the data (mimicking the table's schema). In case of projecting the columns of the table a new
     * de-serialization schema should be provided (considering the new result projected schema).
     *
     * @param readOptions The read options for this source
     * @return A fully initialized instance of the source, ready to read {@link GenericRecord} from
     *     the underlying table.
     */
    public static BigQuerySource<GenericRecord> readAvros(BigQueryReadOptions readOptions) {
        BigQueryConnectOptions connectOptions = readOptions.getBigQueryConnectOptions();
        TableSchema tableSchema =
                BigQueryServicesFactory.instance(connectOptions)
                        .queryClient()
                        .getTableSchema(
                                connectOptions.getProjectId(),
                                connectOptions.getDataset(),
                                connectOptions.getTable());
        return BigQuerySource.<GenericRecord>builder()
                .setDeserializationSchema(
                        new AvroDeserializationSchema(
                                SchemaTransform.toGenericAvroSchema(
                                                String.format(
                                                        "%s.%s.%s",
                                                        sanitizeAvroSchemaName(
                                                                connectOptions.getProjectId()),
                                                        sanitizeAvroSchemaName(
                                                                connectOptions.getDataset()),
                                                        sanitizeAvroSchemaName(
                                                                connectOptions.getTable())),
                                                tableSchema.getFields())
                                        .toString()))
                .setReadOptions(readOptions)
                .build();
    }

    /** Replaces invalid characters with underscore. */
    private static String sanitizeAvroSchemaName(String name) {
        if (name == null) {
            return name;
        }
        int length = name.length();
        if (length == 0) {
            return name;
        }
        String newName = "";
        char first = name.charAt(0);
        if (Character.isLetter(first) || first == '_') {
            newName += first;
        } else {
            newName += '_';
        }
        for (int i = 1; i < length; i++) {
            char c = name.charAt(i);
            if (Character.isLetterOrDigit(c) || c == '_') {
                newName += c;
            } else {
                newName += '_';
            }
        }
        return newName;
    }

    /**
     * Builder class for {@link BigQuerySource}.
     *
     * @param <OUT> The type of the data returned by this source implementation.
     */
    @AutoValue.Builder
    public abstract static class Builder<OUT> {
        /**
         * Sets the de-serialization schema for BigQuery returned data (AVRO by default).
         *
         * @param deserSchema the de-serialization schema for BigQuery return type.
         * @return the BigQuerySource builder instance.
         */
        public abstract Builder<OUT> setDeserializationSchema(
                BigQueryDeserializationSchema<GenericRecord, OUT> deserSchema);

        /**
         * Sets the BigQuery read options that configures the source's instance.
         *
         * @param options The instance of the BigQuery read options.
         * @return the BigQuerySource builder instance.
         */
        public abstract Builder<OUT> setReadOptions(BigQueryReadOptions options);

        /**
         * Sets how the source will scan and read data from BigQuery, in batch fashion (once from a
         * table, partition or query results) or continuously (reading new completed partitions as
         * they appear).
         *
         * @param boundedness The boundedness of the source
         * @return the BigQuerySource builder instance.
         */
        public abstract Builder<OUT> setSourceBoundedness(Boundedness boundedness);

        /**
         * Creates an instance of the {@link BigQuerySource}.
         *
         * @return A fully initialized instance of the source.
         */
        public abstract BigQuerySource<OUT> build();
    }
}
