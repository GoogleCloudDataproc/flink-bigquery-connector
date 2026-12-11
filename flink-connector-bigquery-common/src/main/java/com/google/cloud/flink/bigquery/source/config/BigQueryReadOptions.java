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

package com.google.cloud.flink.bigquery.source.config;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.util.Preconditions;

import com.google.auto.value.AutoValue;
import com.google.auto.value.extension.serializable.SerializableAutoValue;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import org.threeten.bp.Instant;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** The options available to read data from BigQuery. */
@AutoValue
@SerializableAutoValue
@PublicEvolving
public abstract class BigQueryReadOptions implements Serializable {

    /**
     * Streams requested per reader: the preferred minimum of the default {@code [3p, 100p]} stream
     * request, and the exact count when runtime parallelism inference sized the readers.
     */
    public static final int PREFERRED_MIN_STREAM_COUNT_MULTIPLIER = 3;

    private static final int MAX_STREAM_COUNT_MULTIPLIER = 100;
    public static final int AVRO_PROJECTED_BATCH_SIZE_WARNING_THRESHOLD = 10000;

    /** The most streams the Storage Read API creates for one session, whatever is requested. */
    public static final int MAX_STREAMS_PER_SESSION = 1000;

    /**
     * Default for {@link #getInferenceBytesPerReader()}: 1 GiB, tens of seconds of one Storage Read
     * stream. The scheduler's {@code avg-data-volume-per-task} (16 MiB) is a shuffle-stage target
     * that would push inference to the bound for any table larger than {@code bound x 16 MiB}.
     */
    public static final long DEFAULT_INFERENCE_BYTES_PER_READER = 1L << 30;

    public abstract List<String> getColumnNames();

    public abstract String getRowRestriction();

    public abstract Optional<Long> getSnapshotTimestampInMillis();

    public abstract Optional<Integer> getLimit();

    public abstract Integer getMaxStreamCount();

    /** Null preserves the derived minimum; zero requests no preferred minimum. */
    @Nullable
    public abstract Integer getPreferredMinStreamCount();

    public abstract Integer getMaxRecordsPerSplitFetch();

    public abstract Integer getAvroProjectedBatchSize();

    /**
     * Avro field paths the projected decoder keeps, down to the declared fields inside array
     * elements, which a read session cannot select. Empty keeps the session's column names.
     *
     * <p>These paths only take effect when {@link #getAvroProjectedBatchSize()} is above zero. They
     * do not change the read session's selected fields, which come from {@link #getColumnNames()}.
     */
    public abstract List<String> getAvroDecodePaths();

    /**
     * The field paths the projected Avro decoder keeps: the Avro decode paths if there are any,
     * otherwise the column names.
     */
    public final List<String> getProjectedAvroPaths() {
        return getAvroDecodePaths().isEmpty() ? getColumnNames() : getAvroDecodePaths();
    }

    public abstract Integer getParallelism();

    /**
     * Whether the source sizes itself at runtime under the adaptive batch scheduler (see {@code
     * DynamicParallelismInference}): BigQuery's estimate of the bytes the read will scan over
     * {@link #getInferenceBytesPerReader()}, clamped to the bound. On by default; when off the
     * source offers no opinion ({@code PARALLELISM_DEFAULT}) and the scheduler applies its default
     * source parallelism, exactly as for a source without inference. Only the Flink 2.1 source
     * consults this; the Flink 1.17 source has no runtime inference and ignores it.
     */
    public abstract Boolean getInferParallelism();

    /**
     * Upper bound for the parallelism the source infers at runtime, when {@link
     * #getInferParallelism()} is on. Unlike a fixed source parallelism it does not pin the
     * parallelism at plan time, so the source stays chainable with the operators that follow it.
     * {@code null} leaves the scheduler's own upper bound in place.
     */
    @Nullable
    public abstract Integer getMaxInferredParallelism();

    /**
     * Bytes of BigQuery's scan estimate each reader should take when {@link #getInferParallelism()}
     * is on; the inferred parallelism is the estimate divided by this, rounded up. Defaults to
     * {@link #DEFAULT_INFERENCE_BYTES_PER_READER}; {@code 0} uses the scheduler's data volume per
     * task ({@code execution.batch.adaptive.auto-parallelism.avg-data-volume-per-task}) instead.
     */
    public abstract Long getInferenceBytesPerReader();

    public abstract BigQueryConnectOptions getBigQueryConnectOptions();

    public int getEffectiveMaxStreamCount() {
        Preconditions.checkState(
                getParallelism() > 0,
                "parallelism must be set before calling getEffectiveMaxStreamCount()");

        if (getMaxStreamCount() == 0) {
            return MAX_STREAM_COUNT_MULTIPLIER * getParallelism();
        } else {
            return getMaxStreamCount();
        }
    }

    /**
     * The preferred minimum stream count the read session asks BigQuery for: the explicit {@link
     * #getPreferredMinStreamCount()} when one is set, else what the max stream count alone makes
     * it.
     */
    public int getEffectivePreferredMinStreamCount() {
        Preconditions.checkState(
                getParallelism() > 0,
                "parallelism must be set before calling getEffectivePreferredMinStreamCount()");

        if (getPreferredMinStreamCount() != null) {
            Preconditions.checkState(
                    getPreferredMinStreamCount() <= getEffectiveMaxStreamCount(),
                    "The preferred min number of streams (%s) should not exceed the effective max"
                            + " number of streams (%s) at parallelism %s.",
                    getPreferredMinStreamCount(),
                    getEffectiveMaxStreamCount(),
                    getParallelism());
            return getPreferredMinStreamCount();
        }
        if (getMaxStreamCount() == 0) {
            return PREFERRED_MIN_STREAM_COUNT_MULTIPLIER * getParallelism();
        } else {
            return getMaxStreamCount();
        }
    }

    @Override
    public final int hashCode() {
        return Objects.hash(
                getColumnNames(),
                getAvroProjectedBatchSize(),
                getAvroDecodePaths(),
                getRowRestriction(),
                getSnapshotTimestampInMillis(),
                getMaxStreamCount(),
                getPreferredMinStreamCount(),
                getParallelism(),
                getInferParallelism(),
                getMaxInferredParallelism(),
                getInferenceBytesPerReader(),
                getBigQueryConnectOptions());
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
        final BigQueryReadOptions other = (BigQueryReadOptions) obj;
        return Objects.equals(this.getColumnNames(), other.getColumnNames())
                && Objects.equals(
                        this.getAvroProjectedBatchSize(), other.getAvroProjectedBatchSize())
                && Objects.equals(this.getAvroDecodePaths(), other.getAvroDecodePaths())
                && Objects.equals(this.getRowRestriction(), other.getRowRestriction())
                && Objects.equals(
                        this.getSnapshotTimestampInMillis(), other.getSnapshotTimestampInMillis())
                && Objects.equals(this.getMaxStreamCount(), other.getMaxStreamCount())
                && Objects.equals(
                        this.getPreferredMinStreamCount(), other.getPreferredMinStreamCount())
                && Objects.equals(this.getParallelism(), other.getParallelism())
                && Objects.equals(this.getInferParallelism(), other.getInferParallelism())
                && Objects.equals(
                        this.getMaxInferredParallelism(), other.getMaxInferredParallelism())
                && Objects.equals(
                        this.getInferenceBytesPerReader(), other.getInferenceBytesPerReader())
                && Objects.equals(
                        this.getBigQueryConnectOptions(), other.getBigQueryConnectOptions());
    }

    /**
     * Transforms the instance into a builder instance for property modification.
     *
     * @return A {@link Builder} instance for the type.
     */
    public abstract Builder toBuilder();

    /**
     * Creates a builder instance with all the default values set.
     *
     * @return A {@link Builder} for the type.
     */
    public static Builder builder() {
        return new AutoValue_BigQueryReadOptions.Builder()
                .setRowRestriction("")
                .setColumnNames(Arrays.asList())
                .setMaxStreamCount(0)
                .setMaxRecordsPerSplitFetch(10000)
                .setAvroProjectedBatchSize(0)
                .setAvroDecodePaths(Arrays.asList())
                .setParallelism(0)
                .setInferParallelism(true)
                .setInferenceBytesPerReader(DEFAULT_INFERENCE_BYTES_PER_READER)
                .setSnapshotTimestampInMillis(null);
    }

    /** Builder class for {@link BigQueryReadOptions}. */
    @AutoValue.Builder
    public abstract static class Builder {

        /**
         * Sets the max element count that should be read.
         *
         * @param limit The max element count returned by the source.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setLimit(@Nullable Integer limit);

        /**
         * Sets the restriction the rows in the BigQuery table must comply to be returned by the
         * source.
         *
         * @param rowRestriction A {@link String} containing the row restrictions.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setRowRestriction(String rowRestriction);

        /**
         * Sets the column names that will be projected from the table's retrieved data.
         *
         * @param colNames The names of the columns as a list of strings.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setColumnNames(List<String> colNames);

        /**
         * Sets the snapshot time (in milliseconds since epoch) for the BigQuery table, if not set
         * {@code now()} is used.
         *
         * @param snapshotTs The snapshot's time in milliseconds since epoch.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setSnapshotTimestampInMillis(@Nullable Long snapshotTs);

        /**
         * Sets the maximum number of read streams that BigQuery should create to retrieve data from
         * the table. BigQuery can return a lower number than the specified.
         *
         * @param maxStreamCount The maximum number of read streams.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setMaxStreamCount(Integer maxStreamCount);

        /**
         * Sets the minimum number of streams the read session should ask BigQuery for, whatever the
         * max stream count is. Leave unset to keep the request the max stream count alone gives.
         * {@code 0} asks for no preferred minimum (the proto's unset value) and leaves the max
         * stream count alone.
         *
         * @param preferredMinStreamCount The preferred minimum stream count, or null.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setPreferredMinStreamCount(
                @Nullable Integer preferredMinStreamCount);

        /**
         * Sets the maximum number of records to read from a streams once a fetch has been requested
         * from a particular split. Configuring this number too high may cause memory pressure in
         * the task manager, depending on the BigQuery record's size and total rows on the stream.
         *
         * @param maxRecordsPerSplitFetch The maximum number records to read from a split at a time.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setMaxRecordsPerSplitFetch(Integer maxRecordsPerSplitFetch);

        /**
         * Enables projected, incremental Avro decoding, with at most this many decoded rows per
         * fetch. The decoder skips fields outside {@code avroDecodePaths}, or {@code columnNames}
         * when that list is empty, and replaces {@code maxRecordsPerSplitFetch} for the enabled
         * path. This is a row-count bound, not a memory guarantee. Values above {@link
         * BigQueryReadOptions#AVRO_PROJECTED_BATCH_SIZE_WARNING_THRESHOLD} log a warning.
         *
         * @param batchSize The maximum number of decoded rows per fetch. Zero, the default, keeps
         *     the existing decoder and fetch behavior. Negative values are rejected.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setAvroProjectedBatchSize(Integer batchSize);

        /**
         * Sets the Avro field paths the projected decoder keeps, down to the declared fields inside
         * array elements. The paths only take effect when the projected Avro batch size is above
         * zero, and do not change the read session's selected fields, which come from the column
         * names. An empty list keeps the column names.
         *
         * @param paths The dotted Avro field paths to keep. The list and its paths must not be
         *     null. The options keep a copy of the list.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setAvroDecodePaths(List<String> paths);

        abstract List<String> getAvroDecodePaths();

        /**
         * Sets the parallelism of the source, used to compute effective stream counts when {@code
         * maxStreamCount} is not explicitly set.
         *
         * @param parallelism The parallelism of the source.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setParallelism(Integer parallelism);

        /**
         * Turns runtime parallelism inference under the adaptive batch scheduler on or off. On by
         * default; {@code false} leaves the source at the scheduler's default source parallelism.
         *
         * @param inferParallelism Whether the source sizes itself from BigQuery's estimate.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setInferParallelism(Boolean inferParallelism);

        /**
         * Sets the upper bound for the parallelism the source infers at runtime, when inference is
         * on. Leave unset to keep the scheduler's own upper bound.
         *
         * @param maxInferredParallelism The inferred-parallelism ceiling, or null.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setMaxInferredParallelism(@Nullable Integer maxInferredParallelism);

        /**
         * Sets how many bytes of BigQuery's scan estimate each reader should take when inference is
         * on. Defaults to {@link #DEFAULT_INFERENCE_BYTES_PER_READER} (1 GiB); {@code 0} uses the
         * scheduler's {@code avg-data-volume-per-task}.
         *
         * @param inferenceBytesPerReader Bytes per reader, or 0 for the scheduler's value.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setInferenceBytesPerReader(Long inferenceBytesPerReader);

        /**
         * Sets the {@link BigQueryConnectOptions} instance.
         *
         * @param connect The {@link BigQueryConnectOptions} instance.
         * @return This {@link Builder} instance.
         */
        public abstract Builder setBigQueryConnectOptions(BigQueryConnectOptions connect);

        abstract BigQueryReadOptions autoBuild();

        /**
         * A fully initialized {@link BigQueryReadOptions} instance.
         *
         * @return A {@link BigQueryReadOptions} instance.
         */
        public final BigQueryReadOptions build() {
            List<String> decodePaths = getAvroDecodePaths();
            Preconditions.checkArgument(
                    decodePaths.stream().noneMatch(Objects::isNull),
                    "The Avro decode paths must not contain null.");
            // copy the paths, so later changes to the caller's list cannot change these options
            setAvroDecodePaths(Collections.unmodifiableList(new ArrayList<>(decodePaths)));
            BigQueryReadOptions readOptions = autoBuild();
            Preconditions.checkState(
                    readOptions.getAvroProjectedBatchSize() >= 0,
                    "The projected Avro batch size must be zero or positive.");
            Preconditions.checkState(
                    readOptions.getMaxStreamCount() >= 0,
                    "The max number of streams should be zero or positive.");
            Preconditions.checkState(
                    readOptions.getPreferredMinStreamCount() == null
                            || readOptions.getPreferredMinStreamCount() >= 0,
                    "The preferred min number of streams (%s) should be zero or positive.",
                    readOptions.getPreferredMinStreamCount());
            Preconditions.checkState(
                    readOptions.getPreferredMinStreamCount() == null
                            || readOptions.getMaxStreamCount() == 0
                            || readOptions.getPreferredMinStreamCount()
                                    <= readOptions.getMaxStreamCount(),
                    "The preferred min number of streams (%s) should not exceed the max number of"
                            + " streams (%s).",
                    readOptions.getPreferredMinStreamCount(),
                    readOptions.getMaxStreamCount());
            Preconditions.checkState(
                    readOptions.getMaxInferredParallelism() == null
                            || readOptions.getMaxInferredParallelism() > 0,
                    "The max inferred parallelism should be positive when set.");
            Preconditions.checkState(
                    readOptions.getInferenceBytesPerReader() >= 0,
                    "The inference bytes per reader should be zero or positive.");
            Preconditions.checkState(
                    !readOptions
                            .getSnapshotTimestampInMillis()
                            // see if the value is lower than the epoch
                            .filter(timeInMillis -> timeInMillis < Instant.EPOCH.toEpochMilli())
                            // if present, then fail
                            .isPresent(),
                    "The oldest timestamp should be equal or bigger than epoch.");

            return readOptions;
        }
    }
}
