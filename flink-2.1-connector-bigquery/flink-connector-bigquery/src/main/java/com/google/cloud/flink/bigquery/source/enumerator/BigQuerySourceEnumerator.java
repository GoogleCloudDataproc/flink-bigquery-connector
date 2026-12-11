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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import com.google.cloud.flink.bigquery.source.BigQuerySource;
import com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions;
import com.google.cloud.flink.bigquery.source.split.BigQuerySourceSplit;
import com.google.cloud.flink.bigquery.source.split.SplitDiscoveryScheduler;
import com.google.cloud.flink.bigquery.source.split.assigner.BigQuerySourceSplitAssigner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

/** The enumerator class for {@link BigQuerySource}. */
@Internal
public class BigQuerySourceEnumerator
        implements SplitEnumerator<BigQuerySourceSplit, BigQuerySourceEnumState>,
                SplitDiscoveryScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(BigQuerySourceEnumerator.class);

    private final Boundedness boundedness;
    private final SplitEnumeratorContext<BigQuerySourceSplit> context;
    private final BigQuerySourceSplitAssigner splitAssigner;
    private final TreeSet<Integer> readersAwaitingSplit;

    public BigQuerySourceEnumerator(
            Boundedness boundedness,
            SplitEnumeratorContext<BigQuerySourceSplit> context,
            BigQueryReadOptions readOptions,
            BigQuerySourceEnumState sourceEnumState) {
        this(boundedness, context, readOptions, sourceEnumState, null);
    }

    /**
     * @param inferredParallelism The parallelism the source inferred from BigQuery's estimate
     *     (FLIP-379), or {@code null} when inference did not run or fell back to its bound.
     */
    public BigQuerySourceEnumerator(
            Boundedness boundedness,
            SplitEnumeratorContext<BigQuerySourceSplit> context,
            BigQueryReadOptions readOptions,
            BigQuerySourceEnumState sourceEnumState,
            @Nullable Integer inferredParallelism) {
        this.boundedness = boundedness;
        this.context = context;
        this.splitAssigner =
                createBigQuerySourceSplitAssigner(
                        readOptions, sourceEnumState, inferredParallelism);
        this.readersAwaitingSplit = new TreeSet<>();
    }

    final BigQuerySourceSplitAssigner createBigQuerySourceSplitAssigner(
            BigQueryReadOptions readOptions,
            BigQuerySourceEnumState sourceEnumState,
            @Nullable Integer inferredParallelism) {
        switch (this.boundedness) {
            case BOUNDED:
                return BigQuerySourceSplitAssigner.createBounded(
                        readOptionsForParallelism(
                                readOptions, context.currentParallelism(), inferredParallelism),
                        sourceEnumState);
            default:
                throw new IllegalArgumentException(
                        "Non supported boundedness: " + this.boundedness);
        }
    }

    /**
     * The read options the split assigner opens the session with: the configured options at the
     * vertex's actual parallelism. When the source inferred its parallelism and {@code
     * maxStreamCount} is unset, the session requests {@code min(1000, 3 x parallelism)} streams as
     * both the maximum and the preferred minimum, so each reader takes about one share of the data.
     * An explicit {@code preferredMinStreamCount} stays the preferred minimum and raises that
     * maximum when it is larger. Otherwise the default {@code [3p, 100p]} range or the explicit
     * {@code maxStreamCount} applies.
     */
    static BigQueryReadOptions readOptionsForParallelism(
            BigQueryReadOptions readOptions,
            int currentParallelism,
            @Nullable Integer inferredParallelism) {
        BigQueryReadOptions.Builder builder =
                readOptions.toBuilder().setParallelism(currentParallelism);
        if (inferredParallelism != null && readOptions.getMaxStreamCount() == 0) {
            int streams = inferredStreamCount(currentParallelism);
            Integer preferredMin = readOptions.getPreferredMinStreamCount();
            if (preferredMin != null) {
                streams = Math.max(streams, preferredMin);
            }
            LOG.info(
                    "Source parallelism inferred as {}, settled at {}; requesting {} read streams.",
                    inferredParallelism,
                    currentParallelism,
                    streams);
            builder.setMaxStreamCount(streams);
        }
        return builder.build();
    }

    /** Streams for {@code parallelism} inferred readers: 3 each, at most 1000 per session. */
    static int inferredStreamCount(int parallelism) {
        long streams =
                (long) parallelism * BigQueryReadOptions.PREFERRED_MIN_STREAM_COUNT_MULTIPLIER;
        return (int) Math.min(BigQueryReadOptions.MAX_STREAMS_PER_SESSION, streams);
    }

    @Override
    public void start() {
        splitAssigner.openAndDiscoverSplits();
    }

    @Override
    public void handleSplitRequest(int subtaskId, String requesterHostname) {
        if (!context.registeredReaders().containsKey(subtaskId)) {
            // reader failed between sending the request and now. skip this request.
            return;
        }

        readersAwaitingSplit.add(subtaskId);
        assignSplits();
    }

    @Override
    public void addSplitsBack(List<BigQuerySourceSplit> splits, int subtaskId) {
        LOG.info(
                "BigQuery Source Enumerator adds {} splits back from subtask {}: {}",
                splits.size(),
                subtaskId,
                splits);
        splitAssigner.addSplitsBack(splits);
    }

    @Override
    public void addReader(int subtaskId) {
        LOG.debug("Adding reader {} to BigQuerySourceEnumerator.", subtaskId);
    }

    @Override
    public BigQuerySourceEnumState snapshotState(long checkpointId) throws Exception {
        BigQuerySourceEnumState state = splitAssigner.snapshotState(checkpointId);
        LOG.debug("Checkpointing state {}", state);
        return state;
    }

    @Override
    public void close() throws IOException {
        splitAssigner.close();
    }

    private void assignSplits() {
        final Iterator<Integer> awaitingReader = readersAwaitingSplit.iterator();

        while (awaitingReader.hasNext()) {
            int nextAwaiting = awaitingReader.next();
            // if the reader that requested another split has failed in the meantime, remove
            // it from the list of waiting readers
            if (!context.registeredReaders().containsKey(nextAwaiting)) {
                awaitingReader.remove();
                continue;
            }
            Optional<BigQuerySourceSplit> split = splitAssigner.getNext();
            if (split.isPresent()) {
                final BigQuerySourceSplit bqSplit = split.get();
                context.assignSplit(bqSplit, nextAwaiting);
                awaitingReader.remove();
                LOG.info("Assign split {} to subtask {}", bqSplit, nextAwaiting);
                break;
            } else if (splitAssigner.noMoreSplits() && boundedness == Boundedness.BOUNDED) {
                LOG.info("Signal NoMoreSplits to subtask {}", nextAwaiting);
                context.signalNoMoreSplits(nextAwaiting);
                awaitingReader.remove();
                break;
            } else {
                LOG.info("All splits have been assigned, will check later on.");
                // there is no available splits by now, skip assigning
                break;
            }
        }
    }

    @Override
    public <T> void schedule(
            Callable<T> callable,
            BiConsumer<T, Throwable> handler,
            long initialDelayMillis,
            long periodMillis) {
        this.context.callAsync(callable, handler, initialDelayMillis, periodMillis);
    }

    @Override
    public void notifySplits() {
        assignSplits();
    }
}
