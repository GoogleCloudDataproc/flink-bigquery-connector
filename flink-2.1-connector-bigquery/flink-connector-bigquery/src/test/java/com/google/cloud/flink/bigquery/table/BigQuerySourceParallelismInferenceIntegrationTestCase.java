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

package com.google.cloud.flink.bigquery.table;

import org.apache.flink.api.common.BatchShuffleMode;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.BatchExecutionOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.function.SerializableSupplier;

import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.flink.bigquery.fakes.StorageClientFaker;
import com.google.cloud.flink.bigquery.services.BigQueryServices;
import com.google.cloud.flink.bigquery.sink.serializer.BigQueryTableSchemaProvider;
import com.google.cloud.flink.bigquery.table.config.BigQueryReadTableConfig;
import com.google.cloud.flink.bigquery.table.config.BigQueryTableConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs a Flink SQL batch job on a MiniCluster with the adaptive batch scheduler and checks the
 * execution graph the planner and scheduler actually built: whether the BigQuery source stayed
 * chained with the Calc that follows it, and what parallelism the chained vertex got.
 *
 * <p>This is the property the inference exists for. {@code scan.parallelism} fixes the parallelism
 * at plan time and the planner then wraps the source in a rebalance exchange, so the Calc becomes
 * its own vertex; inferred parallelism is decided by the scheduler after the job graph is built, so
 * the chain is kept.
 */
public class BigQuerySourceParallelismInferenceIntegrationTestCase {

    private static final int SLOTS = 8;
    /** The scheduler's upper bound for sources: default-source-parallelism. */
    private static final int SOURCE_UPPER_BOUND = 8;

    private static final int STREAM_COUNT = 4;
    private static final int ROWS_PER_STREAM = 500;
    private static final long ESTIMATED_BYTES = 5L << 30; // 5 GiB
    /**
     * The scheduler's shuffle-stage target. Deliberately different from the connector's 1 GiB
     * per-reader default so the tests can tell which one inference divided by.
     */
    private static final MemorySize DATA_VOLUME_PER_TASK = MemorySize.parse("2gb");

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(SLOTS)
                            .setConfiguration(batchConfiguration())
                            .build());

    private static Configuration batchConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set(
                JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.AdaptiveBatch);
        configuration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        configuration.set(
                ExecutionOptions.BATCH_SHUFFLE_MODE, BatchShuffleMode.ALL_EXCHANGES_BLOCKING);
        configuration.set(BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_ENABLED, true);
        configuration.set(
                BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_DEFAULT_SOURCE_PARALLELISM,
                SOURCE_UPPER_BOUND);
        configuration.set(
                BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_MAX_PARALLELISM,
                SOURCE_UPPER_BOUND);
        configuration.set(
                BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_AVG_DATA_VOLUME_PER_TASK,
                DATA_VOLUME_PER_TASK);
        return configuration;
    }

    // Static so the serializable supplier below captures no instance: the lambda is shipped with
    // the stream graph and must not drag the fake client along.
    private static StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient
            storageReadClient;

    @BeforeAll
    public static void beforeAll() {
        storageReadClient =
                new StorageClientFaker.FakeBigQueryServices.FakeBigQueryStorageReadClient(
                        StorageClientFaker.fakeReadSession(
                                ROWS_PER_STREAM,
                                STREAM_COUNT,
                                StorageClientFaker.SIMPLE_AVRO_SCHEMA_STRING,
                                ESTIMATED_BYTES),
                        params -> StorageClientFaker.createRecordList(params));
        SerializableSupplier<BigQueryServices> testingServices =
                () ->
                        StorageClientFaker.FakeBigQueryTableServices.getInstance(
                                storageReadClient, null);
        BigQueryDynamicTableFactory.setTestingServices(testingServices);
        BigQueryTableSchemaProvider.setTestingServices(testingServices);
    }

    @Test
    public void testInferredParallelismKeepsTheSourceChained(@InjectMiniCluster MiniCluster cluster)
            throws Exception {
        // inference on by default: 5 GiB over the default 1 GiB per reader -> 5, under the
        // scheduler's bound of 8 (and not 3, which the scheduler's 2 GiB avg-data-volume-per-task
        // would give)
        AccessExecutionJobVertex source = runAndGetSourceVertex(cluster, Map.of());

        assertThat(source.getName()).contains("Calc");
        assertThat(source.getParallelism()).isEqualTo(5);

        // two sessions: the one-stream estimation, then the real read with 3 streams per reader
        List<CreateReadSessionRequest> sessions = storageReadClient.getCreateReadSessionRequests();
        assertThat(sessions).hasSize(2);
        assertThat(sessions.get(0).getMaxStreamCount()).isEqualTo(1);
        assertThat(sessions.get(0).getPreferredMinStreamCount()).isEqualTo(0);
        assertThat(sessions.get(1).getMaxStreamCount()).isEqualTo(15);
        assertThat(sessions.get(1).getPreferredMinStreamCount()).isEqualTo(15);
    }

    @Test
    public void testInferredParallelismHonoursTheCeilingAndKeepsTheChain(
            @InjectMiniCluster MiniCluster cluster) throws Exception {
        // bytes say 5; the ceiling of 4 wins. 4 is deliberately neither 5 nor the 3 that dividing
        // by the scheduler's 2 GiB would give, so a ceiling that is ignored shows.
        AccessExecutionJobVertex source =
                runAndGetSourceVertex(cluster, Map.of("scan.parallelism.max", "4"));

        assertThat(source.getName()).contains("Calc");
        assertThat(source.getParallelism()).isEqualTo(4);

        // the bound, not the estimate, decided: the real session keeps the [3p, 100p] range so
        // BigQuery still splits a large table finely across the few readers
        List<CreateReadSessionRequest> sessions = storageReadClient.getCreateReadSessionRequests();
        assertThat(sessions).hasSize(2);
        assertThat(sessions.get(1).getMaxStreamCount()).isEqualTo(400);
        assertThat(sessions.get(1).getPreferredMinStreamCount()).isEqualTo(12);
    }

    @Test
    public void testBytesPerReaderSizesTheReaders(@InjectMiniCluster MiniCluster cluster)
            throws Exception {
        // 5 GiB over 4 GiB per reader -> 2 readers, each fed 3 streams
        AccessExecutionJobVertex source =
                runAndGetSourceVertex(cluster, Map.of("scan.parallelism.bytes-per-reader", "4gb"));

        assertThat(source.getName()).contains("Calc");
        assertThat(source.getParallelism()).isEqualTo(2);

        List<CreateReadSessionRequest> sessions = storageReadClient.getCreateReadSessionRequests();
        assertThat(sessions).hasSize(2);
        assertThat(sessions.get(0).getMaxStreamCount()).isEqualTo(1);
        assertThat(sessions.get(0).getPreferredMinStreamCount()).isEqualTo(0);
        assertThat(sessions.get(1).getMaxStreamCount()).isEqualTo(6);
        assertThat(sessions.get(1).getPreferredMinStreamCount()).isEqualTo(6);
    }

    @Test
    public void testInferenceOffGivesDefaultSourceParallelismAndKeepsTheChain(
            @InjectMiniCluster MiniCluster cluster) throws Exception {
        // opted out: the source answers PARALLELISM_DEFAULT (no opinion), the scheduler applies
        // default-source-parallelism, and the vertex stays chained, as before inference existed
        AccessExecutionJobVertex source =
                runAndGetSourceVertex(cluster, Map.of("scan.parallelism.infer", "false"));

        assertThat(source.getName()).contains("Calc");
        assertThat(source.getParallelism()).isEqualTo(SOURCE_UPPER_BOUND);

        // no estimation session, and the real session keeps the [3p, 100p] stream range
        List<CreateReadSessionRequest> sessions = storageReadClient.getCreateReadSessionRequests();
        assertThat(sessions).hasSize(1);
        assertThat(sessions.get(0).getMaxStreamCount()).isEqualTo(100 * SOURCE_UPPER_BOUND);
        assertThat(sessions.get(0).getPreferredMinStreamCount()).isEqualTo(3 * SOURCE_UPPER_BOUND);
    }

    @Test
    public void testPlanTimeParallelismBreaksTheChain(@InjectMiniCluster MiniCluster cluster)
            throws Exception {
        // scan.parallelism: same width, but the planner inserts a rebalance exchange and the Calc
        // becomes its own vertex, which under blocking shuffle starts only after the read ends
        AccessExecutionJobVertex source =
                runAndGetSourceVertex(cluster, Map.of("scan.parallelism", "3"));

        assertThat(source.getName()).doesNotContain("Calc");
        assertThat(source.getParallelism()).isEqualTo(3);
        // the planner decided the parallelism, so the scheduler never asked the source
        assertThat(storageReadClient.getCreateReadSessionRequests()).hasSize(1);
    }

    @AfterAll
    public static void afterAll() {
        // process-wide hooks; leave nothing behind for other test classes sharing the fork
        BigQueryDynamicTableFactory.setTestingServices(null);
        BigQueryTableSchemaProvider.setTestingServices(null);
    }

    private static AccessExecutionJobVertex runAndGetSourceVertex(
            MiniCluster cluster, Map<String, String> sourceOptions) throws Exception {
        storageReadClient.clearCreateReadSessionRequests();
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(batchConfiguration());
        StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(
                        env, EnvironmentSettings.newInstance().inBatchMode().build());

        tEnv.createTable("bigquery_source", sourceDescriptor(sourceOptions));
        tEnv.executeSql(
                "CREATE TABLE sink (name STRING, number BIGINT) WITH ('connector' = 'blackhole')");

        // a Calc (projection with a function) follows the source
        TableResult result =
                tEnv.executeSql(
                        "INSERT INTO sink SELECT UPPER(name), number * 2 FROM bigquery_source");
        JobID jobId = result.getJobClient().get().getJobID();
        result.await();

        AccessExecutionGraph graph = cluster.getExecutionGraph(jobId).get();
        Collection<? extends AccessExecutionJobVertex> vertices = graph.getAllVertices().values();
        return vertices.stream()
                .filter(v -> v.getName().startsWith("Source:"))
                .findFirst()
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "No source vertex in "
                                                + vertices.stream()
                                                        .map(AccessExecutionJobVertex::getName)
                                                        .collect(Collectors.toList())));
    }

    private static TableDescriptor sourceDescriptor(Map<String, String> options)
            throws IOException {
        BigQueryTableConfig tableConfig =
                BigQueryReadTableConfig.newBuilder()
                        .project("project")
                        .dataset("dataset")
                        .table("table")
                        .testMode(true)
                        .build();
        // the columns the fake read session's Avro records carry (SIMPLE_AVRO_SCHEMA_STRING)
        Schema schema =
                Schema.newBuilder()
                        .column("name", DataTypes.STRING().notNull())
                        .column("number", DataTypes.BIGINT().notNull())
                        .build();
        TableDescriptor.Builder builder =
                BigQueryTableSchemaProvider.getTableDescriptor(tableConfig, schema).toBuilder();
        options.forEach(builder::option);
        return builder.build();
    }
}
