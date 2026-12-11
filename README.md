# Apache Flink Google BigQuery Connector

[![CodeQL](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/actions/workflows/codeql-analysis.yml/badge.svg)](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/actions/workflows/codeql-analysis.yml)
[![codecov](https://codecov.io/gh/GoogleCloudDataproc/flink-bigquery-connector/branch/master/graph/badge.svg)](https://codecov.io/gh/GoogleCloudDataproc/flink-bigquery-connector)

The connector can stream data from [Google BigQuery](https://cloud.google.com/bigquery/) tables to Apache Flink, 
and write results back to BigQuery tables. 
This data exchange with BigQuery is offered for [Flink’s Datastream API](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/dev/datastream/overview/) 
and [Flink's Table API and SQL](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/dev/table/overview/).

## Apache Flink

Apache Flink is an open source framework and distributed processing engine for stateful computations over unbounded 
and bounded data streams. Learn more about Flink [here](https://flink.apache.org).

## BigQuery Storage APIs

### Write API

The Storage [write API](https://cloud.google.com/bigquery/docs/write-api) is a high-performance data-ingestion API for BigQuery.

#### Stream-level transactions

Write data to a stream and commit the data as a single transaction. If the commit operation fails, safely retry 
the operation. Multiple workers can create their own streams to process data independently.

#### Efficient protocol

The Storage Write API uses gRPC streaming rather than REST over HTTP. The Storage Write API also supports binary 
formats in the form of protocol buffers, which are a more efficient wire format than JSON. Write requests are 
asynchronous with guaranteed ordering.

#### Exactly-once delivery semantics

The Storage Write API supports exactly-once semantics through the use of stream offsets.

### Read API

The Storage [read API](https://cloud.google.com/bigquery/docs/reference/storage) streams data in parallel directly from 
BigQuery via gRPC without using Google Cloud Storage as an intermediary.

Following are some benefits of using the Storage API:

#### Direct Streaming

It does not leave any temporary files in Google Cloud Storage. Rows are read directly from BigQuery servers using the 
Avro wire format.

#### Filtering

The API allows column and predicate filtering to only read the data you are interested in.

##### Column Filtering

Since BigQuery is backed by a columnar datastore, it can efficiently stream data without reading all columns.

##### Predicate Filtering

The Storage API supports arbitrary pushdown of predicate filters.

#### Dynamic Sharding

The API rebalances records between readers until they all complete.

## Requirements

### Enable the BigQuery Storage API

Follow [these instructions](https://cloud.google.com/bigquery/docs/reference/storage/#enabling_the_api). 
For write APIs, ensure [following pemissions](https://cloud.google.com/bigquery/docs/write-api#required_permissions) are 
granted. 
For read APIs, ensure [following permissions](https://cloud.google.com/bigquery/docs/reference/storage#permissions) are 
granted.

### Prerequisites

* Unix-like environment (we use Linux, Mac OS X)
* Git
* Maven (we recommend version 3.8.6)
* Java 11

### Downloading the Connector

#### Maven Central

The connector is available on the [Maven Central](https://repo1.maven.org/maven2/com/google/cloud/flink/)
repository.

| Flink version | Connector Artifact                                           | Key Features                |
|---------------|--------------------------------------------------------------|-----------------------------| 
| Flink 1.17.x  | `com.google.cloud.flink:flink-1.17-connector-bigquery:0.2.0` | At-least Once Sink Support  | 
| Flink 1.17.x  | `com.google.cloud.flink:flink-1.17-connector-bigquery:0.3.0` | Table API Support           |
| Flink 1.17.x  | `com.google.cloud.flink:flink-1.17-connector-bigquery:0.4.0` | Exactly Once Sink Support   |
| Flink 1.17.x  | `com.google.cloud.flink:flink-1.17-connector-bigquery:0.5.0` | Table Creation by Sink      |
| Flink 1.17.x  | `com.google.cloud.flink:flink-1.17-connector-bigquery:1.0.0` | Long Term Support (GA)      |
| Flink 1.17.x  | `com.google.cloud.flink:flink-1.17-connector-bigquery:1.1.0` | Dependency Updates & Bug Fixes |

#### GitHub

Users can obtain the connector artifact from our [GitHub repository](https://github.com/GoogleCloudDataproc/flink-bigquery-connector).

##### Steps to Build Locally

```shell
git clone https://github.com/GoogleCloudDataproc/flink-bigquery-connector
cd flink-bigquery-connector
git checkout tags/1.1.0
mvn clean install -DskipTests -Pflink_1.17
```

Resulting jars can be found in the target directory of respective modules, i.e. 
`flink-bigquery-connector/flink-1.17-connector-bigquery/flink-connector-bigquery/target` for the connector, 
and `flink-bigquery-connector/flink-1.17-connector-bigquery/flink-connector-bigquery-examples/target` for a sample 
application.

Maven artifacts are installed under `.m2/repository`.

If only the jars are needed, then execute maven `package` instead of `install`.

#### Compilation Dependency

##### Maven

```xml
<dependency>
  <groupId>com.google.cloud.flink</groupId>
  <artifactId>flink-1.17-connector-bigquery</artifactId>
  <version>1.1.0</version>
</dependency>
```

##### Jars

For details, check [pom file](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/main/flink-1.17-connector-bigquery/pom.xml).

###### Original Jar

Use `flink-1.17-connector-bigquery-1.1.0.jar` for connector library jar as created by maven's default packaging.

###### Shaded Jar

Use `flink-1.17-connector-bigquery-1.1.0-shaded.jar` for connector library jar bundled with relevant dependencies,
where google and apache dependencies are shaded. This jar is created using maven-shade-plugin. 

### Connector to Flink Compatibility

| Connector tag \ Flink runtime | 1.15.x | 1.16.x | 1.17.x | 1.18.x | 1.19.x | 1.20.x |
|-------------------------------|--------|--------|--------|--------|--------|--------|
| 0.1.0-preview                 | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 0.2.0-preview                 | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 0.2.0                         | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 0.3.0                         | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 0.4.0                         | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 0.5.0                         | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 1.0.0                         | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |
| 1.1.0                         | ✓      | ✓      | ✓      | ✓      | ✓      | ✓      |

Note that this connector is built on Flink 1.17 libraries. In order to run it in other Flink runtimes without 
using the shaded jar, you have to exclude the entire flink module, i.e. `group = "org.apache.flink"`, when 
importing the connector as a dependency.

### Create a Google Cloud Dataproc cluster (Optional)

A Google Cloud Dataproc cluster can be used as an execution environment for Flink runtime. Here we attach relevant 
documentation to execute Flink applications on Cloud Dataproc, but you can deploy the Flink runtime in other Google 
Cloud environments (like [GKE](https://cloud.google.com/kubernetes-engine)) and submit jobs using Flink CLI or web UI.

Dataproc clusters will need the `bigquery` or `cloud-platform` scopes. Dataproc clusters have the `bigquery` scope 
by default, so most clusters in enabled projects should work by default. 

#### Dataproc Flink Component

Follow [this document](https://cloud.google.com/dataproc/docs/concepts/components/flink).

#### Connector to Dataproc Image Compatibility Matrix

| Connector tag \ Dataproc Image | 2.1 | 2.2 |
|--------------------------------|-----|-----|
| 0.1.0-preview                  | ✓   | ✓   |
| 0.2.0-preview                  | ✓   | ✓   |
| 0.2.0                          | ✓   | ✓   |
| 0.3.0                          | ✓   | ✓   |
| 0.4.0                          | ✓   | ✓   |
| 0.5.0                          | ✓   | ✓   |
| 1.0.0                          | ✓   | ✓   |
| 1.1.0                          | ✓   | ✓   |


## Table API

* Table API is a high-level declarative API that allows users to describe what they want to do rather than how to do it. 
* This results in simpler customer code and higher level pipelines that are more easily optimized in a managed service.
* The Table API is a superset of the SQL language and is specially designed for working with Apache Flink.
* It also allows language-embedded style support for queries in Java, Scala or Python besides the always available String values as queries in SQL.

### Catalog Tables
* Catalog Table usage helps hide the complexities of interacting with different external systems behind a common interface.
* In Apache Flink, a CatalogTable represents the unresolved metadata of a table stored within a catalog.
* It is an encapsulation of all the characteristics that would typically define an SQL CREATE TABLE statement.
* This includes the table's schema (column names and data types), partitioning information, constraints etc.
  It doesn't contain the actual table data.
* SQL Command for Catalog Table Creation
  ```sql
    CREATE TABLE sample_catalog_table
    (name STRING) -- Schema Details
    WITH
    (
        'connector' = 'bigquery',
        'project' = '<bigquery_project_name>',
        'dataset' = '<bigquery_dataset_name>',
        'table' = '<bigquery_table_name>',
        'quota-project-id' = '<gcp_project_name>' -- Optional, defaults to credentials or project
    );
  ```


## Storage Write API Sink

Flink [Sink](https://nightlies.apache.org/flink/flink-docs-release-1.17/api/java/org/apache/flink/api/connector/sink2/Sink.html)
is the base interface for developing a sink. With checkpointing enabled, it can offer at-least-once or exactly-once 
consistency. It uses BigQuery Storage's [default write stream](https://cloud.google.com/bigquery/docs/write-api#default_stream) 
for at-least-once, and [buffered write stream](https://cloud.google.com/bigquery/docs/write-api#buffered_type) for 
exactly-once.

### Sink In Datastream API

The DataStream sink uses Java's generics for record type, and the connector offers a
serializer for Avro's `GenericRecord` to BigQuery's proto format.
Users can create their own serializers too (check `Sink Details` section).

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(checkpointInterval);

BigQueryConnectOptions sinkConnectOptions =
        BigQueryConnectOptions.builder()
                .setProjectId(...) // REQUIRED
                .setDataset(...) // REQUIRED
                .setTable(...) // REQUIRED
                .build();
DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE; // or EXACTLY_ONCE
BigQuerySinkConfig<GenericRecord> sinkConfig =
        BigQuerySinkConfig.<GenericRecord>newBuilder()
                .connectOptions(sinkConnectOptions) // REQUIRED
                .streamExecutionEnvironment(env) // REQUIRED
                .deliveryGuarantee(deliveryGuarantee) // REQUIRED
                .serializer(new AvroToProtoSerializer()) // REQUIRED
                .enableTableCreation(...) // OPTIONAL
                .partitionField(...) // OPTIONAL
                .partitionType(...) // OPTIONAL
                .partitionExpirationMillis(...) // OPTIONAL
                .clusteredFields(...) // OPTIONAL
                .region(...)  // OPTIONAL
                .fatalizeSerializer(...) // OPTIONAL
                .build();

Sink<GenericRecord> sink = BigQuerySink.get(sinkConfig);
```

### Sink In Table API

```java
// final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
// env.enableCheckpointing(CHECKPOINT_INTERVAL);
// final StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

// Create the Config.
BigQuerySinkTableConfig sinkTableConfig = BigQuerySinkTableConfig.newBuilder()
        .table(...) // REQUIRED
        .project(...) // REQUIRED
        .dataset(...) // REQUIRED
        .streamExecutionEnvironment(env) // REQUIRED if deliveryGuarantee is EXACTLY_ONCE
        .sinkParallelism(...) // OPTIONAL;
        .deliveryGuarantee(...) // OPTIONAL; Default is AT_LEAST_ONCE
        .enableTableCreation(...) // OPTIONAL
        .partitionField(...) // OPTIONAL
        .partitionType(...) // OPTIONAL
        .partitionExpirationMillis(...) // OPTIONAL
        .clusteredFields(...) // OPTIONAL
        .region(...)  // OPTIONAL
        .fatalizeSerializer(...) // OPTIONAL
        .build();

// Register the Sink Table
// If destination table already exists, then use:
tEnv.createTable(
        "bigQuerySinkTable",
        BigQueryTableSchemaProvider.getTableDescriptor(sinkTableConfig));

// Else, define the table schema (ensure this matches the schema of records sent to sink)
org.apache.flink.table.api.Schema tableSchema = ...
// ... and use:
tEnv.createTable(
        "bigQuerySinkTable",
        BigQueryTableSchemaProvider.getTableDescriptor(sinkTableConfig, tableSchema));

// Insert entries in this sinkTable
sourceTable.executeInsert("bigQuerySinkTable");
```
Note: For jobs running on a dataproc cluster, via "gcloud dataproc submit", explicitly call `await()` after `executeInsert` to 
wait for the job to complete.

### Sink Configurations

The connector supports a number of options to configure the sink.

| Property                    | Data Type              | Description                                                                                                                                                            |
|-----------------------------|------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `projectId`                 | String                 | Google Cloud Project ID of the table. This config is required.                                                                                                         |
| `quotaProjectId`            | String                 | Google Cloud Project ID for billing / qutoa purposes                                                                                                                                          |
| `dataset`                   | String                 | Dataset containing the table. This config is required.                                                                                                                 |
| `table`                     | String                 | BigQuery table name (not the full ID). This config is required.                                                                                                        |
| `credentialsOptions`        | CredentialsOptions     | Google credentials for connecting to BigQuery. This config is optional, and default behavior is to use the `GOOGLE_APPLICATION_CREDENTIALS` environment variable.      |
| `deliveryGuarantee`         | DeliveryGuarantee      | Write consistency guarantee of the sink. This config is required.                                                                                                      |
| `enableTableCreation`       | Boolean                | Allows the sink to create the destination BigQuery table (mentioned above) if it doesn't already exist. This config is optional, and defaults to false.                |
| `partitionField`            | String                 | Column to partition new sink table. This config is optional, and considered if enableTableCreation is true.                                                            |
| `partitionType`             | TimePartitioning.Type  | Column to partition new sink table. This config is optional, and considered if enableTableCreation is true.                                                            |
| `partitionExpirationMillis` | Long                   | Expiration time of partitions in new sink table. This config is optional, and considered if enableTableCreation is true.                                               |
| `clusteredFields`           | List&lt;String&gt;     | Columns used for clustering new sink table. This config is optional, and considered if enableTableCreation is true.                                                    |
| `region`                    | String                 | BigQuery region to create the dataset (mentioned above) if it doesn't already exist. This config is optional, and considered if enableTableCreation is true.           |
| `fatalizeSerializer`        | Boolean                | If true, throws a fatal error if sink cannot serialize an input record, else logs the error and drops the record. This config is optional, and defaults to false.      |
| `sinkParallelism`           | Integer                | Sink's parallelism. This config is optional, and available only when sink is used with Table API.                                                                      |

Knowing that this sink offers limited configurability when creating destination BigQuery table, we'd like to highlight that almost all
configurations or modifications to a BigQuery table are possible after table creation. For example, adding primary keys requires
[this simple SQL query](https://cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language#alter_table_add_primary_key_statement).
Check out BigQuery SQL's [DDL](https://cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language),
[DML](https://cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax) and
[DCL](https://cloud.google.com/bigquery/docs/reference/standard-sql/data-control-language) syntax for details.

### Sink Details [MUST READ]

* BigQuery sinks require that checkpoint is enabled.
* The maximum parallelism of BigQuery sinks has been capped at **512** for multi-regions US or EU, and **128** for the rest.
  This is to respect BigQuery storage [write quotas](https://cloud.google.com/bigquery/quotas#write-api-limits) while keeping
  [throughput](https://cloud.google.com/bigquery/docs/write-api#connections) and
  [best usage practices](https://cloud.google.com/bigquery/docs/write-api-best-practices) in mind. Users should either set
  [sink level parallelism](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/dev/datastream/execution/parallel/#operator-level)
  explicitly, or ensure that default job level parallelism is under region-specific maximums (512 or 128).
* When using a BigQuery sink, checkpoint timeout should be liberal. This is because sink writers are
  [throttled](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/main/flink-1.17-connector-bigquery/flink-connector-bigquery/src/main/java/com/google/cloud/flink/bigquery/sink/throttle/BigQueryWriterThrottler.java) 
  before they start sending data to BigQuery. Depending on the destination dataset's region, an estimate of this throttling is 3 minutes for US and EU multi-regions, and 45 seconds for others. 
  Throttling is necessary to gracefully handle BigQuery's rate limiting on certain APIs used by the sink writers. Note that this throttling happens once per writer, before the first checkpoint they encounter after   accepting data.
* Delivery guarantee can be [at-least-once](https://nightlies.apache.org/flink/flink-docs-release-1.17/api/java/org/apache/flink/connector/base/DeliveryGuarantee.html#AT_LEAST_ONCE) or 
  [exactly-once](https://nightlies.apache.org/flink/flink-docs-release-1.17/api/java/org/apache/flink/connector/base/DeliveryGuarantee.html#EXACTLY_ONCE).
* The at-least-once sink enables BigQuery client [multiplexing](https://cloud.google.com/bigquery/docs/write-api-streaming#use_multiplexing)
  by default, which optimizes usage of BigQuery write APIs. This is not possible in exactly-once sink.
* [AvroToProtoSerializer](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/main/flink-1.17-connector-bigquery/flink-connector-bigquery/src/main/java/com/google/cloud/flink/bigquery/sink/serializer/AvroToProtoSerializer.java)
  is the only out-of-the-box serializer offered for Datastream API. It expects data to arrive at the sink as avro's GenericRecord.
  Users can create their own implementation of
  [BigQueryProtoSerializer](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/main/flink-1.17-connector-bigquery/flink-connector-bigquery/src/main/java/com/google/cloud/flink/bigquery/sink/serializer/BigQueryProtoSerializer.java)
  for other data formats.
* Flink cannot automatically serialize avro's GenericRecord, hence users must explicitly specify type information
  when maintaining records in avro format. Check Flink's [blog on non-trivial serialization](https://nightlies.apache.org/flink/flink-docs-release-1.17/api/java/org/apache/flink/connector/base/DeliveryGuarantee.html#AT_LEAST_ONCE).
  Note that avro schema of an existing BigQuery table can be obtained from
  [BigQuerySchemaProviderImpl](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/main/flink-1.17-connector-bigquery/flink-connector-bigquery/src/main/java/com/google/cloud/flink/bigquery/sink/serializer/BigQuerySchemaProviderImpl.java).
* BigQuerySinkConfig requires the StreamExecutionEnvironment if delivery guarantee is exactly-once.   
  **Restart strategy must be explicitly set in the StreamExecutionEnvironment**.  
  This is to [validate](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/92db3690c741fb2cdb99e28c575e19affb5c8b69/flink-1.17-connector-bigquery/flink-connector-bigquery/src/main/java/com/google/cloud/flink/bigquery/sink/BigQuerySinkConfig.java#L185) 
  the [restart strategy](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/ops/state/task_failure_recovery/). 
  Users are recommended to choose their application's restart strategy wisely, to avoid incessant retries which can potentially 
  exhaust your BigQuery resource quota, and disrupt the BigQuery Storage API backend. Regardless of which strategy is 
  adopted, the restarts must be finite and graciously spaced.  
  **Using fixed delay restart is strongly discouraged, as a potential crash loop can quickly evaporate your project's Biguery resource quota.**
* BigQuery sink's exactly-once mode follows the `Two Phase Commit` protocol. All data between two checkpoints is buffered in 
  BigQuery's write streams, and committed to the destination BigQuery table upon successful checkpoint completion. This means 
  that new data will be visible in the BigQuery table only at checkpoints.
* If a data record cannot be serialized by BigQuery sink, then the record is dropped with a warning getting logged. In future,
  we plan to use dead letter queues to capture such data.

**Important:** Please refer to [data ingestion pricing](https://cloud.google.com/bigquery/pricing#data_ingestion_pricing) to
understand the BigQuery Storage Write API pricing.

### Relevant Files

* Sink can be created using `get` method at `com.google.cloud.flink.bigquery.sink.BigQuerySink`.
* Sink configuration for Datastream API is defined at `com.google.cloud.flink.bigquery.sink.BigQuerySinkConfig`.
* Sink configuration for Table/SQL API is defined at `com.google.cloud.flink.bigquery.table.config.BigQuerySinkTableConfig`.
* BigQuery connection configuration is defined at `com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions`.
* Sample Flink application using connector is defined at `com.google.cloud.flink.bigquery.examples.BigQueryExample` for the Datastream API,
  and at `com.google.cloud.flink.bigquery.examples.BigQueryTableExample` for the Table API and SQL.


## Indirect Sink (BigQuery load jobs via GCS)

The connector ships a second write mode - **indirect writes** - that stages records as files on Google Cloud Storage (in any [BigQuery-load-job-compatible format](https://cloud.google.com/bigquery/docs/batch-loading-data#supported_data_formats) - Parquet, Avro, ORC, CSV, or JSON) and then loads them into BigQuery via [load jobs](https://cloud.google.com/bigquery/docs/batch-loading-data) instead of going row-by-row through the Storage Write API.

For the full design (architecture, exactly-once mechanism, failure scenarios, etc.), see [`docs/BigQuery Indirect Writes Sink.md`](docs/BigQuery%20Indirect%20Writes%20Sink.md).

### Prerequisites

1. **A GCS staging bucket** in the same region as the destination BigQuery dataset.
   * **Strongly recommended:** configure a [bucket lifecycle rule](https://cloud.google.com/storage/docs/lifecycle) to delete objects older than e.g. 3-7 days. The connector deletes staged files immediately after a successful load (best-effort), but failed jobs or unclean shutdowns can leave orphans. The lifecycle rule is your safety net.

2. **A temporary BigQuery dataset** in the same location as the destination dataset. The dataset can live in any GCP project - specified by `write.indirect.temp-bigquery-project` - and does not have to be the destination project.
   * Used only when a checkpoint produces more than 10,000 files or more than 15 TB - the connector then partitions the load across temp tables in this dataset and runs an atomic `COPY` job into the destination.
   * **Strongly recommended:** set a [default `tableExpirationMs`](https://cloud.google.com/bigquery/docs/managing-tables#updating-table-expiration) on this dataset (e.g. 24 h). A successful load deletes its own temp tables; this default catches anything left behind by failed jobs.

3. **GCS Hadoop connector plugin** (`flink-gs-fs-hadoop`) installed in the Flink cluster's `plugins/` directory. Without it the sink cannot write to `gs://` paths.

### Required IAM Permissions

| Resource                                                                                                       | Recommended role |
|----------------------------------------------------------------------------------------------------------------|------------------|
| GCS staging bucket (from `write.indirect.temp-gcs-path`)                                                       | [`roles/storage.objectUser`](https://docs.cloud.google.com/storage/docs/access-control/iam-roles#storage.objectUser) on the bucket |
| Destination BigQuery table (the table you're writing to)                                                       | [`roles/bigquery.dataEditor`](https://cloud.google.com/bigquery/docs/access-control#bigquery.dataEditor) on the dataset |
| Temp BigQuery dataset (from `write.indirect.temp-bigquery-dataset` in `write.indirect.temp-bigquery-project`)  | [`roles/bigquery.dataEditor`](https://cloud.google.com/bigquery/docs/access-control#bigquery.dataEditor) on the dataset |
| BigQuery project where load jobs run (from `write.indirect.bigquery-job-project`)                              | [`roles/bigquery.jobUser`](https://cloud.google.com/bigquery/docs/access-control#bigquery.jobUser) on the project |

### Indirect Sink In Datastream API

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setRuntimeMode(RuntimeExecutionMode.BATCH); // REQUIRED - streaming mode is rejected

BigQueryConnectOptions connectOptions = BigQueryConnectOptions.builder()
        .setProjectId(...) // REQUIRED
        .setDataset(...)   // REQUIRED
        .setTable(...)     // REQUIRED
        .build();

BigQuerySinkConfig<RowData> sinkConfig = BigQuerySinkConfig.<RowData>newBuilder()
        .connectOptions(connectOptions)                                  // REQUIRED
        .writeMode(WriteMode.INDIRECT)                                   // REQUIRED
        .tempGcsPath("gs://<staging-bucket>/<prefix>")                   // REQUIRED
        .tempProject("<temp-bq-project>")                                // REQUIRED
        .tempDataset("<temp-bq-dataset>")                                // REQUIRED
        .bulkWriterFactory(RowDataParquetWriterFactory.create(rowType))  // REQUIRED
        .formatOptions(ParquetOptions.newBuilder()                       // REQUIRED - must match the format produced by bulkWriterFactory
                .setEnableListInference(true).build())
        .jobProject("<bq-job-project>")                                  // REQUIRED
        .build();

Sink<RowData> sink = BigQuerySink.get(sinkConfig);
```

The indirect sink writes Flink's `RowData`. For most users the Table API path below is the recommended entry point - it wires up the Parquet writer for you from the table schema.

### Indirect Sink In Table API

The destination BigQuery table must already exist with a matching schema.

```sql
CREATE TABLE bigquery_sink (
    -- ... your schema, matching the existing destination table ...
) WITH (
    'connector' = 'bigquery',
    'project' = '<gcp-project>',
    'dataset' = '<bq-dataset>',
    'table' = '<bq-table>',
    -- 5 new options to switch on indirect writes:
    'write.mode' = 'INDIRECT',
    'write.indirect.temp-gcs-path' = 'gs://<staging-bucket>/<prefix>',
    'write.indirect.temp-bigquery-project' = '<temp-bq-project>',
    'write.indirect.temp-bigquery-dataset' = '<temp-bq-dataset>',
    'write.indirect.bigquery-job-project' = '<bq-job-project>'
);
```

The Flink job must run in **batch** execution mode (`SET 'execution.runtime-mode' = 'BATCH';`).

A complete end-to-end example exercising every supported datatype is at `com.google.cloud.flink.bigquery.examples.IndirectWriteExample`.

### Indirect Sink Configurations

The indirect sink reuses the standard sink connection options (`projectId`, `dataset`, `table`, `quotaProjectId`, `credentialsOptions`) and adds the following:

| Property            | Data Type          | Description                                                                                                                                                                                                                                                                                                                    |
|---------------------|--------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `writeMode`         | WriteMode          | Must be set to `INDIRECT` to enable indirect writes. Defaults to `STORAGE_WRITE_API`. SQL key: `write.mode`.                                                                                                                                                                                                                   |
| `tempGcsPath`       | String             | GCS prefix where the connector stages Parquet files (e.g. `gs://my-staging-bucket/flink-bq`). The bucket must be in the **same region** as the destination BigQuery dataset. SQL key: `write.indirect.temp-gcs-path`. Required when `writeMode = INDIRECT`.                                                                    |
| `tempProject`       | String             | GCP project that owns `tempDataset`. Can be the destination project or a different one. SQL key: `write.indirect.temp-bigquery-project`. Required when `writeMode = INDIRECT`.                                                                                                                                                 |
| `tempDataset`       | String             | BigQuery dataset the connector uses to create temporary tables when a single load job would exceed BigQuery's 10,000-file / 15 TB limit. Must already exist in `tempProject` and reside in the same location as the destination. SQL key: `write.indirect.temp-bigquery-dataset`. Required when `writeMode = INDIRECT`.        |
| `bulkWriterFactory` | BulkWriter.Factory | Bulk writer factory for staging files on GCS in any BigQuery-load-job-compatible format (Parquet, Avro, ORC, CSV, or JSON). Must agree with `formatOptions`. The Table API path wires up a Parquet writer automatically from the table schema. Required for the DataStream API only.                                           |
| `formatOptions`     | FormatOptions      | BigQuery load-job `FormatOptions` applied to every load job submitted by this sink. Must agree with the file format produced by `bulkWriterFactory`; mismatches surface as runtime load-job failures. DataStream API only - the Table API wires this up automatically. Required when `writeMode = INDIRECT`.                   |
| `jobProject`        | String             | GCP project under which BigQuery load and copy jobs are submitted (i.e. where they are listed and billed). The destination table and temp tables are unaffected. SQL key: `write.indirect.bigquery-job-project`. Required when `writeMode = INDIRECT`.                                                                         |

### Indirect Sink Details [MUST READ]

* **Batch only.** The indirect sink rejects streaming execution at job-graph build time. Set `env.setRuntimeMode(RuntimeExecutionMode.BATCH)` before constructing the sink.
* **Always exactly-once.** The indirect sink ignores the `deliveryGuarantee` configuration; it is always exactly-once. The mechanism (deterministic BigQuery job IDs + idempotent write dispositions + atomic `COPY` for large loads) is documented in the design doc.
* **Append-only.** No CDC / upsert support, no `WRITE_TRUNCATE`. CDC mode is explicitly rejected.
* **No table auto-creation.** The destination table must exist with a matching schema before the job runs; `enableTableCreation` is explicitly rejected.
* **GCS cleanup is best-effort.** The connector deletes staged files after a successful load, but failed jobs or unclean shutdowns can leave orphans. The bucket lifecycle rule from the prerequisites is your safety net.
* **Temp-table cleanup is best-effort.** When the large-workload path kicks in, the connector deletes its temp tables after the atomic `COPY` succeeds, but failed jobs or unclean shutdowns can leave orphans in the temp dataset. The default `tableExpirationMs` from the prerequisites is your safety net.

### Relevant Files

* Sink can be created using `get` method at `com.google.cloud.flink.bigquery.sink.BigQuerySink`.
* Write mode enum is defined at `com.google.cloud.flink.bigquery.sink.WriteMode`.
* Sink configuration for Datastream API is defined at `com.google.cloud.flink.bigquery.sink.BigQuerySinkConfig`.
* Sink configuration for Table/SQL API is defined at `com.google.cloud.flink.bigquery.table.config.BigQuerySinkTableConfig`.
* Sample Flink SQL application for indirect writes is at `com.google.cloud.flink.bigquery.examples.IndirectWriteExample`.


## Source

### Bounded Source In Datastream API

Reads a BigQuery table and streams it records into your Flink pipeline as in avro format.

```java
// Sets source boundedness to Boundedness.BOUNDED
BigQuerySource<GenericRecord> source =
    BigQuerySource.readAvros(
        BigQueryReadOptions.builder()
        .setBigQueryConnectOptions(
            BigQueryConnectOptions.builder()
            .setProjectId(...)
            .setDataset(...)
            .setTable(...)
            .build())
        .setColumnNames(...)
        .setLimit(...)
        .setMaxRecordsPerSplitFetch(...)
        .setMaxStreamCount(...)
        .setRowRestriction(...)
        .setSnapshotTimestampInMillis(...)
        .build());
```

### Bounded Source In Table API

The Table API source supports projection push-down, limit push-down, filter
push-down, and partition push-down.

```java
// Note: Users must create and register a catalog table before reading and writing to them.

// final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
// env.enableCheckpointing(CHECKPOINT_INTERVAL);
// final StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

// Create the Config.
BigQueryTableConfig readTableConfig =  new BigQueryReadTableConfig.Builder()
        .table(...) // REQUIRED
        .quotaProjectId(...) // OPTIONAL
        .project(...) // REQUIRED
        .dataset(...) // REQUIRED
        .limit(...) // OPTIONAL
        .columnProjection(...) // OPTIONAL
        .snapshotTimestamp(...) // OPTIONAL
        .rowRestriction(...) // OPTIONAL
        .build();

// Create the catalog table.
tEnv.createTable(
        "bigQuerySourceTable",
         BigQueryTableSchemaProvider.getTableDescriptor(readTableConfig));
Table sourceTable = tEnv.from("bigQuerySourceTable");

// Fetch entries in this sourceTable
sourceTable = sourceTable.select($("*"));
```

### Source Configurations

The connector supports a number of options to configure the source.

| Property                  | Data Type          | Description                                                                                                                                                                                                                                                                                     |
|---------------------------|--------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `projectId`               | String             | Google Cloud Project ID of the table. This config is required, and assumes no default value.                                                                                                                                                                                                    |
| `quotaProjectId`          | String             | Google Cloud Project ID for billing / qutoa purposes                                                                                                                                                                                                                                            |
| `dataset`                 | String             | Dataset containing the table. This config is required, and assumes no default value.                                                                                                                                                                                                            |
| `table`                   | String             | BigQuery table name (not the full ID). This config is required, and assumes no default value.                                                                                                                                                                                                   |
| `credentialsOptions`      | CredentialsOptions | Google credentials for connecting to BigQuery. This config is optional, and default behavior is to use the `GOOGLE_APPLICATION_CREDENTIALS` environment variable.<br/>**Note**: The query bounded source only uses default application credentials.                                             |
| `columnNames`             | List&lt;String&gt; | Columns to project from the table. If unspecified, all columns are fetched.                                                                                                                                                                                                                     |
| `limit`                   | Integer            | Maximum number of rows to read from source table **per task slot**. If unspecified, all rows are fetched.                                                                                                                                                                                       |
| `maxRecordsPerSplitFetch` | Integer            | Maximum number of records to read from a split once Flink requests fetch. If unspecified, the default value used is 10000. <br/>**Note**: Configuring this number too high may cause memory pressure in the task manager, depending on the BigQuery record's size and total rows on the stream. |
| `avroProjectedBatchSize`  | Integer            | Opt in to projected, incremental Avro decoding with at most this many decoded rows per fetch. The decoder skips the fields outside `avroDecodePaths`, or `columnNames` when that list is empty, and this replaces `maxRecordsPerSplitFetch` for the enabled path. If unspecified, the default value 0 keeps the existing decoder. See [Opt-in bounded Avro decoding](#opt-in-bounded-avro-decoding). |
| `avroDecodePaths`         | List&lt;String&gt; | Dotted Avro field paths that the projected decoder keeps, down to the declared fields inside array elements. Used only when `avroProjectedBatchSize` is above 0, and does not change the read session's selected fields. If unspecified, the decoder keeps `columnNames`. The Table API sets these paths from the declared column types. |
| `maxStreamCount`          | Integer            | Maximum read streams to open during a read session. BigQuery can return fewer streams. If unspecified or 0, the maximum is 100× the source parallelism and the preferred minimum is 3× the source parallelism; when `inferParallelism` sized the source, both are 3× (at most 1000). An explicit maximum is also the preferred minimum unless `preferredMinStreamCount` is set. |
| `preferredMinStreamCount` | Integer            | Optional preferred minimum read streams, independent of `maxStreamCount`. SQL: `read.streams.preferred-min-count`. Unset preserves the derived minimum above; 0 requests no preferred minimum. Nonnegative and no greater than the effective maximum (validated once parallelism is known for a derived maximum). |
| `rowRestriction`          | String             | BigQuery SQL query for row filter pushdown. If unspecified, all rows are fetched.                                                                                                                                                                                                               |
| `snapshotTimeInMillis`    | Long               | Time (in milliseconds since epoch) for the BigQuery table snapshot to read. If unspecified, the latest snapshot is read.                                                                                                                                                                        |
| `inferParallelism`        | Boolean            | Flink 2.1 only. Infers the source parallelism at runtime under the adaptive batch scheduler. Default `true`. SQL: `scan.parallelism.infer`. See [Source parallelism in batch jobs](#source-parallelism-in-batch-jobs-flink-21). |
| `maxInferredParallelism`  | Integer            | Flink 2.1 only. Upper bound for the inferred parallelism. If unspecified, the scheduler's upper bound applies. SQL: `scan.parallelism.max`. |
| `inferenceBytesPerReader` | Long               | Flink 2.1 only. Bytes of BigQuery's scan estimate per reader; the inferred parallelism is the estimate divided by this, rounded up. Default 1 GiB; `0` uses the scheduler's `avg-data-volume-per-task`. SQL: `scan.parallelism.bytes-per-reader`. |

#### Source parallelism in batch jobs (Flink 2.1)

Under the adaptive batch scheduler (`execution.batch.adaptive.auto-parallelism.enabled`), the
source infers its own parallelism at runtime (Flink's `DynamicParallelismInference`). This is on
by default.

**How the parallelism is chosen**

- The source divides BigQuery's estimate of the bytes the read will scan by
  `scan.parallelism.bytes-per-reader` (default 1 GiB), rounds up, and clamps the result to
  `[1, bound]`.
- The bound is `execution.batch.adaptive.auto-parallelism.default-source-parallelism`, capped by
  `scan.parallelism.max`, by an explicit `read.streams.max-count`, and by BigQuery's limit of 1000
  streams per session.
- A read for which BigQuery creates no streams (an empty table, or a row restriction that prunes
  every partition) gets 1. A view, a missing estimate, or an estimate that fails or takes longer
  than 60 seconds gets the bound.
- `'scan.parallelism.bytes-per-reader' = '0'` divides by the scheduler's
  `avg-data-volume-per-task` instead. That is a 16 MiB shuffle-stage target, so most tables reach
  the bound.
- The scheduler only asks a source whose parallelism is undecided when the job graph is built
  (`parallelism.default` left at `-1`). A table with `scan.parallelism` set is never asked.

**Effect on a job**

- A standalone source vertex runs at the inferred parallelism, which is at most the bound it
  would have had without inference.
- A source chained into a vertex whose inputs are all broadcast (for example a `CROSS JOIN` on a
  one-row view) runs at the inferred parallelism instead of 1, because the scheduler takes the
  answer as that vertex's minimum.
- Sources that share a vertex run at the largest of their answers.

**Turning it off**

- For a table: `'scan.parallelism.infer' = 'false'`, or `setInferParallelism(false)` in the
  DataStream API. The source then offers no opinion: a standalone source vertex takes the
  scheduler's default source parallelism, and a source chained with only broadcast inputs runs
  at 1.
- For a query: `SELECT ... FROM t /*+ OPTIONS('scan.parallelism.infer' = 'false') */`.
- For a cluster, job or SQL session: set `table.exec.bigquery.infer-source-parallelism` to
  `false` in the Flink configuration, or run
  `SET 'table.exec.bigquery.infer-source-parallelism' = 'false';`. It is the default for tables
  whose DDL does not set `scan.parallelism.infer`; a table's own setting wins.

**Costs and limits**

- The estimate comes from table metadata. It reflects column projection and partition pruning,
  but not clustering or the selectivity of the row restriction, so it is an upper bound. Use
  `scan.parallelism.max` or a larger `scan.parallelism.bytes-per-reader` for heavily filtered
  reads.
- Each inferring source opens one extra single-stream read session per job run to get the
  estimate. The Storage Read API cannot close a session, so that stream counts toward the
  concurrent-stream quota until the session expires (about six hours).
- When the estimate decided the parallelism and `read.streams.max-count` is unset, the read
  session requests `3 × parallelism` streams (at most 1000) as both the maximum and the preferred
  minimum. An explicit `read.streams.preferred-min-count` stays the preferred minimum. In every
  other case the stream request is unchanged.

**Compared with `scan.parallelism`**

`scan.parallelism` fixes the parallelism at plan time, and the planner wraps a source whose
parallelism differs from the job default in a rebalance exchange. Under `ALL_EXCHANGES_BLOCKING`
that materializes the source's output once more and delays the next operator until the read
ends. Inferred parallelism is decided after the job graph is built, so the source stays chained
with the operators that follow it. Prefer inference when a job has several sources of different
sizes.

```sql
CREATE TABLE big_table (...) WITH (
    'connector' = 'bigquery',
    ...
    'scan.parallelism.max' = '160',              -- never more than 160 readers
    'scan.parallelism.bytes-per-reader' = '2gb'  -- optional; default 1gb
);

CREATE TABLE legacy_table (...) WITH (
    'connector' = 'bigquery',
    ...
    'scan.parallelism.infer' = 'false'           -- opt out
);
```

### Opt-in bounded Avro decoding

Set the connector table option `'read.avro.projected-batch-size' = '128'` to enable
projected, incremental Avro decoding in both the Flink 1.17 and 2.1 connectors.
The default is `0`, which keeps the existing decoder and fetch behavior unchanged.
Negative values are rejected. Values above 10,000 trigger a warning. This is a
configuration warning, not a hard limit or a memory guarantee; choose a batch size
that fits the row sizes in your table. The DataStream equivalent is
`BigQueryReadOptions.builder().setAvroProjectedBatchSize(128)`.

The enabled path builds an Avro reader schema from a list of dotted field paths.
Unselected fields are skipped during binary decoding, including nested fields in
nullable and repeated records. Paths are trimmed and blank entries are ignored. A
path that does not match a field, or that selects a field inside a field that is
not a record, fails the read. BigQuery Storage API column projection already
happens on the server; this is an additional decoder-side projection, not a
replacement for that pushdown.

The decoder paths come from these sources:

* **Table API and SQL:** the connector derives the paths from the declared column
  types. It follows `ROW` fields and the elements of `ARRAY` columns down to the
  declared leaves. For example, a column declared as
  `items ARRAY<ROW<sku STRING, qty INT>>` decodes only `items.sku` and `items.qty`,
  even though the read session must return each `items` element whole. A `MAP`,
  a scalar array, or a `ROW` without fields keeps its whole column.
* **DataStream API:** `BigQueryReadOptions.builder().setAvroDecodePaths(...)` sets
  the paths. They do not change the read session's selected fields, which still
  come from `columnNames`.
* **Neither:** the decoder uses the column names. An empty list means all columns.

Each fetch returns at most the configured number of decoded records. The decoder
retains its position within a response until the next fetch, rather than building
a list for the entire response. This option replaces the legacy
`maxRecordsPerSplitFetch` heuristic for the enabled path. When a split is
restored from a checkpoint, the restored offset counts toward the limit, so
the enabled path still respects a pushed-down limit after a failover.

This is a row-count bound, not a byte bound. A whole encoded Storage API response,
a single large projected row, and Flink's queued fetch batches can still occupy
memory. This does not change the Storage API response size or RPC prefetch policy.

Use a table `WITH` option, or a SQL table hint when dynamic table options are enabled:

```sql
SELECT id FROM events
/*+ OPTIONS('read.avro.projected-batch-size' = '128') */;
```

### Datatypes

BigQuery datatypes are transformed to Avro’s `GenericRecord` as follows:

| BigQuery Data Type | Converted Avro Datatype |
|--------------------|-------------------------|
| `STRING`           | `STRING`                |
| `GEOGRAPHY`        | `STRING`                |
| `BYTES`            | `BYTES`                 | 
| `INTEGER`          | `LONG`                  |
| `INT64`            | `LONG`                  |
| `FLOAT`            | `DOUBLE`                |
| `FLOAT64`          | `DOUBLE`                |
| `NUMERIC`          | `BYTES`                 |
| `BIGNUMERIC`       | `BYTES`                 |
| `BOOLEAN`          | `BOOLEAN`               |
| `BOOL`             | `BOOLEAN`               |
| `TIMESTAMP`        | `LONG`                  |
| `RECORD`           | `RECORD`                |
| `STRUCT`           | `RECORD`                |
| `DATE`             | `STRING`, `INT`         |
| `DATETIME`         | `STRING`                |
| `TIME`             | `STRING`, `LONG`        |
| `JSON`             | `STRING`                |

### Independent preferred minimum read streams

Set `'read.streams.preferred-min-count' = '1'` in a table's `WITH` options to request a preferred minimum of one stream while keeping its existing maximum. This is a hint, not a single-stream limit; BigQuery can return more streams up to the maximum, or fewer than the preferred minimum.

For a cluster, job or SQL session default without changing each table's DDL, set `table.exec.bigquery.preferred-min-stream-count` in the Flink configuration (`flink-conf`, `TableConfig`, or SQL `SET`):

```sql
SET 'table.exec.bigquery.preferred-min-stream-count' = '1';
```

A table's explicit `read.streams.preferred-min-count` takes precedence. With neither option set, the existing stream-count request is unchanged. The DataStream API exposes the same setting as `BigQueryReadOptions.Builder.setPreferredMinStreamCount`.

### Relevant Files

* Source factory methods are defined at `com.google.cloud.flink.bigquery.source.BigQuerySource`.
* Source configuration for Datastream API is defined at `com.google.cloud.flink.bigquery.source.config.BigQueryReadOptions`.
* Source configuration for Table/SQL API is defined at `com.google.cloud.flink.bigquery.table.config.BigQueryReadTableConfig`.
* BigQuery connection configuration is defined at `com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions`.
* Sample Flink application using connector is defined at `com.google.cloud.flink.bigquery.examples.BigQueryExample` for the Datastream API,
  and at `com.google.cloud.flink.bigquery.examples.BigQueryTableExample` for the Table API and SQL.


## Flink Metrics
Apache Flink allows collecting metrics internally to better understand the status of jobs and 
clusters during the development process.
Each operator in Flink maintains its own set of metrics,
which are collected by the Task Manager where the operator is running.
Currently, the Flink-BigQuery Connector 
supports collection and reporting of the following metrics in BigQuery sink:

| Metric Name                                        | Metric Description                                                                                                                                                                                                                                                                                                                                                               | Supported By (At-least Once Sink /Exactly Once Sink) |
|----------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------|
| `numberOfRecordsSeenByWriter`                      | Counter to keep track of the total number of records seen by the writer.                                                                                                                                                                                                                                                                                                         | At-least Once Sink, Exactly Once Sink                |
| `numberOfRecordsSeenByWriterSinceCheckpoint `      | Counter to keep track of the number of records seen by the writer since the last checkpoint.                                                                                                                                                                                                                                                                                     | At-least Once Sink, Exactly Once Sink                |
| `numberOfRecordsWrittenToBigQuery`                 | Counter to keep track of the number of records successfully written to BigQuery until now.                                                                                                                                                                                                                                                                                       | At-least Once Sink, Exactly Once Sink                |
| `numberOfRecordsWrittenToBigQuerySinceCheckpoint`  | Counter to keep track of the number of records successfully written to BigQuery since the last checkpoint.                                                                                                                                                                                                                                                                       | At-least Once Sink                                   |
| `numberOfRecordsBufferedByBigQuerySinceCheckpoint` | Counter to keep track of the number of records currently buffered by the Storage Write API stream before committing them to the BigQuery Table. These records will be added to the Table following [Two Phase Commit Protocol's](https://nightlies.apache.org/flink/flink-docs-release-1.20/api/java/org/apache/flink/api/connector/sink2/Committer.html) `commit()` invocation. | Exactly Once Sink                                    |

### Viewing Flink Metrics
* Flink offers a variety of metric reporters which the users could use to view these metrics.
* Flink’s [Metric Reporters](https://nightlies.apache.org/flink/flink-docs-master/docs/deployment/metric_reporters/) defines various pre-supported reporters that could be used to visualize metrics.
    * A basic example would be logging in the Flink Log File using [slf4J reporter](https://nightlies.apache.org/flink/flink-docs-master/docs/deployment/metric_reporters/#slf4j).
    * The following config needs to be added to `flink-conf.yaml` to enable reporting to the log file:
```yaml
// Enabling reporting and setting the reporter to slf4j
metrics.reporter.slf4j.class: org.apache.flink.metrics.slf4j.Slf4jReporter
// Fine Tune the Reporter Configuration
metrics.reporter.slf4j.interval: <TIME INTERVAL> //e.g. 10 SECONDS
```
* Once the config is modified to enable reporting metrics:
  * View the metric values in your application's log file.
  * These could also be viewed using the Flink Metrics UI **during runtime**.

## Example Application

The `flink-1.17-connector-bigquery-examples`  and `flink-1.17-connector-bigquery-table-api-examples`
modules offer a sample Flink application powered by the connector.
It can be found at `com.google.cloud.flink.bigquery.examples.BigQueryExample` for the Datastream API 
and at `com.google.cloud.flink.bigquery.examples.BigQueryTableExample` for the Table API and SQL.
It offers an intuitive hands-on application with elaborate guidance to test out the connector and 
its various configurations.


## Unsupported Features

The connector currently does not offer the following:

* Unbounded source
* Update or delete in sink
* Explicit connector artifact for non 1.17 Flink versions
* Dead letter queue

### Data Types

* When using the BigQuery sink, prefer long (64 bit integer) and double (64 bit float)
over smaller variants. This is because BigQuery upcasts numeric types to their largest variants.
For instance, check [Avro conversion](https://cloud.google.com/bigquery/docs/loading-data-cloud-storage-avro#avro_conversions)
and [issue 219](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/issues/219).
* Map type is not supported by BigQuery. Alternative is to use array of structs,
where each struct has fields `key` and `value`.
* Nullable array is not supported by BigQuery.
* Array with nullable element is not supported by BigQuery.
* Avro's decimal precision above 77 is not supported by BigQuery. NUMERIC handles precision up to 38,
and BIGNUMERIC up to 77.
* BigQuery's interval type is not supported by the connector.
* BigQuery's range type is not supported by the connector.


## FAQ

Detailed guide for known issues and troubleshooting can be found [here](https://github.com/GoogleCloudDataproc/flink-bigquery-connector/blob/main/TROUBLESHOOT.md).

### What is the pricing for the Storage API? 

See the [BigQuery Pricing Documentation](https://cloud.google.com/bigquery/pricing#storage-api).

### How do I authenticate outside GCE / Dataproc?

The connector needs an instance of a GoogleCredentials in order to connect to the BigQuery APIs. There are multiple options 
to provide it:
- The default is to load the JSON key from the `GOOGLE_APPLICATION_CREDENTIALS` environment variable, as described 
[here](https://cloud.google.com/docs/authentication/client-libraries).
- In case the environment variable cannot be changed, the credentials file can be configured as a connector option. The 
file should reside on the same path on all the nodes of the cluster.
- The [quota project](https://docs.cloud.google.com/docs/quotas/quota-project) can be set in the connector options or through the credentials.

### How to fix classloader error in Flink application?

Change Flink’s classloader strategy to `parent-first`. This can be made default in the flink-conf yaml.

### How to fix issues with checkpoint storage when running Flink on Dataproc?

Point flink-conf yaml’s `state.checkpoints.dir` to a bucket in Google Storage, as file system storages are more suitable 
for yarn applications.

### How to fix "Attempting to create more Sink Writers than allowed"?

The maximum parallelism of BigQuery sinks has been capped at 512 for US or EU multi-regions, and 128 for others.
Please set sink level parallelism or default job level parallelism accordingly.

### Why are certain records missing despite at-least-once or exactly-once consistency guarantee in the sink?

Records that cannot be serialized to BigQuery protobuf format are dropped with a warning being logged. In future, dead letter 
queues will be supported to store such records.

### Why is Flink checkpoint timing when using BigQuery sinks?

BigQuery sink writers are throttled before they can send data to BigQuery. A result of this throttling is a delay in the completion
of their first checkpoint. The recommended solution here is to increase the checkpoint timeout, to accommodate this slow start.

### Why is data not visible in BigQuery table with exactly-once consistency guarantee in the sink?

Exactly-once sink used the Two Phase Commit protocol, where data is committed to BigQuery tables only at checkpoints. A high 
level view of the architecture is:
- data between two checkpoints (say, n-1 and n) is buffered in BigQuery write streams, and
- this buffered data is committed to the BigQuery table when checkpoint (here, n) is successfully completed.

### Why does the exactly-once sink require explicitly setting the restart strategy?
Users are recommended to choose their application's restart strategy wisely and explicitly, to avoid incessant retries 
which can potentially eat up your BigQuery resource quota, and disrupt the BigQuery Storage API backend. Regardless of 
which strategy is adopted, the restarts must be finite and graciously spaced.
