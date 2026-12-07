#!/bin/bash

# Copyright 2026 Google Inc. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the 'License');
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#            http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an 'AS IS' BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euxo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <flink-version> (e.g. 1.17 or 2.1)" >&2
  exit 1
fi

readonly FLINK_VERSION="$1"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
readonly REPO_ROOT
readonly FLINK_MODULE_POM="${REPO_ROOT}/flink-${FLINK_VERSION}-connector-bigquery/pom.xml"

if [[ ! -f "${FLINK_MODULE_POM}" ]]; then
  echo "ERROR: Unknown Flink version '${FLINK_VERSION}': ${FLINK_MODULE_POM} not found." >&2
  exit 1
fi

readonly PROJECT_ID="${PROJECT_ID:-testproject-398714}"
readonly DATASET_NAME="${DATASET_NAME:-write_testing_dataset}"
readonly BUILD_ID="${BUILD_ID:-local_$$}"
readonly SINK_PARALLELISM="${SINK_PARALLELISM:-4}"
readonly JOB_TIMEOUT="${JOB_TIMEOUT:-10m}"
readonly NESTED_SCHEMA_TABLE="${NESTED_SCHEMA_TABLE:-nestedSchemaTable}"
readonly ALL_DATATYPES_TABLE="${ALL_DATATYPES_TABLE:-allBigQueryDataTypesTable}"

readonly MVN_SETTINGS="${MVN_SETTINGS:-${REPO_ROOT}/cloudbuild/presubmit/gcp-settings.xml}"
# Read the shaded integration-test jar from the repo populated by presubmit.sh init rather than
# target/, because the unit-tests step runs 'mvn clean' concurrently.
readonly MVN_REPO="${MVN_REPO:-${REPO_ROOT}/.repository}"
# Resolve the Flink runtime classpath into an isolated repo per Flink version so concurrent
# e2e-tests-* and unit-tests steps do not race writing to /workspace/.repository (Maven 3.8 has no
# local-repo locking).
readonly E2E_MVN_REPO="${E2E_MVN_REPO:-/tmp/e2e-m2-${FLINK_VERSION}}"

export GOOGLE_CLOUD_PROJECT="${PROJECT_ID}"

cd "${REPO_ROOT}"

read_pom_property() {
  python3 - "$1" "$2" <<'EOF'
import sys
import xml.etree.ElementTree as ET

tree = ET.parse(sys.argv[1])
root = tree.getroot()
ns = {"m": "http://maven.apache.org/POM/4.0.0"}
elem = root.find(f"m:properties/m:{sys.argv[2]}", ns)
if elem is None or not elem.text or not elem.text.strip():
    sys.exit(f"Property {sys.argv[2]} not found in {sys.argv[1]}")
print(elem.text.strip())
EOF
}

PROJECT_VERSION="$(read_pom_property "${REPO_ROOT}/pom.xml" revision)"
LOG4J_VERSION="$(read_pom_property "${REPO_ROOT}/pom.xml" log4j.version)"
FLINK_FULL_VERSION="$(read_pom_property "${FLINK_MODULE_POM}" flink.version)"
readonly PROJECT_VERSION LOG4J_VERSION FLINK_FULL_VERSION

readonly ARTIFACT_ID="flink-${FLINK_VERSION}-connector-bigquery-integration-test"
readonly IT_JAR="${MVN_REPO}/com/google/cloud/flink/${ARTIFACT_ID}/${PROJECT_VERSION}/${ARTIFACT_ID}-${PROJECT_VERSION}.jar"

if [[ ! -f "${IT_JAR}" ]]; then
  echo "ERROR: Integration test jar not found at ${IT_JAR}. Run presubmit.sh init first." >&2
  exit 1
fi

readonly CP_FILE="/tmp/e2e-runtime-cp-${FLINK_VERSION}-$$.txt"
trap 'rm -f "${CP_FILE}"' EXIT

./mvnw -B -e \
  -s "${MVN_SETTINGS}" \
  -Dmaven.repo.local="${E2E_MVN_REPO}" \
  -f "${REPO_ROOT}/cloudbuild/presubmit/e2e/pom.xml" \
  -Dflink.version="${FLINK_FULL_VERSION}" \
  -Dlog4j.version="${LOG4J_VERSION}" \
  dependency:build-classpath \
  -DincludeScope=runtime \
  -Dmdep.outputFile="${CP_FILE}"

# Put the integration-test jar first so its shaded connector classes take precedence.
RUNTIME_CP="$(cat "${CP_FILE}")"
# An empty classpath would leave a trailing ':' (which Java reads as the current directory) and
# fail later with missing Flink classes, so stop here with a clear error instead.
if [[ -z "${RUNTIME_CP}" ]]; then
  echo "ERROR: Resolved an empty Flink ${FLINK_FULL_VERSION} runtime classpath from e2e/pom.xml." >&2
  exit 1
fi
readonly CLASSPATH="${IT_JAR}:${RUNTIME_CP}"

if [[ -n "${JAVA_HOME:-}" ]]; then
  readonly JAVA_BIN="${JAVA_HOME}/bin/java"
else
  readonly JAVA_BIN="java"
fi

readonly MAIN_CLASS="com.google.cloud.flink.bigquery.integration.BigQueryIntegrationTest"
# Cap availableProcessors() so LocalStreamEnvironment defaults parallelism to SINK_PARALLELISM
# (matching the nightly's parallelism.default=4) instead of spawning 32+ subtasks on N1_HIGHCPU_32.
readonly JAVA_OPTS=(
  -Xmx2g
  "-XX:ActiveProcessorCount=${SINK_PARALLELISM}"
  --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.util=ALL-UNNAMED
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
  --add-opens=java.base/java.io=ALL-UNNAMED
  --add-opens=java.base/java.net=ALL-UNNAMED
  --add-opens=java.base/java.nio=ALL-UNNAMED
  --add-opens=java.base/java.time=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
  "-Dlog4j2.configurationFile=${REPO_ROOT}/cloudbuild/presubmit/e2e/log4j2.properties"
  -cp "${CLASSPATH}"
  "${MAIN_CLASS}"
)

# Dots are not allowed in BigQuery table IDs; include Flink version and BUILD_ID so parallel
# 1.17/2.1 steps and concurrent PR builds never collide.
readonly FLINK_TAG="${FLINK_VERSION//./_}"
RUN_ID="$(echo "${BUILD_ID}" | tr -cd '[:alnum:]_' | cut -c 1-12)"
TIMESTAMP="$(date +"%Y%m%d%H%M%S")"
readonly RUN_ID TIMESTAMP
readonly TABLE_PREFIX="presubmit_${FLINK_TAG}_${RUN_ID}_${TIMESTAMP}"

run_scenario() {
  local scenario="$1"
  local source_table="$2"
  local dest_table="$3"
  local is_sql="$4"
  local exactly_once="$5"
  shift 5
  local extra_args=("$@")

  echo "=== [Flink ${FLINK_VERSION}] Starting scenario: ${scenario} (source=${source_table}, dest=${dest_table}, is_sql=${is_sql}, exactly_once=${exactly_once}) ==="
  local start_ts
  start_ts="$(date +%s)"

  local job_args=(
    --gcp-source-project "${PROJECT_ID}"
    --bq-source-dataset "${DATASET_NAME}"
    --bq-source-table "${source_table}"
    --gcp-dest-project "${PROJECT_ID}"
    --bq-dest-dataset "${DATASET_NAME}"
    --bq-dest-table "${dest_table}"
    --sink-parallelism "${SINK_PARALLELISM}"
    --enable-table-creation True
    --is-sql "${is_sql}"
    --exactly-once "${exactly_once}"
  )
  if [[ ${#extra_args[@]} -gt 0 ]]; then
    job_args+=("${extra_args[@]}")
  fi

  local job_exit=0
  timeout "${JOB_TIMEOUT}" "${JAVA_BIN}" "${JAVA_OPTS[@]}" "${job_args[@]}" || job_exit=$?

  if [[ "${job_exit}" -ne 0 ]]; then
    # Best-effort expiration in case the sink created the destination table before failing.
    bq --quiet --project_id="${PROJECT_ID}" update --expiration 3600 \
      "${PROJECT_ID}:${DATASET_NAME}.${dest_table}" >/dev/null 2>&1 || true
    echo "ERROR: [Flink ${FLINK_VERSION}] Scenario '${scenario}' failed during Flink job execution (exit=${job_exit})." >&2
    exit "${job_exit}"
  fi

  bq --quiet --project_id="${PROJECT_ID}" update --expiration 3600 \
    "${PROJECT_ID}:${DATASET_NAME}.${dest_table}"

  local assert_args=(
    --project_name "${PROJECT_ID}"
    --dataset_name "${DATASET_NAME}"
    --source "${source_table}"
    --destination_table_name "${dest_table}"
    --mode bounded
  )
  if [[ "${exactly_once}" == "True" ]]; then
    assert_args+=(--is_exactly_once)
  fi

  local assert_exit=0
  python3 "${REPO_ROOT}/cloudbuild/nightly/scripts/python-scripts/assert_table_count.py" \
    --alsologtostderr -- "${assert_args[@]}" || assert_exit=$?

  if [[ "${assert_exit}" -ne 0 ]]; then
    echo "ERROR: [Flink ${FLINK_VERSION}] Scenario '${scenario}' failed count verification (source=${source_table}, dest=${dest_table})." >&2
    exit "${assert_exit}"
  fi

  local elapsed=$(( $(date +%s) - start_ts ))
  echo "=== [Flink ${FLINK_VERSION}] Passed scenario: ${scenario} in ${elapsed}s ==="
}

SUITE_START_TS="$(date +%s)"
readonly SUITE_START_TS

# 1. Nested schema, DataStream API, exactly-once.
run_scenario "bounded-nested-schema-datastream-exo" \
  "${NESTED_SCHEMA_TABLE}" \
  "${TABLE_PREFIX}_nested_ds_exo" \
  "False" \
  "True"

# 2. Nested schema, Table API, at-least-once.
run_scenario "bounded-nested-schema-table-api-alo" \
  "${NESTED_SCHEMA_TABLE}" \
  "${TABLE_PREFIX}_nested_sql_alo" \
  "True" \
  "False"

# 3. All datatypes, Table API, at-least-once.
run_scenario "bounded-all-datatypes-table-api-alo" \
  "${ALL_DATATYPES_TABLE}" \
  "${TABLE_PREFIX}_alltypes_sql_alo" \
  "True" \
  "False"

# 4. BigQuery view over all datatypes, Table API, at-least-once.
readonly VIEW_NAME="${TABLE_PREFIX}_alltypes_view"
bq --quiet --project_id="${PROJECT_ID}" mk --expiration 3600 --use_legacy_sql=false \
  --view "SELECT * FROM \`${PROJECT_ID}.${DATASET_NAME}.${ALL_DATATYPES_TABLE}\`" \
  "${PROJECT_ID}:${DATASET_NAME}.${VIEW_NAME}"

run_scenario "bounded-view-table-api-alo" \
  "${VIEW_NAME}" \
  "${TABLE_PREFIX}_view_sql_alo" \
  "True" \
  "False" \
  --views-enabled True \
  --mat-project "${PROJECT_ID}" \
  --mat-dataset "${DATASET_NAME}"

readonly SUITE_ELAPSED=$(( $(date +%s) - SUITE_START_TS ))
echo "=== [Flink ${FLINK_VERSION}] All 4 e2e scenarios passed in ${SUITE_ELAPSED}s ==="
