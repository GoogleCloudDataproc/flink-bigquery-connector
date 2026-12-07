#!/bin/bash

# Copyright 2024 Google LLC
# Licensed under the Apache License, Version 2.0 (the "License");

# This script replaces the default Dataproc Flink installation with Flink 2.1.0
# Dataproc optional components install BEFORE initialization actions.
# This means /usr/lib/flink already exists when this script runs.

set -euxo pipefail

export FLINK_VERSION="2.1.0"
export FLINK_TAR="flink-${FLINK_VERSION}-bin-scala_2.12.tgz"
export FLINK_YARN_JAR="flink-yarn-${FLINK_VERSION}.jar"

# archive.apache.org throttles heavy automated downloads (to 6-12 Mbps), which made this init
# action time out on most nights, so download copies staged once in GCS instead. The upstream
# URLs are only a fallback. A cluster can point at another staging location with the
# 'flink-staging-uri' metadata key (e.g. for testing in another project).
STAGING_URI="$(curl -sf -H 'Metadata-Flavor: Google' \
  http://metadata.google.internal/computeMetadata/v1/instance/attributes/flink-staging-uri || true)"
STAGING_URI="${STAGING_URI:-gs://flink-bq-connector-nightly-job/flink-bq-connector-scripts/flink-${FLINK_VERSION}}"
# GCS object names are exact, so a trailing slash would produce a '//' path that matches nothing.
STAGING_URI="${STAGING_URI%/}"

# fetch <file name> <destination> <upstream URL>
fetch() {
  if gcloud storage cp "${STAGING_URI}/$1" "$2"; then
    return
  fi
  echo "WARNING: could not copy $1 from ${STAGING_URI}; downloading it from $3" >&2
  wget -q --timeout=60 --tries=3 -O "$2" "$3"
}

fetch "${FLINK_TAR}" "/tmp/${FLINK_TAR}" \
  "https://archive.apache.org/dist/flink/flink-${FLINK_VERSION}/${FLINK_TAR}"
tar -xzf "/tmp/${FLINK_TAR}" -C /usr/lib

# Stop any running Flink HistoryServer or processes
systemctl stop flink-history-server || true

mv /usr/lib/flink /usr/lib/flink-dataproc
mv "/usr/lib/flink-${FLINK_VERSION}" /usr/lib/flink

# Copy Dataproc configuration so YARN and History Server integration works
cp -a /usr/lib/flink-dataproc/conf/* /usr/lib/flink/conf/

# Flink 2.1 natively supports gs:// filesystems via an optional plugin located in /opt.
# We must move it into the active /plugins directory so job checkpoints sent to gs:// do not crash!
mkdir -p /usr/lib/flink/plugins/gs-fs-hadoop
cp /usr/lib/flink/opt/flink-gs-fs-hadoop-*.jar /usr/lib/flink/plugins/gs-fs-hadoop/ || true

# The Dataproc agent constructs the classpath for Flink jobs by globbing /usr/lib/flink/lib/*.
# It natively ignores the HADOOP_CLASSPATH environment variable inside flink-env.sh.
# Since Flink 2.0 no longer bundles YARN/Hadoop support, we must symlink the Hadoop and YARN client jars directly into Flink s lib directory so Dataproc natively loads them.
find /usr/lib/hadoop/ /usr/lib/hadoop-hdfs/ /usr/lib/hadoop-mapreduce/ /usr/lib/hadoop-yarn/ -type f -name "*.jar" ! -name "*test*" ! -name "commons-cli-*" ! -name "slf4j-*" ! -name "log4j-*" ! -name "reload4j-*" -exec ln -sf {} /usr/lib/flink/lib/ \; 2>/dev/null || true
# Flink 2.0+ deprecated and moved YARN support out of the main distribution.
# Dataproc requires YARN to submit jobs, so we must manually download the flink-yarn plugin.
fetch "${FLINK_YARN_JAR}" "/usr/lib/flink/lib/${FLINK_YARN_JAR}" \
  "https://repo1.maven.org/maven2/org/apache/flink/flink-yarn/${FLINK_VERSION}/${FLINK_YARN_JAR}"

ln -sf /usr/lib/flink/bin/flink /usr/bin/flink

systemctl restart flink-history-server || true

# Dataproc natively relies on 'yarn-per-job' mode which Apache Flink 2.0+ completely removed.
# Because Dataproc doesn't natively boot a background YARN session service, 
# 'yarn-session' executions will crash because they cannot find an active session!
# We must start a background session aggressively here so jobs can natively latch on.
ROLE="$(/usr/share/google/get_metadata_value attributes/dataproc-role)"
if [[ "${ROLE}" == 'Master' ]]; then
  # Init actions run on all nodes at once, so the workers' NodeManagers may not have registered
  # with YARN yet. Starting the session then fails with "maximum number of virtual cores 0", and
  # every job on the cluster silently does nothing, so wait for a running NodeManager first.
  nodes_running=false
  for _ in {1..60}; do
    if yarn node -list -states RUNNING 2>/dev/null | grep -q 'Total Nodes: *[1-9]'; then
      nodes_running=true
      break
    fi
    sleep 5
  done
  yarn node -list -states RUNNING || true
  if [[ "${nodes_running}" != true ]]; then
    echo "ERROR: No running YARN NodeManagers after 5 minutes; can't start the Flink session." >&2
    exit 1
  fi
  echo "Booting detached Flink 2.1 YARN Session cluster..."
  # No '|| true': without a session, jobs can't run, so fail cluster creation instead.
  sudo -H -u flink bash -c 'export HADOOP_CONF_DIR=/etc/hadoop/conf && /usr/lib/flink/bin/yarn-session.sh -d -jm 2g -tm 2g -s 2'
fi

echo "Flink ${FLINK_VERSION} installation complete."
