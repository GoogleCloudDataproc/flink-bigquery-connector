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

package com.google.cloud.flink.bigquery.common.config;

import org.apache.flink.annotation.PublicEvolving;

import com.google.cloud.bigquery.storage.v1.StreamWriter;

import java.io.Serializable;

/**
 * Customizes the {@link StreamWriter}s used by the Storage Write API sink.
 *
 * <p>It is invoked for every StreamWriter the sink creates, after the connector has applied its own
 * settings and before the writer is built. The customizer is shipped to the task managers, hence it
 * must be serializable.
 *
 * <p>This is an advanced option: overriding settings the connector relies on, such as the writer
 * schema, the trace ID, the retry settings or the connection pool, can break the sink.
 */
@PublicEvolving
@FunctionalInterface
public interface StreamWriterCustomizer extends Serializable {

    void customize(StreamWriter.Builder builder);
}
