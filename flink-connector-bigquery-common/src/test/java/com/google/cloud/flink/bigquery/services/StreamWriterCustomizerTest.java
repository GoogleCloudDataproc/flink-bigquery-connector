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

package com.google.cloud.flink.bigquery.services;

import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.common.config.StreamWriterCustomizer;
import org.junit.Test;
import org.mockito.Mockito;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

/** Tests for {@link StreamWriterCustomizer}. */
public class StreamWriterCustomizerTest {

    @Test
    public void customizerSurvivesSerializationOfConnectOptions() throws Exception {
        BigQueryConnectOptions options =
                BigQueryConnectOptions.builder()
                        .setProjectId("project")
                        .setDataset("dataset")
                        .setTable("table")
                        .setStreamWriterCustomizer(builder -> builder.setCompressorName("gzip"))
                        .build();

        BigQueryConnectOptions copy = InstantiationUtil.clone(options);
        StreamWriter.Builder builder = Mockito.mock(StreamWriter.Builder.class);
        copy.getStreamWriterCustomizer().customize(builder);

        Mockito.verify(builder).setCompressorName("gzip");
        assertThat(copy).isEqualTo(options);
    }

    @Test
    public void clientWithoutCustomizerSupportRejectsCustomizer() {
        BigQueryServices.StorageWriteClient client =
                Mockito.mock(BigQueryServices.StorageWriteClient.class, Mockito.CALLS_REAL_METHODS);

        assertThrows(
                UnsupportedOperationException.class,
                () -> client.createStreamWriter("stream", null, false, "trace", builder -> {}));
    }
}
