/*
 * Copyright (C) 2024 Google Inc.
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

package com.google.cloud.flink.bigquery.sink.serializer;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.cloud.Timestamp;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.storage.v1.BigDecimalByteStringEncoder;
import com.google.cloud.flink.bigquery.common.config.BigQueryConnectOptions;
import com.google.cloud.flink.bigquery.common.utils.AvroToBigQuerySchemaTransform;
import com.google.cloud.flink.bigquery.sink.BigQuerySinkConfig;
import com.google.cloud.flink.bigquery.sink.WriteMode;
import com.google.cloud.flink.bigquery.sink.exceptions.BigQuerySerializationException;
import com.google.cloud.flink.bigquery.source.reader.deserializer.AvroToRowDataConverters;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.generic.IndexedRecord;
import org.assertj.core.api.Assertions;
import org.junit.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.google.cloud.flink.bigquery.sink.serializer.TestBigQuerySchemas.getAvroSchemaFromFieldString;
import static com.google.cloud.flink.bigquery.sink.serializer.TestBigQuerySchemas.getRecordSchema;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/** Test to check the RowData to proto Serializer. */
public class RowDataToProtoSerializerTest {

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Primitive types supported by
     * BigQuery.
     *
     * <ul>
     *   <li>BQ Type - Converted Table API Schema Type
     *   <li>"INTEGER" - LONG
     *   <li>"FLOAT" - FLOAT
     *   <li>"STRING" - STRING
     *   <li>"BOOLEAN" - BOOLEAN
     *   <li>"BYTES" - BYTES
     * </ul>
     */
    @Test
    public void testAllBigQuerySupportedPrimitiveTypesConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRequiredPrimitiveTypes();
        Schema avroSchema = bigQuerySchemaProvider.getAvroSchema();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        byte[] byteArray = "Any String you want".getBytes();
        GenericRowData row = new GenericRowData(6);
        row.setField(0, -7099548873856657385L);
        row.setField(1, 0.5616495161359795);
        row.setField(2, StringData.fromString("String"));
        row.setField(3, true);
        row.setField(4, byteArray);
        GenericRowData innerRow = new GenericRowData(1);
        innerRow.setField(0, StringData.fromString("hello"));
        row.setField(5, innerRow);

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        assertEquals(-7099548873856657385L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(0.5616495161359795, message.getField(descriptor.findFieldByNumber(2)));
        assertEquals("String", message.getField(descriptor.findFieldByNumber(3)));
        assertEquals(true, message.getField(descriptor.findFieldByNumber(4)));
        assertEquals(
                ByteString.copyFrom(byteArray), message.getField(descriptor.findFieldByNumber(5)));
        Descriptors.FieldDescriptor fieldDescriptor = descriptor.findFieldByNumber(6);
        message = (DynamicMessage) message.getField(fieldDescriptor);
        assertEquals(
                "hello",
                message.getField(
                        descriptor
                                .findNestedTypeByName(fieldDescriptor.toProto().getTypeName())
                                .findFieldByNumber(1)));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Primitive types supported by
     * BigQuery. However <code>null</code> value is passed to the record field to test for error.
     */
    @Test
    public void testAllBigQuerySupportedPrimitiveTypesConversionToDynamicMessageIncorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        // -- Non-nullable Schema for descriptor
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRequiredPrimitiveTypes();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        // -- Nullable Schema for descriptor
        Schema avroSchema =
                TestBigQuerySchemas.getSchemaWithNullablePrimitiveTypes().getAvroSchema();

        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        GenericRowData row = new GenericRowData(6);
        row.setField(0, null);
        row.setField(1, null);
        row.setField(2, null);
        row.setField(3, null);
        row.setField(4, null);
        row.setField(5, null);

        // Check for the desired results.
        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                rowDataSerializer.getDynamicMessageFromRowData(
                                        row, descriptor, logicalType));
        Assertions.assertThat(exception)
                .hasMessageContaining("Received null value for non-nullable field");
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Primitive types supported by
     * Avro but not offered by BigQuery.
     *
     * <ul>
     *   <li>DOUBLE
     *   <li>ENUM - STRING
     *   <li>FIXED - VARBINARY(size)
     *   <li>INT
     * </ul>
     */
    @Test
    public void testAllRemainingAvroSupportedPrimitiveTypesConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRemainingPrimitiveTypes();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        Schema avroSchema = bigQuerySchemaProvider.getAvroSchema();
        byte[] byteArray = "Any String you want".getBytes();

        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        GenericRowData row = new GenericRowData(4);
        row.setField(0, 1234);
        row.setField(1, byteArray);
        row.setField(2, 12345.6789f);
        // Enum remains the same as "String"
        row.setField(3, StringData.fromString("C"));

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        assertEquals(1234L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(
                ByteString.copyFrom(byteArray), message.getField(descriptor.findFieldByNumber(2)));
        assertEquals((double) 12345.6789f, message.getField(descriptor.findFieldByNumber(3)));
        assertEquals("C", message.getField(descriptor.findFieldByNumber(4)));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Primitive types supported by
     * Table API Schema but not offered by BigQuery. However <code>null</code> value is passed to
     * the record field to test for error.
     */
    @Test
    public void testAllRemainingAvroSupportedPrimitiveTypesConversionToDynamicMessageIncorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        // -- Non-nullable Schema for descriptor
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRemainingPrimitiveTypes();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        // -- Nullable Schema for descriptor
        Schema avroSchema =
                TestBigQuerySchemas.getSchemaWithUnionOfRemainingPrimitiveTypes().getAvroSchema();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        GenericRowData row = new GenericRowData(4);
        row.setField(0, null);
        row.setField(1, null);
        row.setField(2, null);
        row.setField(3, null);

        // Check for the desired error.
        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                rowDataSerializer.getDynamicMessageFromRowData(
                                        row, descriptor, logicalType));
        Assertions.assertThat(exception)
                .hasMessageContaining("Received null value for non-nullable field");
    }

    /**
     * Test to check <code>serialize()</code> for Primitive types supported by BigQuery, but the
     * fields are <b>NULLABLE</b>, so conversion of <code>null</code> is tested - serialized byte
     * string should be empty.
     *
     * @throws BigQuerySerializationException
     */
    @Test
    public void testAllBigQuerySupportedNullablePrimitiveTypesConversionToEmptyByteStringCorrectly()
            throws BigQuerySerializationException {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithNullablePrimitiveTypes();
        Schema avroSchema = bigQuerySchemaProvider.getAvroSchema();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        GenericRowData row = new GenericRowData(6);
        row.setField(0, null);
        row.setField(1, null);
        row.setField(2, null);
        row.setField(3, null);
        row.setField(4, null);
        row.setField(5, null);

        // Form the Byte String.
        ByteString byteString = rowDataSerializer.serialize(row);

        // Check for the desired results.
        assertEquals("", byteString.toStringUtf8());
    }

    /**
     * Test to check <code>serialize()</code> for Primitive types supported Avro but not by
     * BigQuery, but the fields are <b>NULLABLE</b>, so conversion of <code>null</code> is tested -
     * serialized byte string should be empty.
     *
     * @throws BigQuerySerializationException
     */
    @Test
    public void
            testUnionOfAllRemainingAvroSupportedPrimitiveTypesConversionToEmptyByteStringCorrectly()
                    throws BigQuerySerializationException {
        // Obtaining the Schema Provider and the Avro-Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithUnionOfRemainingPrimitiveTypes();
        Schema avroSchema = bigQuerySchemaProvider.getAvroSchema();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        GenericRowData row = new GenericRowData(6);
        row.setField(0, null);
        row.setField(1, null);
        row.setField(2, null);
        row.setField(3, null);
        row.setField(4, null);
        row.setField(5, null);

        // Form the Byte String.
        ByteString byteString = rowDataSerializer.serialize(row);

        // Check for the desired results.
        assertEquals("", byteString.toStringUtf8());
    }

    // ------------Test Schemas with UNION of Different Types (Excluding Primitive and Logical)
    /**
     * Test to check <code>serialize()</code> for NULLABLE ARRAY type.<br>
     * Since BigQuery does not support OPTIONAL/NULLABLE arrays, descriptor is created with ARRAY of
     * type float.<br>
     * A record is created with <code>null</code> value for this field. <br>
     * Byte String is expected to be empty (as Storage API will automatically cast it as <code>[]
     * </code>)
     *
     * @throws BigQuerySerializationException
     */
    @Test
    public void testUnionOfArrayConversionToDynamicMessageCorrectly()
            throws BigQuerySerializationException {
        GenericRowData row = new GenericRowData(1);
        row.setField(0, null);

        // -- Obtaining the non-nullable type for descriptor
        String nonNullFieldString =
                "\"fields\": [\n"
                        + "   {\"name\": \"array_field_union\", \"type\": {\"type\": \"array\","
                        + " \"items\": \"float\"}}\n"
                        + " ]";
        Schema nonNullSchema = getAvroSchemaFromFieldString(nonNullFieldString);
        BigQuerySchemaProvider bigQuerySchemaProvider =
                new BigQuerySchemaProviderImpl(nonNullSchema);

        // Form the Dynamic Message via the serializer.
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(nonNullSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        ByteString byteString = rowDataSerializer.serialize(row);

        // Check for the desired results.
        assertEquals("", byteString.toStringUtf8());
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Logical types supported
     * BigQuery.
     *
     * <ul>
     *   <li>BQ Type - Converted Avro Type {Logical Type}
     *   <li>"TIMESTAMP" - LONG (microseconds since EPOCH) {timestamp-micros}
     *   <li>"TIME" - LONG (microseconds since MIDNIGHT) {time-micros}
     *   <li>"DATETIME" - INTEGER/LONG (microseconds since MIDNIGHT) {local-timestamp-micros}
     *   <li>"DATE" - INTEGER (number of days since EPOCH) {date}
     *   <li>"NUMERIC" - STRING {decimal, isNumeric}
     *   <li>"BIGNUMERIC" - STRING {decimal}
     *   <li>"GEOGRAPHY" - STRING {geography_wkt}
     *   <li>"JSON" - STRING {Json}
     * </ul>
     */
    @Test
    public void testAllBigQueryAvroSupportedLogicalTypesConversionToDynamicMessageCorrectly() {
        // Delete BIGNUMERIC AS IT IS NOT SUPPORTED YET.
        String mode = "REQUIRED";
        List<TableFieldSchema> fields =
                Arrays.asList(
                        new TableFieldSchema()
                                .setName("timestamp")
                                .setType("TIMESTAMP")
                                .setMode(mode),
                        new TableFieldSchema().setName("time").setType("TIME").setMode(mode),
                        new TableFieldSchema()
                                .setName("datetime")
                                .setType("DATETIME")
                                .setMode(mode),
                        new TableFieldSchema().setName("date").setType("DATE").setMode(mode),
                        new TableFieldSchema()
                                .setName("numeric_field")
                                .setType("NUMERIC")
                                .setMode(mode),
                        new TableFieldSchema()
                                .setName("geography")
                                .setType("GEOGRAPHY")
                                .setMode(mode),
                        new TableFieldSchema().setName("Json").setType("JSON").setMode(mode));

        TableSchema tableSchema = new TableSchema().setFields(fields);
        BigQuerySchemaProvider bigQuerySchemaProvider = new BigQuerySchemaProviderImpl(tableSchema);
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();

        // CONTINUE WITH THE TEST.
        Schema avroSchema = bigQuerySchemaProvider.getAvroSchema();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(avroSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        BigDecimal bigDecimal = new BigDecimal("1234.567891011");
        byte[] bytes = bigDecimal.unscaledValue().toByteArray();

        IndexedRecord record =
                new GenericRecordBuilder(avroSchema)
                        .set("timestamp", Timestamp.parseTimestamp("2024-03-20T07:20:50.269000"))
                        .set("time", 50546554456L)
                        .set("datetime", "2024-03-20T13:59:04.787424")
                        .set("date", 19802)
                        .set("numeric_field", ByteBuffer.wrap(bytes))
                        .set("geography", "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (3 4, 5 6))")
                        .set("Json", "{\"FirstName\": \"John\", \"LastName\": \"Doe\"}")
                        .build();

        RowType bqRowType = (RowType) logicalType;
        AvroToRowDataConverters.AvroToRowDataConverter converter =
                AvroToRowDataConverters.createRowConverter(
                        bqRowType,
                        bqRowType.getFieldNames().stream()
                                .map(f -> new String[] {f})
                                .toArray(String[][]::new));
        RowData row = (RowData) converter.convert(record);

        // Check the expected value.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);
        assertEquals(1710919250269000L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals("14:02:26.554456", message.getField(descriptor.findFieldByNumber(2)));
        assertEquals(
                "2024-03-20T13:59:04.787424", message.getField(descriptor.findFieldByNumber(3)));
        assertEquals(19802, message.getField(descriptor.findFieldByNumber(4)));
        assertEquals(bigDecimal.toPlainString(), message.getField(descriptor.findFieldByNumber(5)));
        assertEquals(
                "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (3 4, 5 6))",
                message.getField(descriptor.findFieldByNumber(6)));
        assertEquals(
                "{\"FirstName\": \"John\", \"LastName\": \"Doe\"}",
                message.getField(descriptor.findFieldByNumber(7)));
    }

    /**
     * Test to check <code>serialize()</code> for NULLABLE ARRAY of Type RECORD.<br>
     * Since BigQuery does not support OPTIONAL/NULLABLE arrays, descriptor is created with ARRAY of
     * type RECORD.<br>
     * A record is created with <code>null</code> value for this field. <br>
     * Byte String is expected to be empty (as Storage API will automatically cast it as <code>[]
     * </code>)
     *
     * @throws BigQuerySerializationException
     */
    @Test
    public void testUnionOfArrayOfRecordConversionToDynamicMessageCorrectly()
            throws BigQuerySerializationException {
        // Obtaining the Schema Provider and the Avro-Record.
        // -- Obtaining the nullable type for record formation
        GenericRowData row = new GenericRowData(1);
        row.setField(0, null);

        // -- Obtaining the non-nullable type for descriptor
        String nonNullFieldString =
                "\"fields\": [\n"
                        + "   {\"name\": \"array_of_records_union\", \"type\": "
                        + "{\"type\": \"array\", \"items\": {\"name\": \"inside_record_union\", "
                        + "\"type\": \"record\", \"fields\": "
                        + "[{\"name\": \"value\", \"type\": \"long\"},"
                        + "{\"name\": \"another_value\",\"type\": \"string\"}]}}}\n"
                        + " ]";
        Schema nonNullSchema = getAvroSchemaFromFieldString(nonNullFieldString);
        BigQuerySchemaProvider bigQuerySchemaProvider =
                new BigQuerySchemaProviderImpl(nonNullSchema);

        // Form the Dynamic Message via the serializer.
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(nonNullSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        ByteString byteString = rowDataSerializer.serialize(row);

        // Check for the desired results.
        assertEquals("", byteString.toStringUtf8());
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Logical types supported by avro
     * but not by BigQuery.
     *
     * <ul>
     *   <li>BQ Type - Converted Row Data Type {Logical Type}
     *   <li>"ts_millis" - LONG (milliseconds since EPOCH) {timestamp-millis}
     *   <li>"time_millis" - INTEGER (milliseconds since MIDNIGHT) {time-millis}
     *   <li>"lts_millis" - INTEGER (milliseconds since EPOCH) {local-timestamp-millis}
     *   <li>"uuid" - STRING (uuid string) {uuid}
     * </ul>
     */
    @Test
    public void testAllRemainingAvroSupportedLogicalTypesConversionToDynamicMessageCorrectly() {
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRemainingLogicalTypes();

        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();

        GenericRowData row = new GenericRowData(4);
        row.setField(0, TimestampData.fromEpochMillis(1710919250269L));
        row.setField(1, 45745727);
        row.setField(2, TimestampData.fromEpochMillis(1710938587462L));
        row.setField(3, StringData.fromString("8e25e7e5-0dc5-4292-b59b-3665b0ab8280"));

        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);
        assertEquals(1710919250269000L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals("12:42:25.727", message.getField(descriptor.findFieldByNumber(2)));
        assertEquals(
                "2024-03-20T12:43:07.462000", message.getField(descriptor.findFieldByNumber(3)));
        assertEquals(
                "8e25e7e5-0dc5-4292-b59b-3665b0ab8280",
                message.getField(descriptor.findFieldByNumber(4)));
    }

    /**
     * Test to check <code>serialize()</code> for Logical types supported by avro but not by
     * BigQuery. However, the bigquery fields are <code>NULLABLE</code> so expecting an empty byte
     * string.
     *
     * @throws BigQuerySerializationException
     */
    @Test
    public void
            testUnionOfAllRemainingAvroSupportedLogicalTypesConversionToEmptyByteStringCorrectly()
                    throws BigQuerySerializationException {
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithUnionOfLogicalTypes();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(4);
        row.setField(0, null);
        row.setField(1, null);
        row.setField(2, null);
        row.setField(3, null);

        ByteString byteString = rowDataSerializer.serialize(row);
        assertEquals("", byteString.toStringUtf8());
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Record type schema having an
     * ARRAY field.
     */
    @Test
    public void testRecordOfArrayConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Avro-Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfArray();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        List<Boolean> arrayList = Arrays.asList(false, true, false);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(1);
        innerRow.setField(0, new GenericArrayData(arrayList.toArray()));
        row.setField(0, innerRow);

        Descriptors.FieldDescriptor fieldDescriptor = descriptor.findFieldByNumber(1);

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        message = (DynamicMessage) message.getField(fieldDescriptor);
        assertEquals(
                arrayList,
                message.getField(
                        descriptor
                                .findNestedTypeByName(fieldDescriptor.toProto().getTypeName())
                                .findFieldByNumber(1)));
    }

    /**
     * Test to check <code>serialize()</code> for a REQUIRED RECORD. <br>
     * A record is created with <code>null</code> value for this field. <br>
     * This record is attempted to be serialized for a REQUIRED field, and is expected to throw an
     * error.
     */
    @Test
    public void testNullableRecordToByteStringIncorrectly() {
        // Obtaining the Schema Provider and the Avro-Record.
        String recordSchemaString =
                "\"fields\":[{\"name\": \"record_field_union\", \"type\":"
                        + getRecordSchema("inner_record")
                        + " }]";
        Schema recordSchema = getAvroSchemaFromFieldString(recordSchemaString);
        // -- Obtain the schema provider for descriptor with RECORD of MODE Required.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                new BigQuerySchemaProviderImpl(recordSchema);
        // -- Obtain the nullable type for descriptor
        Schema nullableRecordSchema =
                TestBigQuerySchemas.getSchemaWithUnionOfRecord().getAvroSchema();
        // -- Form a Null record.
        GenericRowData row = new GenericRowData(1);
        row.setField(0, null);

        // Try to serialize, Form the Dynamic Message via the serializer.
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(nullableRecordSchema)
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        BigQuerySerializationException exception =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataSerializer.serialize(row));

        // Check for the desired results.
        Assertions.assertThat(exception)
                .hasMessageContaining("Error while serialising Row Data record: +I(null)");
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Record type schema having an
     * ARRAY field. However, an invalid value (integer value instead of Array) is passed to test for
     * error.
     */
    @Test
    public void testRecordOfArrayConversionToDynamicMessageIncorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfArray();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();

        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(1);
        innerRow.setField(0, 12345);
        row.setField(0, innerRow);

        RuntimeException exception =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                rowDataSerializer.getDynamicMessageFromRowData(
                                        row, descriptor, logicalType));
        Assertions.assertThat(exception)
                .hasMessageFindingMatch(
                        "(class)? ?java.lang.Integer cannot be cast to (class)? ?org.apache.flink.table.data.ArrayData");
    }

    /**
     * Test to check <code>serialize()</code> for Record type schema having a UNION field (with
     * null). Since the record has a union of NULL field, <code>null</code> value is serialized. The
     * serialized byte string is checked to be empty.
     */
    @Test
    public void testRecordOfUnionSchemaConversionToEmptyByteStringCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfUnionType();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();

        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(1);
        innerRow.setField(0, null);
        row.setField(0, innerRow);

        Descriptors.FieldDescriptor fieldDescriptor = descriptor.findFieldByNumber(1);

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        ByteString byteString = ((DynamicMessage) message.getField(fieldDescriptor)).toByteString();
        assertEquals("", byteString.toStringUtf8());
    }

    /**
     * Test to check <code>serialize()</code> for Record type schema having a UNION field (of null
     * and boolean). To check an invalid value, an Integer is passed.
     */
    @Test
    public void testRecordOfUnionSchemaConversionToEmptyByteStringIncorrectly() {
        // Obtaining the Schema Provider and the Avro-Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfUnionType();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(1);
        innerRow.setField(0, 12345);
        row.setField(0, innerRow);

        RuntimeException exception =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                rowDataSerializer.getDynamicMessageFromRowData(
                                        row, descriptor, logicalType));
        Assertions.assertThat(exception)
                .hasMessageFindingMatch(
                        "(class)? ?java.lang.Integer cannot be cast to (class)? ?java.lang.Boolean");
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Record type schema having a
     * RECORD type field.
     */
    @Test
    public void testRecordOfRecordConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfRecord();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(1);
        GenericRowData innerInnerRow = new GenericRowData(2);
        innerInnerRow.setField(0, 7267611125055979836L);
        innerInnerRow.setField(1, StringData.fromString("yllgqpemxjnpsoaqlwlgbqjkywxnavntf"));
        innerRow.setField(0, innerInnerRow);
        row.setField(0, innerRow);

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        message = (DynamicMessage) message.getField(descriptor.findFieldByNumber(1));
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(1).toProto().getTypeName());
        message = (DynamicMessage) message.getField(descriptor.findFieldByNumber(1));
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(1).toProto().getTypeName());
        assertEquals(7267611125055979836L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(
                "yllgqpemxjnpsoaqlwlgbqjkywxnavntf",
                message.getField(descriptor.findFieldByNumber(2)));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Record type schema having all
     * Primitive type fields (supported by BigQuery).
     */
    @Test
    public void testRecordOfAllBigQuerySupportedPrimitiveTypeConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfPrimitiveTypes();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(6);
        byte[] byteArray = "Any String you want".getBytes();
        innerRow.setField(0, -7099548873856657385L);
        innerRow.setField(1, 0.5616495161359795);
        innerRow.setField(2, StringData.fromString("String"));
        innerRow.setField(3, true);
        innerRow.setField(4, byteArray);
        GenericRowData innerInnerRow = new GenericRowData(1);
        innerInnerRow.setField(0, StringData.fromString("hello"));
        innerRow.setField(5, innerInnerRow);
        row.setField(0, innerRow);

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        message = (DynamicMessage) message.getField(descriptor.findFieldByNumber(1));
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(1).toProto().getTypeName());
        assertEquals(-7099548873856657385L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(0.5616495161359795, message.getField(descriptor.findFieldByNumber(2)));
        assertEquals("String", message.getField(descriptor.findFieldByNumber(3)));
        assertEquals(true, message.getField(descriptor.findFieldByNumber(4)));
        assertEquals(
                ByteString.copyFrom(byteArray), message.getField(descriptor.findFieldByNumber(5)));
        Descriptors.FieldDescriptor fieldDescriptor = descriptor.findFieldByNumber(6);
        message = (DynamicMessage) message.getField(fieldDescriptor);
        assertEquals(
                "hello",
                message.getField(
                        descriptor
                                .findNestedTypeByName(fieldDescriptor.toProto().getTypeName())
                                .findFieldByNumber(1)));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Record type schema having all
     * Primitive type fields (supported by Avro, not by BigQuery).
     */
    @Test
    public void
            testRecordOfAllRemainingAvroSupportedPrimitiveTypeConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfRemainingPrimitiveTypes();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(4);
        byte[] byteArray = "Any String you want".getBytes();
        innerRow.setField(0, 1234);
        innerRow.setField(1, byteArray);
        innerRow.setField(2, Float.valueOf("12345.6789"));
        innerRow.setField(3, StringData.fromString("C"));
        row.setField(0, innerRow);

        // Form the Dynamic Message via the serializer.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        message = (DynamicMessage) message.getField(descriptor.findFieldByNumber(1));
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(1).toProto().getTypeName());
        assertEquals(1234L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(
                ByteString.copyFrom(byteArray), message.getField(descriptor.findFieldByNumber(2)));
        assertEquals((double) 12345.6789f, message.getField(descriptor.findFieldByNumber(3)));
        assertEquals("C", message.getField(descriptor.findFieldByNumber(4)));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for Record type schema having all
     * Logical type fields (supported by Avro, not by BigQuery).
     */
    @Test
    public void
            testRecordOfAllRemainingAvroSupportedLogicalTypeConversionToDynamicMessageCorrectly() {
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithRecordOfRemainingLogicalTypes();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(4);
        innerRow.setField(0, TimestampData.fromInstant(Instant.parse("2024-03-20T12:50:50.269Z")));
        innerRow.setField(1, 45745727);
        innerRow.setField(2, TimestampData.fromEpochMillis(1710938587462L));
        innerRow.setField(3, StringData.fromString("8e25e7e5-0dc5-4292-b59b-3665b0ab8280"));
        row.setField(0, innerRow);

        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);
        message = (DynamicMessage) message.getField(descriptor.findFieldByNumber(1));
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(1).toProto().getTypeName());
        assertEquals("12:42:25.727", message.getField(descriptor.findFieldByNumber(2)));
        assertEquals(
                "2024-03-20T12:43:07.462000", message.getField(descriptor.findFieldByNumber(3)));
        assertEquals(
                "8e25e7e5-0dc5-4292-b59b-3665b0ab8280",
                message.getField(descriptor.findFieldByNumber(4)));
    }

    // ------------Test Schemas with ARRAY of Different Types -------------
    /**
     * Test to check <code>serialize()</code> for ARRAY type schema having a UNION type. Since
     * BigQuery does not allow <code>null</code> values in REPEATED type field, a descriptor is
     * created with long type ARRAY.
     *
     * <ol>
     *   <li>UNION of NULL, LONG:<br>
     *       An array is created with Long and null values. Since BigQuery cannot have null values
     *       in a REPEATED field, error is expected
     *   <li>UNION of LONG, INT:<br>
     *       An array is created with Long and Integer values. Since BigQuery cannot have multiple
     *       datatype values in a REPEATED field, error is expected
     * </ol>
     */
    @Test
    public void testArrayOfUnionConversionToByteStringIncorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        String notNullString =
                " \"fields\": [\n"
                        + "{\"name\": \"array_with_union\", \"type\": {\"type\": \"array\", \"items\":  \"long\"}} ]";
        Schema notNullSchema = getAvroSchemaFromFieldString(notNullString);
        BigQuerySchemaProvider bigQuerySchemaProvider =
                new BigQuerySchemaProviderImpl(notNullSchema);
        // -- 1. check UNION with NULL
        GenericRowData recordWithNullInUnion = new GenericRowData(1);
        recordWithNullInUnion.setField(
                0, new GenericArrayData(Arrays.asList(1234567L, null).toArray()));

        // -- 2. Check union of NOT NULL-multiple types.
        GenericRowData recordWithMultipleDatatypesInUnion = new GenericRowData(1);
        recordWithMultipleDatatypesInUnion.setField(
                0, new GenericArrayData(Arrays.asList(1234567L, 12345).toArray()));

        // Form the Dynamic Message via the serializer.
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        BigQuerySerializationException exceptionForNullInUnion =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataSerializer.serialize(recordWithNullInUnion));
        BigQuerySerializationException exceptionForMultipleDatatypesInUnion =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataSerializer.serialize(recordWithMultipleDatatypesInUnion));

        // Check for the desired results.
        Assertions.assertThat(exceptionForNullInUnion)
                .hasMessageContaining("Error while serialising Row Data record");
        Assertions.assertThat(exceptionForMultipleDatatypesInUnion)
                .hasMessageFindingMatch(
                        "(class)? ?java.lang.Integer cannot be cast to (class)? ?java.lang.Long");
    }

    /**
     * Test to check <code>serialize()</code> for ARRAY type schema having a NULL type. Since
     * BigQuery does not allow <code>null</code> values in REPEATED type field, a descriptor is
     * created with long type ARRAY. <br>
     * An array is created with null values. Since BigQuery cannot have null values in a REPEATED
     * field, error is expected.
     */
    @Test
    public void testArrayOfNullConversionToByteStringIncorrectly() {
        // Obtaining the Schema Provider and the Avro-Record.
        // -- Obtaining notNull schema for descriptor.
        String notNullString =
                " \"fields\": [\n"
                        + "{\"name\": \"array_with_null\", \"type\": {\"type\": \"array\", \"items\":  \"long\"}} ]";
        Schema notNullSchema = getAvroSchemaFromFieldString(notNullString);
        BigQuerySchemaProvider bigQuerySchemaProvider =
                new BigQuerySchemaProviderImpl(notNullSchema);
        // -- Obtaining null schema for descriptor.
        GenericRowData record = new GenericRowData(1);
        record.setField(0, new GenericArrayData(Arrays.asList(1234567L, null).toArray()));

        // Form the Dynamic Message via the serializer.
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        BigQuerySerializationException exception =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataSerializer.serialize(record));

        // Check for the desired results.
        Assertions.assertThat(exception)
                .hasMessageContaining("Error while serialising Row Data record");
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for ARRAY type schema having a
     * RECORD type. <br>
     * An array is created with RECORD type values.
     */
    @Test
    public void testArrayOfRecordConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Avro-Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithArrayOfRecord();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();

        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);

        GenericRowData row = new GenericRowData(1);
        GenericRowData innerRow = new GenericRowData(2);
        innerRow.setField(0, 8034881802526489441L);
        innerRow.setField(1, StringData.fromString("fefmmuyoosmglqtnwfxahgoxqpyhc"));
        row.setField(0, new GenericArrayData(Arrays.asList(innerRow, innerRow).toArray()));

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);
        assertThat(message.getField(descriptor.findFieldByNumber(1))).isInstanceOf(List.class);
        List<DynamicMessage> arrayResult =
                (List<DynamicMessage>) message.getField(descriptor.findFieldByNumber(1));

        // Check for the desired results.
        assertThat(arrayResult).hasSize(2);
        // -- the descriptor for elements inside the array.
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(1).toProto().getTypeName());
        message = arrayResult.get(0);
        assertEquals(8034881802526489441L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(
                "fefmmuyoosmglqtnwfxahgoxqpyhc", message.getField(descriptor.findFieldByNumber(2)));
        message = arrayResult.get(1);
        assertEquals(8034881802526489441L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(
                "fefmmuyoosmglqtnwfxahgoxqpyhc", message.getField(descriptor.findFieldByNumber(2)));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for different ARRAYS having all
     * Primitive types. <br>
     * A record is created having six fields, each of ARRAY (different item type) types.
     *
     * <ul>
     *   <li>number - ARRAY of type LONG
     *   <li>price - ARRAY of type DOUBLE
     *   <li>species - ARRAY of type STRING
     *   <li>flighted - ARRAY of type BOOLEAN
     *   <li>sound - ARRAY of type BYTES
     *   <li>required_record_field - ARRAY of type RECORD
     * </ul>
     */
    @Test
    public void testArraysOfPrimitiveTypesConversionToDynamicMessageCorrectly() {
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithArraysOfPrimitiveTypes();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();

        byte[] byteArray = "Hello".getBytes();

        GenericRowData row = new GenericRowData(6);
        row.setField(
                0, new GenericArrayData(Collections.singletonList(-250555967807021764L).toArray()));
        row.setField(
                1,
                new GenericArrayData(
                        Arrays.asList(0.34593866360929726, 0.35197578762609993).toArray()));
        row.setField(
                2,
                new GenericArrayData(
                        Arrays.asList(
                                        StringData.fromString("nsguocxfjqaufhsunahvxmcpivutfqv"),
                                        StringData.fromString("q"),
                                        StringData.fromString(
                                                "pldvejbqmfyosgxmbmqjsafjbcfqwhiagbckmti"))
                                .toArray()));
        row.setField(3, new GenericArrayData(Arrays.asList(false, false, false, true).toArray()));
        row.setField(
                4,
                new GenericArrayData(
                        Arrays.asList(byteArray, byteArray, byteArray, byteArray, byteArray)
                                .toArray()));
        GenericRowData innerRow = new GenericRowData(1);
        innerRow.setField(
                0,
                new GenericArrayData(
                        Arrays.asList(
                                        StringData.fromString("a"),
                                        StringData.fromString("b"),
                                        StringData.fromString("c"),
                                        StringData.fromString("d"),
                                        StringData.fromString("e"),
                                        StringData.fromString("f"))
                                .toArray()));
        row.setField(5, new GenericArrayData(Collections.singletonList(innerRow).toArray()));
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);
        List<Object> arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(1));
        assertThat(arrayResult).hasSize(1);
        assertEquals(-250555967807021764L, arrayResult.get(0));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(2));
        assertThat(arrayResult).hasSize(2);
        assertEquals(0.34593866360929726, arrayResult.get(0));
        assertEquals(0.35197578762609993, arrayResult.get(1));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(3));
        assertThat(arrayResult).hasSize(3);
        assertEquals("nsguocxfjqaufhsunahvxmcpivutfqv", arrayResult.get(0));
        assertEquals("q", arrayResult.get(1));
        assertEquals("pldvejbqmfyosgxmbmqjsafjbcfqwhiagbckmti", arrayResult.get(2));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(4));
        assertThat(arrayResult).hasSize(4);
        assertEquals(false, arrayResult.get(0));
        assertEquals(false, arrayResult.get(1));
        assertEquals(false, arrayResult.get(2));
        assertEquals(true, arrayResult.get(3));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(5));
        assertThat(arrayResult).hasSize(5);
        // Not checking the rest since they are the same.
        assertEquals(ByteString.copyFrom("Hello".getBytes()), arrayResult.get(0));
        // obtaining the record field inside the array.
        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(6));
        assertThat(arrayResult).hasSize(1);
        // Since this is a record field, getting the descriptor for inside the record
        descriptor =
                descriptor.findNestedTypeByName(
                        descriptor.findFieldByNumber(6).toProto().getTypeName());
        message = (DynamicMessage) arrayResult.get(0);
        // The given is a record containing an array, so obtaining the array inside the record.
        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(1));
        assertThat(arrayResult).hasSize(6);

        assertEquals("a", arrayResult.get(0));
        assertEquals("b", arrayResult.get(1));
        assertEquals("c", arrayResult.get(2));
        assertEquals("d", arrayResult.get(3));
        assertEquals("e", arrayResult.get(4));
        assertEquals("f", arrayResult.get(5));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for different ARRAYS having all
     * Primitive types (supported by Avro, not BQ). <br>
     * A record is created having four fields, each of ARRAY (different item type) types.
     *
     * <ul>
     *   <li>quantity - ARRAY of type INT
     *   <li>fixed_field - ARRAY of type FIXED
     *   <li>float_field - ARRAY of type FLOAT
     *   <li>enum_field - ARRAY of type ENUM
     * </ul>
     */
    @Test
    public void testArraysOfRemainingPrimitiveTypesConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithArraysOfRemainingPrimitiveTypes();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        // -- Initialising the RECORD.
        byte[] byteArray =
                ByteBuffer.allocate(40)
                        .putInt(-77)
                        .putInt(-55)
                        .putInt(60)
                        .putInt(-113)
                        .putInt(120)
                        .putInt(-13)
                        .putInt(-69)
                        .putInt(61)
                        .putInt(108)
                        .putInt(41)
                        .array();

        GenericRowData row = new GenericRowData(4);
        row.setField(0, new GenericArrayData(Collections.singletonList(89767285).toArray()));
        row.setField(1, new GenericArrayData(Collections.singletonList(byteArray).toArray()));
        row.setField(
                2,
                new GenericArrayData(
                        Arrays.asList(0.26904225f, 0.558431f, 0.2269839f, 0.70421267f).toArray()));
        row.setField(
                3,
                new GenericArrayData(
                        Arrays.asList(
                                        StringData.fromString("A"),
                                        StringData.fromString("C"),
                                        StringData.fromString("A"))
                                .toArray()));

        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        // -- 1. check field [1] - quantity
        List<Object> arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(1));
        assertThat(arrayResult).hasSize(1);
        assertEquals(89767285L, arrayResult.get(0));
        // -- 2. check field [21] - fixed_field
        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(2));
        assertThat(arrayResult).hasSize(1);
        assertEquals(ByteString.copyFrom(byteArray), arrayResult.get(0));
        // -- 3. check field [3] - float_field
        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(3));
        assertThat(arrayResult).hasSize(4);
        assertEquals((double) 0.26904225f, arrayResult.get(0));
        assertEquals((double) 0.558431f, arrayResult.get(1));
        assertEquals((double) 0.2269839f, arrayResult.get(2));
        assertEquals((double) 0.70421267f, arrayResult.get(3));
        // -- 4. check field [4] - enum_field
        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(4));
        assertThat(arrayResult).hasSize(3);
        assertEquals("A", arrayResult.get(0));
        assertEquals("C", arrayResult.get(1));
        assertEquals("A", arrayResult.get(2));
    }

    /**
     * Test to check <code>getDynamicMessageFromRowData()</code> for different ARRAYS having all
     * Primitive types (supported by Table API, not BQ). <br>
     * A record is created having four fields, each of ARRAY (different item type) types.
     *
     * <ul>
     *   <li>time_millis - ARRAY of type TIMES (millisecond precision)
     *   <li>lts_millis - ARRAY of type DATETIME (millisecond precision)
     *   <li>ts_millis - ARRAY of type TIMESTAMP (millisecond precision)
     *   <li>uuid - ARRAY of type UUID
     * </ul>
     */
    @Test
    public void testArraysOfRemainingLogicalTypesConversionToDynamicMessageCorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        BigQuerySchemaProvider bigQuerySchemaProvider =
                TestBigQuerySchemas.getSchemaWithArraysOfRemainingLogicalTypes();

        // -- Initialising the RECORD.
        LogicalType logicalType =
                BigQueryTableSchemaProvider.getDataTypeSchemaFromAvroSchema(
                                bigQuerySchemaProvider.getAvroSchema())
                        .getLogicalType();
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        RowDataToProtoSerializer rowDataSerializer = new RowDataToProtoSerializer(logicalType);
        rowDataSerializer.init(bigQuerySchemaProvider);
        GenericRowData row = new GenericRowData(4);
        row.setField(
                1, new GenericArrayData(Arrays.asList(45745727, 45745727, 45745727).toArray()));
        row.setField(
                2,
                new GenericArrayData(
                        Arrays.asList(
                                        TimestampData.fromEpochMillis(1710938587462L),
                                        TimestampData.fromEpochMillis(1710938587462L))
                                .toArray()));
        row.setField(
                0,
                new GenericArrayData(
                        Collections.singletonList(
                                        TimestampData.fromInstant(
                                                Instant.parse("2024-03-20T07:20:50.269Z")))
                                .toArray()));
        row.setField(
                3,
                new GenericArrayData(
                        Collections.singletonList(
                                        StringData.fromString(
                                                "8e25e7e5-0dc5-4292-b59b-3665b0ab8280"))
                                .toArray()));
        // Form the Dynamic Message.
        DynamicMessage message =
                rowDataSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);

        // Check for the desired results.
        List<Object> arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(2));
        assertThat(arrayResult).hasSize(3);
        assertEquals("12:42:25.727", arrayResult.get(0));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(1));
        assertThat(arrayResult).hasSize(1);
        assertEquals(1710919250269000L, arrayResult.get(0));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(3));
        assertThat(arrayResult).hasSize(2);
        assertEquals("2024-03-20T12:43:07.462000", arrayResult.get(0));

        arrayResult = (List<Object>) message.getField(descriptor.findFieldByNumber(4));
        assertThat(arrayResult).hasSize(1);
        assertEquals("8e25e7e5-0dc5-4292-b59b-3665b0ab8280", arrayResult.get(0));
    }

    /**
     * Test to check <code>serialize()</code> for ARRAY type schema having a following types: <br>
     * Note: To ensure that the descriptor is formed without any errors (since BigQuery does not
     * allow <code>NULLABLE</code> ARRAYS and ARRAYS of type <code>NULL</code>), an ARRAY of Type
     * "LONG"/"BIGINT" is passed for descriptor formation. For serialization, below-described
     * invalid schemas are passed.
     *
     * <ol>
     *   <li>Nullable Array:<br>
     *       These are the arrays that con be NULL. However BigQuery Does not allow such an array.
     *       Hence an error is expected.
     *   <li>ARRAY of Type NULL:<br>
     *       This ARRAY contains "NULL" as an element type. BigQuery REPEATED fields are not
     *       NULLABLE. Hence an error is expected.
     * </ol>
     */
    @Test
    public void testArrayOfInvalidTypesConversionToByteStringIncorrectly() {
        // Obtaining the Schema Provider and the Row Data Record.
        // The schema is for a valid ARRAY to ensure correct descriptor formation.
        LogicalType nonNulllogicalType =
                DataTypes.ROW(
                                DataTypes.FIELD(
                                        "array_field_multiple_types",
                                        DataTypes.ARRAY(DataTypes.BIGINT().notNull()).notNull()))
                        .notNull()
                        .getLogicalType();
        AvroSchemaConvertor avroSchemaConvertor = new AvroSchemaConvertor();
        Schema nonNullSchema = avroSchemaConvertor.convertToSchema(nonNulllogicalType);
        BigQuerySchemaProvider bigQuerySchemaProvider =
                new BigQuerySchemaProviderImpl(nonNullSchema);
        GenericRowData genericRowData = new GenericRowData(1);
        genericRowData.setField(
                0, new GenericArrayData(Collections.singletonList(1234567L).toArray()));

        // Now set the logical Type as NULLABLE ARRAY.
        LogicalType logicalTypeWithNullableArray =
                DataTypes.ROW(
                                DataTypes.FIELD(
                                        "array_field_multiple_types",
                                        DataTypes.ARRAY(DataTypes.BIGINT().notNull()).nullable()))
                        .notNull()
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer1 =
                new RowDataToProtoSerializer(logicalTypeWithNullableArray);
        rowDataSerializer1.init(bigQuerySchemaProvider);

        BigQuerySerializationException exceptionForNullableArray =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataSerializer1.serialize(genericRowData));
        Assertions.assertThat(exceptionForNullableArray)
                .hasMessageContaining("NULLABLE ARRAY is not supported.");

        // Now set the logical Type as NULL type in ARRAY.
        LogicalType logicalTypeWithNullInArray =
                DataTypes.ROW(
                                DataTypes.FIELD(
                                        "array_field_multiple_types",
                                        DataTypes.ARRAY(DataTypes.NULL()).notNull()))
                        .notNull()
                        .getLogicalType();
        RowDataToProtoSerializer rowDataSerializer2 =
                new RowDataToProtoSerializer(logicalTypeWithNullInArray);
        rowDataSerializer2.init(bigQuerySchemaProvider);

        BigQuerySerializationException exceptionForNullInArray =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataSerializer2.serialize(genericRowData));

        Assertions.assertThat(exceptionForNullInArray)
                .hasMessageContaining("ARRAY of type NULL is not supported.");
    }

    @Test
    public void testTimeAtLowPrecisionsUsesIntegerMillis() throws Exception {
        for (int precision = 0; precision <= 3; precision++) {
            LogicalType type = DataTypes.TIME(precision).getLogicalType();
            Descriptors.FieldDescriptor field =
                    temporalField(FieldDescriptorProto.Type.TYPE_STRING);
            RowDataToProtoSerializer serializer = new RowDataToProtoSerializer(type);
            assertEquals(
                    "01:00:00",
                    serializer.toProtoValue(type, 0, GenericRowData.of(3600000), field));
            BinaryRowData binary = new BinaryRowData(1);
            BinaryRowWriter writer = new BinaryRowWriter(binary);
            writer.writeInt(0, 3600000);
            writer.complete();
            assertEquals("01:00:00", serializer.toProtoValue(type, 0, binary, field));
        }
    }

    @Test
    public void testTimestampUsesDeclaredPrecision() throws Exception {
        for (int precision : new int[] {0, 1, 2, 3, 6, 9}) {
            for (DataType dataType :
                    new DataType[] {
                        DataTypes.TIMESTAMP(precision), DataTypes.TIMESTAMP_LTZ(precision)
                    }) {
                LogicalType type = dataType.getLogicalType();
                Descriptors.FieldDescriptor field =
                        temporalField(
                                type.getTypeRoot() == LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                                        ? FieldDescriptorProto.Type.TYPE_INT64
                                        : FieldDescriptorProto.Type.TYPE_STRING);
                RowDataToProtoSerializer serializer = new RowDataToProtoSerializer(type);
                TimestampData value = TimestampData.fromEpochMillis(3600000);
                Object expected =
                        type.getTypeRoot() == LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                                ? 3600000000L
                                : "1970-01-01T01:00:00.000000";
                assertEquals(
                        expected,
                        serializer.toProtoValue(type, 0, GenericRowData.of(value), field));
                BinaryRowData binary = new BinaryRowData(1);
                BinaryRowWriter writer = new BinaryRowWriter(binary);
                writer.writeTimestamp(0, value, precision);
                writer.complete();
                assertEquals(expected, serializer.toProtoValue(type, 0, binary, field));
            }
        }
    }

    private static Descriptors.FieldDescriptor temporalField(FieldDescriptorProto.Type type)
            throws DescriptorValidationException {
        DescriptorProto descriptor =
                DescriptorProto.newBuilder()
                        .setName("Temporal")
                        .addField(
                                FieldDescriptorProto.newBuilder()
                                        .setName("value")
                                        .setNumber(1)
                                        .setType(type)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL))
                        .build();
        return Descriptors.FileDescriptor.buildFrom(
                        FileDescriptorProto.newBuilder()
                                .setName("temporal.proto")
                                .addMessageType(descriptor)
                                .build(),
                        new Descriptors.FileDescriptor[0])
                .findMessageTypeByName("Temporal")
                .findFieldByNumber(1);
    }

    @Test
    public void testArraysOfSmallIntegers() throws Exception {
        LogicalType logicalType =
                DataTypes.ROW(
                                DataTypes.FIELD(
                                        "tinyints",
                                        DataTypes.ARRAY(DataTypes.TINYINT().notNull()).notNull()),
                                DataTypes.FIELD(
                                        "smallints",
                                        DataTypes.ARRAY(DataTypes.SMALLINT().notNull()).notNull()))
                        .notNull()
                        .getLogicalType();
        Schema avroSchema = BigQueryTableSchemaProvider.getAvroSchemaFromLogicalSchema(logicalType);
        BigQuerySchemaProvider provider = new BigQuerySchemaProviderImpl(avroSchema);
        RowDataToProtoSerializer serializer = new RowDataToProtoSerializer(logicalType);
        serializer.init(provider);
        GenericRowData row =
                GenericRowData.of(
                        new GenericArrayData(new byte[] {Byte.MIN_VALUE, 0, Byte.MAX_VALUE}),
                        new GenericArrayData(new short[] {Short.MIN_VALUE, 0, Short.MAX_VALUE}));
        Descriptor descriptor = provider.getDescriptor();
        DynamicMessage message = DynamicMessage.parseFrom(descriptor, serializer.serialize(row));
        assertEquals(
                Arrays.asList(-128L, 0L, 127L),
                message.getField(descriptor.findFieldByName("tinyints")));
        assertEquals(
                Arrays.asList(-32768L, 0L, 32767L),
                message.getField(descriptor.findFieldByName("smallints")));
    }

    @Test
    public void testSmallIntConversionToByteStringCorrectly() {
        LogicalType logicalType = tinyIntSmallIntIntRowType();
        GenericRowData row = new GenericRowData(3);
        row.setField(0, (byte) -123);
        row.setField(1, (short) -12345);
        row.setField(2, 123);

        assertTinyIntSmallIntIntConversion(logicalType, row);
    }

    @Test
    public void testSmallIntConversionFromBinaryRowData() {
        LogicalType logicalType = tinyIntSmallIntIntRowType();
        BinaryRowData row = new BinaryRowData(3);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeByte(0, (byte) -123);
        writer.writeShort(1, (short) -12345);
        writer.writeInt(2, 123);
        writer.complete();

        assertTinyIntSmallIntIntConversion(logicalType, row);
    }

    @Test
    public void testExtractSequenceNumberFromSmallIntegerFields() {
        RowDataToProtoSerializer serializer =
                new RowDataToProtoSerializer(tinyIntSmallIntIntRowType());
        GenericRowData row = GenericRowData.of((byte) 12, (short) 1234, 123456);

        assertEquals(
                String.format("%016X", 12L), serializer.extractSequenceNumber(row, "tinyint_type"));
        assertEquals(
                String.format("%016X", 1234L),
                serializer.extractSequenceNumber(row, "smallint_type"));
        assertEquals(
                String.format("%016X", 123456L), serializer.extractSequenceNumber(row, "int_type"));
    }

    private static LogicalType tinyIntSmallIntIntRowType() {
        return DataTypes.ROW(
                        DataTypes.FIELD("tinyint_type", DataTypes.TINYINT().notNull()),
                        DataTypes.FIELD("smallint_type", DataTypes.SMALLINT().notNull()),
                        DataTypes.FIELD("int_type", DataTypes.INT().notNull()))
                .notNull()
                .getLogicalType();
    }

    private static void assertTinyIntSmallIntIntConversion(LogicalType logicalType, RowData row) {
        Schema avroSchema = BigQueryTableSchemaProvider.getAvroSchemaFromLogicalSchema(logicalType);
        BigQuerySchemaProvider bigQuerySchemaProvider = new BigQuerySchemaProviderImpl(avroSchema);
        Descriptor descriptor = bigQuerySchemaProvider.getDescriptor();
        RowDataToProtoSerializer rowDataToProtoSerializer =
                new RowDataToProtoSerializer(logicalType);
        rowDataToProtoSerializer.init(bigQuerySchemaProvider);

        DynamicMessage message =
                rowDataToProtoSerializer.getDynamicMessageFromRowData(row, descriptor, logicalType);
        assertEquals(-123L, message.getField(descriptor.findFieldByNumber(1)));
        assertEquals(-12345L, message.getField(descriptor.findFieldByNumber(2)));
        assertEquals(123L, message.getField(descriptor.findFieldByNumber(3)));
    }

    /**
     * Test to check the conversion of an Unsupported Data Type to BigQuery Proto. <br>
     * A generic Logical type (NULLABLE String Type) has been provided for the purpose of descriptor
     * formation as MAP and other types that are unsupported here are unsupported in the descriptor
     * formation as well. <br>
     * Expects to get a <code>BigQuerySerializationException</code>
     */
    @Test
    public void testInvalidLogicalTypeToByteStringIncorrectly() {
        // Form the Schema.
        DataType dataType =
                DataTypes.ROW(DataTypes.FIELD("generic_type", DataTypes.STRING())).notNull();
        LogicalType genericType = dataType.getLogicalType();
        Schema avroSchema = BigQueryTableSchemaProvider.getAvroSchemaFromLogicalSchema(genericType);
        BigQuerySchemaProvider bigQuerySchemaProvider = new BigQuerySchemaProviderImpl(avroSchema);

        // Initialize the record.
        GenericRowData row = new GenericRowData(1);
        row.setField(0, "hello");

        LogicalType logicalType =
                DataTypes.ROW(
                                DataTypes.FIELD(
                                        "generic_type",
                                        DataTypes.MAP(
                                                DataTypes.STRING().notNull(),
                                                DataTypes.STRING().notNull())))
                        .notNull()
                        .getLogicalType();
        RowDataToProtoSerializer rowDataToProtoSerializer =
                new RowDataToProtoSerializer(logicalType);
        rowDataToProtoSerializer.init(bigQuerySchemaProvider);

        BigQuerySerializationException exception =
                assertThrows(
                        BigQuerySerializationException.class,
                        () -> rowDataToProtoSerializer.serialize(row));

        Assertions.assertThat(exception)
                .hasMessageContaining(
                        "Serialization to ByteString for the passed "
                                + "RowData type: 'MAP' is not supported yet!");
    }

    // ------------ Test Schemas with DECIMAL (NUMERIC and BIGNUMERIC) -------------

    /**
     * Builds the destination schema of a table with a single REQUIRED <code>decimal_field</code>
     * column.
     */
    private static BigQuerySchemaProvider getSchemaWithDecimalColumn(
            String bqType, long precision, long scale) {
        return new BigQuerySchemaProviderImpl(
                new TableSchema()
                        .setFields(
                                Collections.singletonList(
                                        new TableFieldSchema()
                                                .setName("decimal_field")
                                                .setType(bqType)
                                                .setPrecision(precision)
                                                .setScale(scale)
                                                .setMode("REQUIRED"))));
    }

    /**
     * Serializes a DECIMAL value and returns the value written to the <code>decimal_field</code>
     * column.
     */
    private static Object serializeDecimal(
            BigQuerySchemaProvider schemaProvider, int precision, int scale, BigDecimal value)
            throws BigQuerySerializationException, InvalidProtocolBufferException {
        RowDataToProtoSerializer serializer =
                new RowDataToProtoSerializer(
                        RowType.of(false, new DecimalType(false, precision, scale)));
        serializer.init(schemaProvider);
        ByteString serialized =
                serializer.serialize(
                        GenericRowData.of(DecimalData.fromBigDecimal(value, precision, scale)));
        Descriptor descriptor = schemaProvider.getDescriptor();
        return DynamicMessage.parseFrom(descriptor, serialized)
                .getField(descriptor.findFieldByNumber(1));
    }

    private static Object serializeDecimal(
            String bqType, int precision, int scale, BigDecimal value)
            throws BigQuerySerializationException, InvalidProtocolBufferException {
        return serializeDecimal(
                getSchemaWithDecimalColumn(bqType, precision, scale), precision, scale, value);
    }

    /**
     * Test to check <code>serialize()</code> for a DECIMAL value which is too large for NUMERIC.
     * The value is written as a string for a BIGNUMERIC column, so the Storage Write API does not
     * have to interpret NUMERIC-scaled bytes.
     */
    @Test
    public void testDecimalTooLargeForNumericIsWrittenAsString() throws Exception {
        BigDecimal value = new BigDecimal("420000000000000030869540569088");

        Object field = serializeDecimal("BIGNUMERIC", 38, 0, value);

        assertEquals(value.toPlainString(), field);
    }

    /**
     * Test to check <code>serialize()</code> for a DECIMAL value with a scale above NUMERIC's
     * limit.
     */
    @Test
    public void testDecimalWithScaleAboveNumericIsWrittenAsString() throws Exception {
        BigDecimal value = new BigDecimal("0.000000001850000000");

        Object field = serializeDecimal("BIGNUMERIC", 38, 18, value);

        assertEquals(value.toPlainString(), field);
    }

    /**
     * Test to check <code>serialize()</code> for a Flink DECIMAL type with precision 38 written to
     * a NUMERIC column. The string form keeps the value independent of the column's scale.
     */
    @Test
    public void testDecimalWithWideTypeIsWrittenAsString() throws Exception {
        BigDecimal value = new BigDecimal("123456789012345678901234567.890000000");

        Object field = serializeDecimal("NUMERIC", 38, 9, value);

        assertEquals(value.toPlainString(), field);
    }

    /**
     * Test to check <code>serialize()</code> for a table the sink creates. The derived schema must
     * use the column type chosen for the decimal, and the value must be written as a string.
     */
    @Test
    public void testDecimalWithDerivedDestinationSchemaIsWrittenAsString() throws Exception {
        RowType rowType = RowType.of(false, new DecimalType(false, 38, 0));
        RowDataToProtoSerializer serializer = new RowDataToProtoSerializer(rowType);
        Schema derivedSchema = serializer.getAvroSchema(GenericRowData.of());
        assertEquals(
                StandardSQLTypeName.BIGNUMERIC,
                AvroToBigQuerySchemaTransform.getBigQuerySchema(derivedSchema)
                        .getFields()
                        .get(0)
                        .getType()
                        .getStandardType());
        BigQuerySchemaProvider schemaProvider = new BigQuerySchemaProviderImpl(derivedSchema);
        serializer.init(schemaProvider);

        BigDecimal value = new BigDecimal("420000000000000030869540569088");
        Descriptor descriptor = schemaProvider.getDescriptor();
        Object field =
                DynamicMessage.parseFrom(
                                descriptor,
                                serializer.serialize(
                                        GenericRowData.of(
                                                DecimalData.fromBigDecimal(value, 38, 0))))
                        .getField(descriptor.findFieldByNumber(1));

        assertEquals(value.toPlainString(), field);
    }

    /**
     * Test to check the Table API path. <code>BigQuerySinkConfig.forTable</code> builds the schema
     * from the Flink type, so the serializer must not depend on the destination table schema.
     */
    @Test
    public void testTableApiDecimalIsWrittenAsString() throws Exception {
        RowType rowType = RowType.of(false, new DecimalType(false, 38, 2));
        BigQueryConnectOptions connectOptions =
                BigQueryConnectOptions.builder()
                        .setProjectId("project")
                        .setDataset("dataset")
                        .setTable("table")
                        .build();
        BigQuerySinkConfig<RowData> sinkConfig =
                BigQuerySinkConfig.forTable(
                        connectOptions,
                        DeliveryGuarantee.AT_LEAST_ONCE,
                        rowType,
                        false,
                        null,
                        null,
                        null,
                        null,
                        null,
                        false,
                        false,
                        null,
                        null,
                        null,
                        null,
                        WriteMode.STORAGE_WRITE_API,
                        null,
                        null,
                        null,
                        null);
        RowDataToProtoSerializer serializer = (RowDataToProtoSerializer) sinkConfig.getSerializer();
        serializer.init(sinkConfig.getSchemaProvider());

        BigDecimal value = new BigDecimal("123456789012345678901234567.89");
        Descriptor descriptor = sinkConfig.getSchemaProvider().getDescriptor();
        Object field =
                DynamicMessage.parseFrom(
                                descriptor,
                                serializer.serialize(
                                        GenericRowData.of(
                                                DecimalData.fromBigDecimal(value, 38, 2))))
                        .getField(descriptor.findFieldByNumber(1));

        assertEquals(value.toPlainString(), field);
    }

    /**
     * Test to check <code>serialize()</code> for NUMERIC and BIGNUMERIC columns inside a RECORD and
     * an ARRAY.
     */
    @Test
    public void testNestedAndRepeatedDecimalColumnsAreWrittenAsStrings() throws Exception {
        TableSchema tableSchema =
                new TableSchema()
                        .setFields(
                                Arrays.asList(
                                        new TableFieldSchema()
                                                .setName("numeric_field")
                                                .setType("NUMERIC")
                                                .setMode("NULLABLE"),
                                        new TableFieldSchema()
                                                .setName("record_field")
                                                .setType("RECORD")
                                                .setMode("NULLABLE")
                                                .setFields(
                                                        Collections.singletonList(
                                                                new TableFieldSchema()
                                                                        .setName("bignumeric_field")
                                                                        .setType("BIGNUMERIC")
                                                                        .setMode("REQUIRED"))),
                                        new TableFieldSchema()
                                                .setName("bignumeric_array")
                                                .setType("BIGNUMERIC")
                                                .setMode("REPEATED")));
        BigQuerySchemaProvider schemaProvider = new BigQuerySchemaProviderImpl(tableSchema);
        DecimalType numericType = new DecimalType(true, 38, 9);
        DecimalType bigNumericType = new DecimalType(false, 38, 0);
        RowType recordType =
                RowType.of(new LogicalType[] {bigNumericType}, new String[] {"bignumeric_field"});
        RowType rowType =
                RowType.of(
                        new LogicalType[] {
                            numericType, recordType.copy(true), new ArrayType(false, bigNumericType)
                        },
                        new String[] {"numeric_field", "record_field", "bignumeric_array"});
        RowDataToProtoSerializer serializer = new RowDataToProtoSerializer(rowType);
        serializer.init(schemaProvider);

        BigDecimal numericValue = new BigDecimal("123456.789101112");
        BigDecimal bigNumericValue = new BigDecimal("420000000000000030869540569088");
        RowData row =
                GenericRowData.of(
                        DecimalData.fromBigDecimal(numericValue, 38, 9),
                        GenericRowData.of(DecimalData.fromBigDecimal(bigNumericValue, 38, 0)),
                        new GenericArrayData(
                                new Object[] {DecimalData.fromBigDecimal(bigNumericValue, 38, 0)}));

        Descriptor descriptor = schemaProvider.getDescriptor();
        DynamicMessage message = DynamicMessage.parseFrom(descriptor, serializer.serialize(row));
        DynamicMessage record =
                (DynamicMessage) message.getField(descriptor.findFieldByName("record_field"));
        Descriptor recordDescriptor = record.getDescriptorForType();
        List<?> array = (List<?>) message.getField(descriptor.findFieldByName("bignumeric_array"));

        assertEquals(
                numericValue.toPlainString(),
                message.getField(descriptor.findFieldByName("numeric_field")));
        assertEquals(
                bigNumericValue.toPlainString(),
                record.getField(recordDescriptor.findFieldByName("bignumeric_field")));
        assertEquals(1, array.size());
        assertEquals(bigNumericValue.toPlainString(), array.get(0));
    }

    /**
     * Test to check a custom schema provider that still maps decimals to BYTES. The previous
     * NUMERIC encoding is kept for compatibility.
     */
    @Test
    public void testDecimalWithBytesDescriptorKeepsNumericEncoding() throws Exception {
        BigQuerySchemaProvider schemaProvider =
                getSchemaProviderWithBytesDescriptor("NUMERIC", 29, 0);
        BigDecimal value = new BigDecimal("12345678901234567890123456789");

        Object field = serializeDecimal(schemaProvider, 29, 0, value);

        assertThat(field).isInstanceOf(ByteString.class);
        assertEquals(
                0,
                value.compareTo(
                        BigDecimalByteStringEncoder.decodeNumericByteString((ByteString) field)));
    }

    /**
     * Test to check a custom schema provider that maps decimals to BYTES, with a Flink type wider
     * than NUMERIC. The previous NUMERIC encoding is kept, because a NUMERIC column commonly
     * receives such types, e.g. the DECIMAL(38, 2) result of a SUM.
     */
    @Test
    public void testWideDecimalWithBytesDescriptorKeepsNumericEncoding() throws Exception {
        BigQuerySchemaProvider schemaProvider =
                getSchemaProviderWithBytesDescriptor("NUMERIC", 38, 9);
        BigDecimal value = new BigDecimal("123456.78");

        Object field = serializeDecimal(schemaProvider, 38, 2, value);

        assertThat(field).isInstanceOf(ByteString.class);
        assertEquals(
                0,
                value.compareTo(
                        BigDecimalByteStringEncoder.decodeNumericByteString((ByteString) field)));
    }

    private static BigQuerySchemaProvider getSchemaProviderWithBytesDescriptor(
            String bqType, long precision, long scale) throws DescriptorValidationException {
        BigQuerySchemaProvider stringProvider =
                getSchemaWithDecimalColumn(bqType, precision, scale);
        DescriptorProto descriptorProto =
                stringProvider
                        .getDescriptorProto()
                        .toBuilder()
                        .setField(
                                0,
                                stringProvider
                                        .getDescriptorProto()
                                        .getField(0)
                                        .toBuilder()
                                        .setType(FieldDescriptorProto.Type.TYPE_BYTES))
                        .build();
        Descriptor descriptor =
                Descriptors.FileDescriptor.buildFrom(
                                FileDescriptorProto.newBuilder()
                                        .addMessageType(descriptorProto)
                                        .build(),
                                new Descriptors.FileDescriptor[0])
                        .getMessageTypes()
                        .get(0);
        return new TestSchemaProvider(stringProvider.getAvroSchema(), descriptor);
    }

    /**
     * Test to check the DECIMAL encoding in a CDC record. The CDC descriptor adds pseudocolumns to
     * the destination schema, so the decimal field must still be written as a string.
     */
    @Test
    public void testDecimalInCdcRecordIsWrittenAsString() throws Exception {
        BigQuerySchemaProvider schemaProvider = getSchemaWithDecimalColumn("BIGNUMERIC", 38, 0);
        BigQueryCdcSchemaProvider cdcSchemaProvider = new BigQueryCdcSchemaProvider(schemaProvider);
        RowType rowType = RowType.of(false, new DecimalType(false, 38, 0));
        RowDataToProtoSerializer serializer = new RowDataToProtoSerializer(rowType);
        serializer.init(schemaProvider);
        serializer.initForCdc(cdcSchemaProvider);

        BigDecimal value = new BigDecimal("420000000000000030869540569088");
        ByteString serialized =
                serializer.serializeWithCdc(
                        GenericRowData.of(DecimalData.fromBigDecimal(value, 38, 0)),
                        "UPSERT",
                        "0000000000000001");

        Descriptor descriptor = cdcSchemaProvider.getDescriptor();
        DynamicMessage message = DynamicMessage.parseFrom(descriptor, serialized);
        assertEquals(
                value.toPlainString(),
                message.getField(descriptor.findFieldByName("decimal_field")));
        assertEquals("UPSERT", message.getField(descriptor.findFieldByName("_change_type")));
        assertEquals(
                "0000000000000001",
                message.getField(descriptor.findFieldByName("_change_sequence_number")));
    }
}
