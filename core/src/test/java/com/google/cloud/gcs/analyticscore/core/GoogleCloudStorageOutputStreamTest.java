/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.gcs.analyticscore.core;

import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.gcs.analyticscore.client.FakeGcsFileSystemImpl;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystem;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsWriteOptions;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Operation;
import com.google.cloud.gcs.analyticscore.common.telemetry.MetricKey;
import com.google.cloud.gcs.analyticscore.common.telemetry.MetricsRecorder;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationSupplier;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.common.collect.ImmutableList;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GoogleCloudStorageOutputStreamTest {

  private static final String TEST_BUCKET = "test-bucket";
  private static final String TEST_OBJECT = "test-object";
  private final GcsItemId itemId =
      GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();

  private GcsFileSystemOptions fileSystemOptions;
  private FakeGcsFileSystemImpl fakeFileSystem;

  @BeforeEach
  void setUp() {
    fileSystemOptions = GcsFileSystemOptions.createFromOptions(Map.of(), "");
    fakeFileSystem = new FakeGcsFileSystemImpl(fileSystemOptions);
  }

  @Test
  void write_validData_recordsTelemetryMetrics() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);

    Telemetry mockTelemetry = mock(Telemetry.class);
    when(mockFileSystem.getTelemetry()).thenReturn(mockTelemetry);

    when(mockChannel.write(any(ByteBuffer.class)))
        .thenAnswer(
            i -> {
              ByteBuffer buf = i.getArgument(0);
              int rem = buf.remaining();
              buf.position(buf.position() + rem);
              return rem;
            });

    // Stub measure to just execute the lambda and return its result
    when(mockTelemetry.measure(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetricsRecorder recorder = mock(MetricsRecorder.class);
              OperationSupplier closure = invocation.getArgument(3);
              return closure.get(recorder);
            });

    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    stream.write(65);
    stream.close();

    verify(mockTelemetry)
        .measure(eq(Operation.CREATE.name()), eq(Metric.CREATE_DURATION), any(), any());
    verify(mockTelemetry)
        .measure(eq(Operation.WRITE.name()), eq(Metric.WRITE_DURATION), any(), any());
    verify(mockTelemetry)
        .measure(eq(Operation.WRITE_CLOSE.name()), eq(Metric.WRITE_CLOSE_DURATION), any(), any());
  }

  @Test
  void create_initializesWriteSession_returnsStream() throws IOException {
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId);

    assertThat(stream).isNotNull();
    assertThat(stream.getBytesWritten()).isEqualTo(0L);
  }

  @Test
  void createWithUri_initializesWriteSession_returnsStream() throws IOException {
    URI uri = URI.create("gs://" + TEST_BUCKET + "/" + TEST_OBJECT);

    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, uri);

    assertThat(stream).isNotNull();
    assertThat(stream.getBytesWritten()).isEqualTo(0L);
  }

  @Test
  void createWithUri_percentEncodedUri_writesObjectWithDecodedName() throws IOException {
    URI uri = URI.create("gs://" + TEST_BUCKET + "/dir/my%20report.txt");
    GcsItemId decodedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/my report.txt").build();

    try (GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, uri)) {
      stream.write("data".getBytes(UTF_8));
    }

    GcsFileInfo fileInfo = fakeFileSystem.getFileInfoObject(decodedItemId);
    assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(4);
  }

  @Test
  void createWithUri_uriWithFragment_throwsIllegalArgumentException() {
    URI uri = URI.create("gs://" + TEST_BUCKET + "/a#b.txt");

    assertThrows(
        IllegalArgumentException.class,
        () -> GoogleCloudStorageOutputStream.create(fakeFileSystem, uri));
  }

  @Test
  void createWithUri_bucketUri_throwsIllegalArgumentException() {
    URI bucketUri = URI.create("gs://" + TEST_BUCKET);

    var exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GoogleCloudStorageOutputStream.create(fakeFileSystem, bucketUri));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Expected the URI of a GCS object but got: " + bucketUri);
  }

  @Test
  void createWithGcsFileInfo_initializesWriteSession_returnsStream() throws IOException {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100).build();
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://" + TEST_BUCKET + "/" + TEST_OBJECT))
            .setAttributes(Collections.emptyMap())
            .build();

    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, fileInfo);

    assertThat(stream).isNotNull();
    assertThat(stream.getBytesWritten()).isEqualTo(0L);
  }

  @Test
  void create_withExplicitWriteOptions_usesProvidedOptions() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    GcsWriteOptions expectedOptions =
        GcsWriteOptions.builder().setChecksumValidationEnabled(true).build();
    when(mockFileSystem.create(eq(itemId), eq(expectedOptions))).thenReturn(mockChannel);
    Telemetry mockTelemetry = mock(Telemetry.class);
    when(mockFileSystem.getTelemetry()).thenReturn(mockTelemetry);
    when(mockTelemetry.measure(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetricsRecorder recorder = mock(MetricsRecorder.class);
              OperationSupplier closure = invocation.getArgument(3);
              return closure.get(recorder);
            });

    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId, expectedOptions);

    assertThat(stream).isNotNull();
    verify(mockFileSystem).create(eq(itemId), eq(expectedOptions));
  }

  @Test
  void create_nullFileSystem_throwsNullPointerException() {
    var exception =
        assertThrows(
            NullPointerException.class, () -> GoogleCloudStorageOutputStream.create(null, itemId));

    assertThat(exception).hasMessageThat().isEqualTo("GcsFileSystem shouldn't be null");
  }

  @Test
  void createWithUri_nullFileSystem_throwsNullPointerException() {
    var exception =
        assertThrows(
            NullPointerException.class,
            () -> GoogleCloudStorageOutputStream.create(null, URI.create("gs://bucket/object")));

    assertThat(exception).hasMessageThat().isEqualTo("GcsFileSystem shouldn't be null");
  }

  @Test
  void createWithGcsFileInfo_nullFileSystem_throwsNullPointerException() {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100).build();
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://" + TEST_BUCKET + "/" + TEST_OBJECT))
            .setAttributes(Collections.emptyMap())
            .build();

    var exception =
        assertThrows(
            NullPointerException.class,
            () -> GoogleCloudStorageOutputStream.create(null, fileInfo));
    assertThat(exception).hasMessageThat().isEqualTo("GcsFileSystem shouldn't be null");
  }

  @Test
  void createWithGcsFileInfo_nullFileInfo_throwsNullPointerException() {
    var exception =
        assertThrows(
            NullPointerException.class,
            () -> GoogleCloudStorageOutputStream.create(fakeFileSystem, (GcsFileInfo) null));
    assertThat(exception).hasMessageThat().isEqualTo("GcsFileInfo shouldn't be null");
  }

  @Test
  void create_nullBlobInfo_throwsNullPointerException() {
    var exception =
        assertThrows(
            NullPointerException.class,
            () -> GoogleCloudStorageOutputStream.create(fakeFileSystem, (GcsItemId) null));
    assertThat(exception).hasMessageThat().isEqualTo("GcsItemId shouldn't be null");
  }

  @Test
  void create_nullWriteOptions_throwsNullPointerException() {
    var exception =
        assertThrows(
            NullPointerException.class,
            () -> GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId, null));
    assertThat(exception).hasMessageThat().isEqualTo("GcsWriteOptions shouldn't be null");
  }

  @Test
  void create_nullFileSystemOptions_throwsNullPointerException() {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    when(mockFileSystem.getFileSystemOptions()).thenReturn(null);

    assertThrows(
        NullPointerException.class,
        () -> GoogleCloudStorageOutputStream.create(mockFileSystem, itemId));
  }

  @Test
  void write_singleByte_partialWrites_loopsUntilFinished() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    int[] callCount = {0};
    when(mockChannel.write(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              if (callCount[0] == 0) {
                callCount[0]++;
                return 0; // Simulate 0 bytes written on first try
              }
              int remaining = buffer.remaining();
              buffer.position(buffer.position() + remaining);
              return remaining;
            });
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    stream.write(65); // 'A'

    verify(mockChannel, times(2)).write(any(ByteBuffer.class));
  }

  @Test
  void write_byteArray_partialWrites_loopsUntilFinished() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    int[] callCount = {0};
    when(mockChannel.write(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              if (callCount[0] == 0) {
                callCount[0]++;
                buffer.position(buffer.position() + 1);
                return 1; // Simulate 1 byte written
              }
              int remaining = buffer.remaining();
              buffer.position(buffer.position() + remaining);
              return remaining;
            });
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);
    byte[] data = new byte[] {1, 2, 3};

    stream.write(data, 0, 3);

    verify(mockChannel, times(2)).write(any(ByteBuffer.class));
  }

  @Test
  void write_byteArray_invalidArgs_throwsExceptions() throws IOException {
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId);
    byte[] data = new byte[] {1, 2, 3};

    assertThrows(NullPointerException.class, () -> stream.write(null, 0, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> stream.write(data, -1, 2));
    assertThrows(IndexOutOfBoundsException.class, () -> stream.write(data, 0, -1));
    assertThrows(IndexOutOfBoundsException.class, () -> stream.write(data, 2, 2));
  }

  @Test
  void write_byteArray_zeroLength_doesNothing() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);
    byte[] data = new byte[] {1, 2, 3};

    stream.write(data, 0, 0);

    verify(mockChannel, never()).write(any(ByteBuffer.class));
  }

  @Test
  void close_closesChannel() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    when(mockChannel.isOpen()).thenReturn(true);

    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    stream.close();

    verify(mockChannel).close();
  }

  @Test
  void getBytesWritten_returnsAccumulatedBytes() throws IOException {
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId);

    assertThat(stream.getBytesWritten()).isEqualTo(0L);

    stream.write(65); // 1 byte
    assertThat(stream.getBytesWritten()).isEqualTo(1L);

    byte[] data = new byte[] {1, 2, 3, 4, 5};
    stream.write(data, 1, 3); // 3 bytes
    assertThat(stream.getBytesWritten()).isEqualTo(4L);
  }

  @Test
  void write_withFakeGcsFileSystem_writesDataCorrectly() throws IOException {
    try (GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId)) {
      stream.write("hello fake world".getBytes(UTF_8));
    }

    // Verify the data is present in the fake file system
    GcsFileInfo fileInfo = fakeFileSystem.getFileInfo(itemId);
    assertThat(fileInfo).isNotNull();
    assertThat(fileInfo.getItemInfo().getSize()).isEqualTo("hello fake world".length());
    // Read the data back using GoogleCloudStorageInputStream to verify
    try (GoogleCloudStorageInputStream inputStream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, itemId)) {
      byte[] buffer = new byte[50];
      int read = inputStream.read(buffer, 0, buffer.length);
      assertThat(new String(buffer, 0, read, UTF_8)).isEqualTo("hello fake world");
    }
  }

  @Test
  void write_multipleChunksAndSingleBytes_withFakeGcsFileSystem() throws IOException {
    int valA = 65; // 'A'
    byte[] chunk1 = "hello".getBytes(UTF_8);
    int valB = 66; // 'B'
    byte[] chunk2 = "world".getBytes(UTF_8);
    int chunk2Offset = 0;
    int chunk2Length = 3; // "wor"
    ByteArrayOutputStream expectedStream = new ByteArrayOutputStream();
    expectedStream.write(valA);
    expectedStream.write(chunk1, 0, chunk1.length);
    expectedStream.write(valB);
    expectedStream.write(chunk2, chunk2Offset, chunk2Length);
    byte[] expectedBytes = expectedStream.toByteArray();

    try (GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId)) {
      stream.write(valA);
      stream.write(chunk1);
      stream.write(valB);
      stream.write(chunk2, chunk2Offset, chunk2Length);
    }

    // Verify the data is present in the fake file system
    GcsFileInfo fileInfo = fakeFileSystem.getFileInfo(itemId);
    assertThat(fileInfo).isNotNull();
    assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(expectedBytes.length);
    // read the data back using GoogleCloudStorageInputStream to verify correctness
    try (GoogleCloudStorageInputStream inputStream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, itemId)) {
      byte[] buffer = new byte[expectedBytes.length + 10];
      int read = inputStream.read(buffer, 0, buffer.length);
      assertThat(read).isEqualTo(expectedBytes.length);
      byte[] actualBytes = Arrays.copyOf(buffer, read);
      assertThat(actualBytes).isEqualTo(expectedBytes);
    }
  }

  @Test
  void close_calledTwice_closesChannelOnce() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    stream.close();
    stream.close();

    verify(mockChannel, times(1)).close();
  }

  @Test
  void close_calledTwice_emitsSingleWriteCloseMetric() throws IOException {
    List<String> recordedOperations = new ArrayList<>();
    OperationListener listener =
        new OperationListener() {
          @Override
          public void onOperationStart(
              com.google.cloud.gcs.analyticscore.common.telemetry.Operation operation) {
            recordedOperations.add(operation.getName());
          }

          @Override
          public void onOperationEnd(
              com.google.cloud.gcs.analyticscore.common.telemetry.Operation operation,
              Map<MetricKey, Long> metrics) {}
        };
    Telemetry telemetry = new Telemetry(ImmutableList.of(listener));
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(telemetry);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    stream.close();
    stream.close();

    long writeCloseOperations =
        recordedOperations.stream()
            .filter(name -> name.equals(Operation.WRITE_CLOSE.name()))
            .count();
    assertThat(writeCloseOperations).isEqualTo(1L);
  }

  @Test
  void write_afterClose_throwsClosedChannelException() throws IOException {
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId);
    stream.close();

    assertThrows(ClosedChannelException.class, () -> stream.write(new byte[] {1, 2, 3}));
  }

  @Test
  void writeSingleByte_afterClose_throwsClosedChannelException() throws IOException {
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId);
    stream.close();

    assertThrows(ClosedChannelException.class, () -> stream.write(65));
  }

  @Test
  void write_zeroLengthAfterClose_throwsClosedChannelException() throws IOException {
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(fakeFileSystem, itemId);
    stream.close();

    assertThrows(ClosedChannelException.class, () -> stream.write(new byte[0], 0, 0));
  }

  @Test
  void write_afterClose_doesNotRecordWriteMetric() throws IOException {
    List<String> recordedOperations = new ArrayList<>();
    OperationListener listener =
        new OperationListener() {
          @Override
          public void onOperationStart(
              com.google.cloud.gcs.analyticscore.common.telemetry.Operation operation) {
            recordedOperations.add(operation.getName());
          }

          @Override
          public void onOperationEnd(
              com.google.cloud.gcs.analyticscore.common.telemetry.Operation operation,
              Map<MetricKey, Long> metrics) {}
        };
    Telemetry telemetry = new Telemetry(ImmutableList.of(listener));
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(telemetry);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockChannel.write(any(ByteBuffer.class)))
        .thenAnswer(
            i -> {
              ByteBuffer buf = i.getArgument(0);
              int rem = buf.remaining();
              buf.position(buf.position() + rem);
              return rem;
            });
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);
    stream.close();

    assertThrows(ClosedChannelException.class, () -> stream.write(new byte[] {1, 2, 3}));

    verify(mockChannel, never()).write(any(ByteBuffer.class));
    long writeOperations =
        recordedOperations.stream().filter(name -> name.equals(Operation.WRITE.name())).count();
    assertThat(writeOperations).isEqualTo(0L);
  }

  @Test
  void close_whenChannelCloseThrows_subsequentCloseIsNoOpAndDisallowsWrite() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockChannel.write(any(ByteBuffer.class)))
        .thenAnswer(
            i -> {
              ByteBuffer buf = i.getArgument(0);
              int rem = buf.remaining();
              buf.position(buf.limit());
              return rem;
            });
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    doThrow(new IOException("fail")).when(mockChannel).close();
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    IOException thrown = assertThrows(IOException.class, stream::close);
    assertThat(thrown).hasMessageThat().isEqualTo("fail");

    // Subsequent close is a no-op.
    stream.close();

    // Channel is only closed once.
    verify(mockChannel, times(1)).close();

    // Writes after failed close are disallowed.
    assertThrows(ClosedChannelException.class, () -> stream.write(new byte[] {1, 2, 3}));
  }

  @Test
  void close_whenChannelCloseThrowsRuntimeException_propagatesUnwrapped() throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockChannel.write(any(ByteBuffer.class)))
        .thenAnswer(
            i -> {
              ByteBuffer buf = i.getArgument(0);
              int rem = buf.remaining();
              buf.position(buf.limit());
              return rem;
            });
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    RuntimeException runtimeException = new IllegalStateException("channel close failure");
    doThrow(runtimeException).when(mockChannel).close();
    GoogleCloudStorageOutputStream stream =
        GoogleCloudStorageOutputStream.create(mockFileSystem, itemId);

    RuntimeException thrown = assertThrows(IllegalStateException.class, stream::close);
    assertThat(thrown).isSameInstanceAs(runtimeException);

    // Subsequent close is a no-op.
    stream.close();

    // Channel is only closed once.
    verify(mockChannel, times(1)).close();

    // Writes after failed close are disallowed.
    assertThrows(ClosedChannelException.class, () -> stream.write(new byte[] {1, 2, 3}));
  }

  @Test
  void close_explicitCloseThrowsInTryWithResources_propagatesOriginalWithoutSuppressed()
      throws IOException {
    GcsFileSystem mockFileSystem = mock(GcsFileSystem.class);
    when(mockFileSystem.getTelemetry()).thenReturn(new Telemetry(ImmutableList.of()));
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockFileSystem.getFileSystemOptions()).thenReturn(fileSystemOptions);
    when(mockFileSystem.create(any(GcsItemId.class), any())).thenReturn(mockChannel);
    IOException expected = new IOException("fail");
    doThrow(expected).when(mockChannel).close();

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> {
              try (GoogleCloudStorageOutputStream stream =
                  GoogleCloudStorageOutputStream.create(mockFileSystem, itemId)) {
                stream.close();
              }
            });

    assertThat(thrown).isSameInstanceAs(expected);
    assertThat(thrown.getSuppressed()).isEmpty();
    verify(mockChannel, times(1)).close();
  }
}
