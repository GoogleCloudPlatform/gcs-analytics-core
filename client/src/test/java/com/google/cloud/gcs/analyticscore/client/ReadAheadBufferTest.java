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
package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ReadAheadBufferTest {

  @Test
  void constructor_nonPositiveCapacity_throwsIllegalArgumentException() {
    assertThrows(IllegalArgumentException.class, () -> new ReadAheadBuffer(0));
    assertThrows(IllegalArgumentException.class, () -> new ReadAheadBuffer(-1));
  }

  @Test
  void commitAndReadInto_servesSequentialAndInWindowSeeks() {
    ReadAheadBuffer buffer = new ReadAheadBuffer(16);
    ByteBuffer refillDst = buffer.prepareForRefill(10);
    refillDst.put("0123456789".getBytes(StandardCharsets.UTF_8));
    buffer.commitRefill(100L, 10);

    assertThat(buffer.capacity()).isEqualTo(16);
    assertThat(buffer.contains(99L)).isFalse();
    assertThat(buffer.contains(100L)).isTrue();
    assertThat(buffer.contains(109L)).isTrue();
    assertThat(buffer.contains(110L)).isFalse();

    ByteBuffer dst1 = ByteBuffer.allocate(4);
    assertThat(buffer.readInto(100L, dst1)).isEqualTo(4);
    assertThat(new String(dst1.array(), StandardCharsets.UTF_8)).isEqualTo("0123");

    // Backward seek inside window
    ByteBuffer dst2 = ByteBuffer.allocate(3);
    assertThat(buffer.readInto(102L, dst2)).isEqualTo(3);
    assertThat(new String(dst2.array(), StandardCharsets.UTF_8)).isEqualTo("234");

    // Partial tail hit near window end
    ByteBuffer dst3 = ByteBuffer.allocate(5);
    assertThat(buffer.readInto(108L, dst3)).isEqualTo(2);
    dst3.flip();
    byte[] tail = new byte[2];
    dst3.get(tail);
    assertThat(new String(tail, StandardCharsets.UTF_8)).isEqualTo("89");
  }

  @Test
  void readInto_outsideWindowOrEmptyDst_returnsZero() {
    ReadAheadBuffer buffer = new ReadAheadBuffer(8);
    ByteBuffer refillDst = buffer.prepareForRefill(4);
    refillDst.put("abcd".getBytes(StandardCharsets.UTF_8));
    buffer.commitRefill(10L, 4);

    assertThat(buffer.readInto(9L, ByteBuffer.allocate(2))).isEqualTo(0);
    assertThat(buffer.readInto(14L, ByteBuffer.allocate(2))).isEqualTo(0);
    assertThat(buffer.readInto(10L, ByteBuffer.allocate(0))).isEqualTo(0);
  }

  @Test
  void prepareForRefill_invalidatesPreviousDataAndValidatesBounds() {
    ReadAheadBuffer buffer = new ReadAheadBuffer(8);
    ByteBuffer refillDst = buffer.prepareForRefill(4);
    refillDst.put("abcd".getBytes(StandardCharsets.UTF_8));
    buffer.commitRefill(10L, 4);

    ByteBuffer nextRefill = buffer.prepareForRefill(8);
    assertThat(nextRefill.remaining()).isEqualTo(8);
    assertThat(buffer.contains(10L)).isFalse();

    assertThrows(IllegalArgumentException.class, () -> buffer.prepareForRefill(0));
    assertThrows(IllegalArgumentException.class, () -> buffer.prepareForRefill(9));
  }

  @Test
  void commitRefill_nonPositiveOrOversized_handlesCleanly() {
    ReadAheadBuffer buffer = new ReadAheadBuffer(4);
    buffer.commitRefill(10L, 0);
    assertThat(buffer.contains(10L)).isFalse();

    buffer.commitRefill(10L, -1);
    assertThat(buffer.contains(10L)).isFalse();

    assertThrows(IllegalArgumentException.class, () -> buffer.commitRefill(10L, 5));
  }
}
