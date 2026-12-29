/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.common.header.internals;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RecordHeaderTest {

    private static RecordHeader fromBytes(String key, byte[] bytes, String mode) {
        if ("array".equals(mode)) {
            return new RecordHeader(key, bytes);
        }
        ByteBuffer keyBuf = ByteBuffer.wrap(key.getBytes(StandardCharsets.UTF_8));
        if (bytes == null) {
            return new RecordHeader(keyBuf, null);
        }
        switch (mode) {
            case "heapBuffer":
                return new RecordHeader(keyBuf, ByteBuffer.wrap(bytes));
            case "offsetHeapBuffer": {
                ByteBuffer buf = ByteBuffer.allocate(bytes.length + 6);
                buf.position(3);
                buf.put(bytes);
                buf.position(3);
                buf.limit(3 + bytes.length);
                return new RecordHeader(keyBuf, buf);
            }
            case "slicedHeapBuffer": {
                ByteBuffer buf = ByteBuffer.allocate(bytes.length + 6);
                buf.position(2);
                buf.put(bytes);
                buf.position(2);
                buf.limit(2 + bytes.length);
                return new RecordHeader(keyBuf, buf.slice());
            }
            case "directBuffer": {
                ByteBuffer buf = ByteBuffer.allocateDirect(bytes.length + 4);
                buf.position(2);
                buf.put(bytes);
                buf.position(2);
                buf.limit(2 + bytes.length);
                return new RecordHeader(keyBuf, buf);
            }
            case "littleEndianBuffer": {
                ByteBuffer buf = ByteBuffer.allocate(bytes.length).order(ByteOrder.LITTLE_ENDIAN);
                buf.put(bytes);
                buf.flip();
                return new RecordHeader(keyBuf, buf);
            }
            default:
                throw new IllegalArgumentException("Unknown mode: " + mode);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"array", "heapBuffer", "offsetHeapBuffer", "slicedHeapBuffer", "directBuffer", "littleEndianBuffer"})
    public void testTypedAccessorsAcrossBackingModes(String mode) {
        byte[] strBytes = "hello-\u00e9-\uD83D\uDE00".getBytes(StandardCharsets.UTF_8);
        RecordHeader strHeader = fromBytes("str", strBytes, mode);
        assertEquals("hello-\u00e9-\uD83D\uDE00", strHeader.stringValue(StandardCharsets.UTF_8));
        assertEquals("hello-\u00e9-\uD83D\uDE00", strHeader.stringValue(StandardCharsets.UTF_8));
        assertArrayEquals(strBytes, strHeader.value());
        assertEquals("hello-\u00e9-\uD83D\uDE00", strHeader.stringValue(StandardCharsets.UTF_8));

        RecordHeader trueHeader = fromBytes("t", new byte[]{1}, mode);
        assertTrue(trueHeader.booleanValue());
        assertTrue(trueHeader.booleanValue());
        assertArrayEquals(new byte[]{1}, trueHeader.value());
        assertTrue(trueHeader.booleanValue());

        RecordHeader falseHeader = fromBytes("f", new byte[]{0}, mode);
        assertFalse(falseHeader.booleanValue());
        assertArrayEquals(new byte[]{0}, falseHeader.value());
        assertFalse(falseHeader.booleanValue());

        RecordHeader byteHeader = fromBytes("b", new byte[]{-42}, mode);
        assertEquals((byte) -42, byteHeader.byteValue());
        assertEquals((byte) -42, byteHeader.byteValue());
        assertArrayEquals(new byte[]{-42}, byteHeader.value());
        assertEquals((byte) -42, byteHeader.byteValue());

        byte[] shortBytes = ByteBuffer.allocate(Short.BYTES).putShort((short) 0x0102).array();
        RecordHeader shortHeader = fromBytes("s", shortBytes, mode);
        assertEquals((short) 0x0102, shortHeader.shortValue());
        assertEquals((short) 0x0102, shortHeader.shortValue());
        assertArrayEquals(shortBytes, shortHeader.value());
        assertEquals((short) 0x0102, shortHeader.shortValue());

        byte[] intBytes = ByteBuffer.allocate(Integer.BYTES).putInt(0x01020304).array();
        RecordHeader intHeader = fromBytes("i", intBytes, mode);
        assertEquals(0x01020304, intHeader.intValue());
        assertEquals(0x01020304, intHeader.intValue());
        assertArrayEquals(intBytes, intHeader.value());
        assertEquals(0x01020304, intHeader.intValue());

        byte[] longBytes = ByteBuffer.allocate(Long.BYTES).putLong(0x0102030405060708L).array();
        RecordHeader longHeader = fromBytes("l", longBytes, mode);
        assertEquals(0x0102030405060708L, longHeader.longValue());
        assertEquals(0x0102030405060708L, longHeader.longValue());
        assertArrayEquals(longBytes, longHeader.value());
        assertEquals(0x0102030405060708L, longHeader.longValue());

        byte[] floatBytes = ByteBuffer.allocate(Float.BYTES).putFloat(-12.75f).array();
        RecordHeader floatHeader = fromBytes("fl", floatBytes, mode);
        assertEquals(-12.75f, floatHeader.floatValue());
        assertEquals(-12.75f, floatHeader.floatValue());
        assertArrayEquals(floatBytes, floatHeader.value());
        assertEquals(-12.75f, floatHeader.floatValue());

        byte[] doubleBytes = ByteBuffer.allocate(Double.BYTES).putDouble(123456.789d).array();
        RecordHeader doubleHeader = fromBytes("d", doubleBytes, mode);
        assertEquals(123456.789d, doubleHeader.doubleValue());
        assertEquals(123456.789d, doubleHeader.doubleValue());
        assertArrayEquals(doubleBytes, doubleHeader.value());
        assertEquals(123456.789d, doubleHeader.doubleValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {"array", "heapBuffer", "directBuffer"})
    public void testNullValueThrows(String mode) {
        RecordHeader h = fromBytes("nullKey", null, mode);
        assertThrows(IllegalArgumentException.class, () -> h.stringValue(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class, h::booleanValue);
        assertThrows(IllegalArgumentException.class, h::byteValue);
        assertThrows(IllegalArgumentException.class, h::shortValue);
        assertThrows(IllegalArgumentException.class, h::intValue);
        assertThrows(IllegalArgumentException.class, h::longValue);
        assertThrows(IllegalArgumentException.class, h::floatValue);
        assertThrows(IllegalArgumentException.class, h::doubleValue);
        assertThrows(NullPointerException.class, () -> h.stringValue(null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"array", "heapBuffer", "directBuffer"})
    public void testWrongLengthAndInvalidBooleanThrow(String mode) {
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[]{2}, mode).booleanValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[]{-1}, mode).booleanValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[0], mode).booleanValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[2], mode).booleanValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[0], mode).byteValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[2], mode).byteValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[1], mode).shortValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[3], mode).shortValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[3], mode).intValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[5], mode).intValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[7], mode).longValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[9], mode).longValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[3], mode).floatValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[5], mode).floatValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[7], mode).doubleValue());
        assertThrows(IllegalArgumentException.class, () -> fromBytes("k", new byte[9], mode).doubleValue());
        assertThrows(NullPointerException.class, () -> fromBytes("k", new byte[]{1}, mode).stringValue(null));
    }

    @Test
    public void testValueBufferPositionNotMutatedByAccessors() {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.position(2);
        buf.putInt(42);
        buf.position(2);
        buf.limit(6);

        RecordHeader header = new RecordHeader(ByteBuffer.wrap("k".getBytes(StandardCharsets.UTF_8)), buf);
        assertEquals(42, header.intValue());
        assertEquals(2, buf.position());
        assertEquals(6, buf.limit());
    }

    private <T> void assertConcurrentTypedAndValueReads(
        RecordHeader header,
        Function<RecordHeader, T> reader,
        T expectedValue,
        byte[] expectedBytes
    ) {
        int threadCount = 16;
        CountDownLatch startLatch = new CountDownLatch(1);

        var futures = IntStream.range(0, threadCount)
            .mapToObj(i -> CompletableFuture.runAsync(() -> {
                try {
                    startLatch.await();
                    if (i % 2 == 0) {
                        assertEquals(expectedValue, reader.apply(header));
                    } else {
                        assertArrayEquals(expectedBytes, header.value());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            })).collect(Collectors.toUnmodifiableList());

        startLatch.countDown();
        futures.forEach(CompletableFuture::join);
    }

    @RepeatedTest(50)
    public void testConcurrentIntAndValueReadOnHeapBuffer() {
        byte[] bytes = ByteBuffer.allocate(Integer.BYTES).putInt(0x12345678).array();
        RecordHeader header = fromBytes("i", bytes, "offsetHeapBuffer");
        assertConcurrentTypedAndValueReads(header, RecordHeader::intValue, 0x12345678, bytes);
    }

    @RepeatedTest(50)
    public void testConcurrentIntAndValueReadOnDirectBuffer() {
        byte[] bytes = ByteBuffer.allocate(Integer.BYTES).putInt(0x12345678).array();
        RecordHeader header = fromBytes("i", bytes, "directBuffer");
        assertConcurrentTypedAndValueReads(header, RecordHeader::intValue, 0x12345678, bytes);
    }

    @RepeatedTest(50)
    public void testConcurrentStringAndValueReadOnDirectBuffer() {
        byte[] bytes = "concurrent-value".getBytes(StandardCharsets.UTF_8);
        RecordHeader header = fromBytes("s", bytes, "directBuffer");
        assertConcurrentTypedAndValueReads(header, h -> h.stringValue(StandardCharsets.UTF_8), "concurrent-value", bytes);
    }
}
