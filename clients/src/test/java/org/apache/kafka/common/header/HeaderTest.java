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
package org.apache.kafka.common.header;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HeaderTest {

    private static final class MinimalHeader implements Header {
        private final String key;
        private final byte[] value;

        private MinimalHeader(String key, byte[] value) {
            this.key = key;
            this.value = value;
        }

        @Override
        public String key() {
            return key;
        }

        @Override
        public byte[] value() {
            return value;
        }
    }

    private static final class MinimalHeaders implements Headers {
        private final List<Header> headers = new ArrayList<>();

        @Override
        public Headers add(Header header) {
            headers.add(header);
            return this;
        }

        @Override
        public Headers add(String key, byte[] value) {
            return add(new MinimalHeader(key, value));
        }

        @Override
        public Headers remove(String key) {
            headers.removeIf(h -> h.key().equals(key));
            return this;
        }

        @Override
        public Header lastHeader(String key) {
            for (int i = headers.size() - 1; i >= 0; i--) {
                if (headers.get(i).key().equals(key)) {
                    return headers.get(i);
                }
            }
            return null;
        }

        @Override
        public Iterable<Header> headers(String key) {
            return headers.stream().filter(h -> h.key().equals(key)).collect(Collectors.toList());
        }

        @Override
        public Header[] toArray() {
            return headers.toArray(new Header[0]);
        }

        @Override
        public Iterator<Header> iterator() {
            return headers.iterator();
        }
    }

    @Test
    public void testStringAddAndAccess() {
        Headers headers = new MinimalHeaders();
        assertSame(headers, headers.addString("utf8", "hello-\u00e9-\uD83D\uDE00", StandardCharsets.UTF_8));
        assertSame(headers, headers.addString("utf16", "hello", StandardCharsets.UTF_16BE));
        assertSame(headers, headers.addString("latin1", "caf\u00e9", StandardCharsets.ISO_8859_1));
        assertSame(headers, headers.addString("empty", "", StandardCharsets.UTF_8));
        assertSame(headers, headers.addString("nullVal", null, StandardCharsets.UTF_8));

        assertEquals("hello-\u00e9-\uD83D\uDE00", headers.lastHeader("utf8").stringValue(StandardCharsets.UTF_8));
        assertEquals("hello", headers.lastHeader("utf16").stringValue(StandardCharsets.UTF_16BE));
        assertArrayEquals("hello".getBytes(StandardCharsets.UTF_16BE), headers.lastHeader("utf16").value());
        assertEquals("caf\u00e9", headers.lastHeader("latin1").stringValue(StandardCharsets.ISO_8859_1));
        assertEquals("", headers.lastHeader("empty").stringValue(StandardCharsets.UTF_8));
        assertNull(headers.lastHeader("nullVal").value());
    }

    @Test
    public void testStringValueDoesNotPerformTypeConversion() {
        Headers headers = new MinimalHeaders();
        headers.addInt("num", 3);
        assertEquals("\u0000\u0000\u0000\u0003", headers.lastHeader("num").stringValue(StandardCharsets.UTF_8));
    }

    @Test
    public void testNullCharsetThrowsNpe() {
        Headers headers = new MinimalHeaders();
        assertThrows(NullPointerException.class, () -> headers.addString("k", "v", null));
        assertThrows(NullPointerException.class, () -> headers.addString("k", null, null));

        Header nonNullHeader = new MinimalHeader("k", "v".getBytes(StandardCharsets.UTF_8));
        assertThrows(NullPointerException.class, () -> nonNullHeader.stringValue(null));

        Header nullHeader = new MinimalHeader("k", null);
        assertThrows(NullPointerException.class, () -> nullHeader.stringValue(null));
    }

    @Test
    public void testBooleanAddAndAccess() {
        Headers headers = new MinimalHeaders();
        assertSame(headers, headers.addBoolean("t", true));
        assertSame(headers, headers.addBoolean("f", false));

        assertArrayEquals(new byte[]{1}, headers.lastHeader("t").value());
        assertArrayEquals(new byte[]{0}, headers.lastHeader("f").value());
        assertTrue(headers.lastHeader("t").booleanValue());
        assertFalse(headers.lastHeader("f").booleanValue());
    }

    @Test
    public void testInvalidBooleanValuesThrow() {
        for (byte b : new byte[]{-128, -1, 2, 127}) {
            Header h = new MinimalHeader("flag", new byte[]{b});
            assertThrows(IllegalArgumentException.class, h::booleanValue);
        }
    }

    @Test
    public void testByteAddAndAccess() {
        Headers headers = new MinimalHeaders();
        for (byte v : new byte[]{Byte.MIN_VALUE, -1, 0, 1, 42, Byte.MAX_VALUE}) {
            assertSame(headers, headers.addByte("b", v));
            assertArrayEquals(new byte[]{v}, headers.lastHeader("b").value());
            assertEquals(v, headers.lastHeader("b").byteValue());
        }
    }

    @Test
    public void testShortAddAndAccess() {
        Headers headers = new MinimalHeaders();
        for (short v : new short[]{Short.MIN_VALUE, -1, 0, 1, 0x0102, Short.MAX_VALUE}) {
            assertSame(headers, headers.addShort("s", v));
            assertEquals(v, headers.lastHeader("s").shortValue());
        }
        headers.addShort("be", (short) 0x0102);
        assertArrayEquals(new byte[]{0x01, 0x02}, headers.lastHeader("be").value());
    }

    @Test
    public void testIntAddAndAccess() {
        Headers headers = new MinimalHeaders();
        for (int v : new int[]{Integer.MIN_VALUE, -1, 0, 1, 0x01020304, Integer.MAX_VALUE}) {
            assertSame(headers, headers.addInt("i", v));
            assertEquals(v, headers.lastHeader("i").intValue());
        }
        headers.addInt("be", 0x01020304);
        assertArrayEquals(new byte[]{0x01, 0x02, 0x03, 0x04}, headers.lastHeader("be").value());
    }

    @Test
    public void testLongAddAndAccess() {
        Headers headers = new MinimalHeaders();
        for (long v : new long[]{Long.MIN_VALUE, -1L, 0L, 1L, 0x0102030405060708L, Long.MAX_VALUE}) {
            assertSame(headers, headers.addLong("l", v));
            assertEquals(v, headers.lastHeader("l").longValue());
        }
        headers.addLong("be", 0x0102030405060708L);
        assertArrayEquals(
            new byte[]{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08},
            headers.lastHeader("be").value());
    }

    @Test
    public void testFloatAddAndAccess() {
        Headers headers = new MinimalHeaders();
        float[] values = {
            Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -1.5f, -0.0f, 0.0f,
            Float.MIN_VALUE, 1.5f, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN
        };
        for (float v : values) {
            assertSame(headers, headers.addFloat("f", v));
            assertEquals(Float.floatToRawIntBits(v), Float.floatToRawIntBits(headers.lastHeader("f").floatValue()));
        }
    }

    @Test
    public void testDoubleAddAndAccess() {
        Headers headers = new MinimalHeaders();
        double[] values = {
            Double.NEGATIVE_INFINITY, -Double.MAX_VALUE, -1.5d, -0.0d, 0.0d,
            Double.MIN_VALUE, 1.5d, Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN
        };
        for (double v : values) {
            assertSame(headers, headers.addDouble("d", v));
            assertEquals(Double.doubleToRawLongBits(v), Double.doubleToRawLongBits(headers.lastHeader("d").doubleValue()));
        }
    }

    @Test
    public void testNullValueThrowsIllegalArgumentException() {
        Header h = new MinimalHeader("nullKey", null);
        assertThrows(IllegalArgumentException.class, () -> h.stringValue(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class, h::booleanValue);
        assertThrows(IllegalArgumentException.class, h::byteValue);
        assertThrows(IllegalArgumentException.class, h::shortValue);
        assertThrows(IllegalArgumentException.class, h::intValue);
        assertThrows(IllegalArgumentException.class, h::longValue);
        assertThrows(IllegalArgumentException.class, h::floatValue);
        assertThrows(IllegalArgumentException.class, h::doubleValue);
    }

    @Test
    public void testWrongLengthThrowsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[0]).booleanValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[2]).booleanValue());

        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[0]).byteValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[2]).byteValue());

        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[1]).shortValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[3]).shortValue());

        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[3]).intValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[5]).intValue());

        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[7]).longValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[9]).longValue());

        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[3]).floatValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[5]).floatValue());

        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[7]).doubleValue());
        assertThrows(IllegalArgumentException.class, () -> new MinimalHeader("k", new byte[9]).doubleValue());
    }
}
