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

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.utils.Utils;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.Objects;

public class RecordHeader implements Header {
    private ByteBuffer keyBuffer;
    private volatile String key;
    private volatile ByteBuffer valueBuffer;
    private volatile byte[] value;

    public RecordHeader(String key, byte[] value) {
        Objects.requireNonNull(key, "Null header keys are not permitted");
        this.key = key;
        this.value = value;
    }

    public RecordHeader(ByteBuffer keyBuffer, ByteBuffer valueBuffer) {
        this.keyBuffer = Objects.requireNonNull(keyBuffer, "Null header keys are not permitted");
        this.valueBuffer = valueBuffer;
    }
    
    public String key() {
        if (key == null) {
            synchronized (this) {
                if (key == null) {
                    key = Utils.utf8(keyBuffer, keyBuffer.remaining());
                    keyBuffer = null;
                }
            }
        }
        return key;
    }

    public byte[] value() {
        if (value == null && valueBuffer != null) {
            synchronized (this) {
                if (value == null && valueBuffer != null) {
                    value = Utils.toArray(valueBuffer.hasArray() ? valueBuffer : valueBuffer.duplicate());
                    valueBuffer = null;
                }
            }
        }
        return value;
    }

    @Override
    public String stringValue(Charset charset) {
        Objects.requireNonNull(charset, "Charset must not be null");
        ByteBuffer buf = this.valueBuffer;
        if (buf != null) {
            if (buf.hasArray()) {
                return new String(buf.array(), buf.arrayOffset() + buf.position(), buf.remaining(), charset);
            }
            return new String(Utils.toArray(buf.duplicate()), charset);
        }
        byte[] v = this.value;
        if (v == null)
            throw new IllegalArgumentException("Header '" + key() + "' has a null value");
        return new String(v, charset);
    }

    @Override
    public boolean booleanValue() {
        byte b = byteValue();
        if (b != 0 && b != 1)
            throw new IllegalArgumentException("Header '" + key() + "' value " + b + " is not a boolean");
        return b == 1;
    }

    @Override
    public byte byteValue() {
        ByteBuffer buf = nonNullValueBuffer(Byte.BYTES);
        return buf.get(buf.position());
    }

    @Override
    public short shortValue() {
        ByteBuffer buf = nonNullValueBuffer(Short.BYTES);
        return buf.getShort(buf.position());
    }

    @Override
    public int intValue() {
        ByteBuffer buf = nonNullValueBuffer(Integer.BYTES);
        return buf.getInt(buf.position());
    }

    @Override
    public long longValue() {
        ByteBuffer buf = nonNullValueBuffer(Long.BYTES);
        return buf.getLong(buf.position());
    }

    @Override
    public float floatValue() {
        ByteBuffer buf = nonNullValueBuffer(Float.BYTES);
        return buf.getFloat(buf.position());
    }

    @Override
    public double doubleValue() {
        ByteBuffer buf = nonNullValueBuffer(Double.BYTES);
        return buf.getDouble(buf.position());
    }

    private ByteBuffer nonNullValueBuffer(int size) {
        ByteBuffer buf = this.valueBuffer;
        if (buf != null) {
            if (buf.remaining() != size)
                throw new IllegalArgumentException(
                    "Header '" + key() + "' value has " + buf.remaining() + " bytes, expected " + size);
            return buf.order() == ByteOrder.BIG_ENDIAN ? buf : buf.duplicate().order(ByteOrder.BIG_ENDIAN);
        }
        byte[] v = this.value;
        if (v == null)
            throw new IllegalArgumentException("Header '" + key() + "' has a null value");
        if (v.length != size)
            throw new IllegalArgumentException(
                "Header '" + key() + "' value has " + v.length + " bytes, expected " + size);
        return ByteBuffer.wrap(v);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;

        RecordHeader header = (RecordHeader) o;
        return Objects.equals(key(), header.key()) &&
               Arrays.equals(value(), header.value());
    }

    @Override
    public int hashCode() {
        int result = key().hashCode();
        result = 31 * result + Arrays.hashCode(value());
        return result;
    }

    @Override
    public String toString() {
        return "RecordHeader(key = " + key() + ", value = " + Arrays.toString(value()) + ")";
    }

}
