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

import org.apache.kafka.common.annotation.InterfaceAudience;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.util.Objects;

/**
 * A header is a key-value pair.
 */
@InterfaceAudience.Public
public interface Header {

    /**
     * Returns the key of the header.
     *
     * @return the header's key; must not be null.
     */
    String key();

    /**
     * Returns the value of the header.
     *
     * @return the header's value; may be null.
     */
    byte[] value();

    /**
     * Returns the header's value decoded as a string using the given charset. This interprets the raw bytes
     * using the specified character encoding. It does not perform type conversion; for example, a header
     * created with {@link Headers#addInt(String, int) addInt(key, 3)} contains the bytes {@code [0,0,0,3]},
     * and calling this method will return the string encoding of those four bytes, not {@code "3"}.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a string with the
     * matching charset.
     *
     * @param charset the charset to use for decoding; must not be null.
     * @return the header's value decoded as a string.
     * @throws NullPointerException if charset is null.
     * @throws IllegalArgumentException if the header's value is null.
     */
    default String stringValue(Charset charset) {
        Objects.requireNonNull(charset, "Charset must not be null");
        return new String(nonNullValue(), charset);
    }

    /**
     * Returns the header's value interpreted as a boolean, where {@code 0x01} is {@code true} and {@code 0x00}
     * is {@code false}.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a boolean.
     *
     * @return the header's value as a boolean.
     * @throws IllegalArgumentException if the header's value is null, is not exactly 1 byte, or is neither
     *         {@code 0x00} nor {@code 0x01}.
     */
    default boolean booleanValue() {
        byte b = nonNullValue(Byte.BYTES)[0];
        if (b != 0 && b != 1)
            throw new IllegalArgumentException("Header '" + key() + "' value " + b + " is not a boolean");
        return b == 1;
    }

    /**
     * Returns the header's value as a single byte.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a byte.
     *
     * @return the header's value as a byte.
     * @throws IllegalArgumentException if the header's value is null or is not exactly 1 byte.
     */
    default byte byteValue() {
        return nonNullValue(Byte.BYTES)[0];
    }

    /**
     * Returns the header's value interpreted as a big-endian short.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a short.
     *
     * @return the header's value as a short.
     * @throws IllegalArgumentException if the header's value is null or is not exactly 2 bytes.
     */
    default short shortValue() {
        return ByteBuffer.wrap(nonNullValue(Short.BYTES)).getShort();
    }

    /**
     * Returns the header's value interpreted as a big-endian int.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as an int.
     *
     * @return the header's value as an int.
     * @throws IllegalArgumentException if the header's value is null or is not exactly 4 bytes.
     */
    default int intValue() {
        return ByteBuffer.wrap(nonNullValue(Integer.BYTES)).getInt();
    }

    /**
     * Returns the header's value interpreted as a big-endian long.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a long.
     *
     * @return the header's value as a long.
     * @throws IllegalArgumentException if the header's value is null or is not exactly 8 bytes.
     */
    default long longValue() {
        return ByteBuffer.wrap(nonNullValue(Long.BYTES)).getLong();
    }

    /**
     * Returns the header's value interpreted as a big-endian IEEE 754 float.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a float.
     *
     * @return the header's value as a float.
     * @throws IllegalArgumentException if the header's value is null or is not exactly 4 bytes.
     */
    default float floatValue() {
        return ByteBuffer.wrap(nonNullValue(Float.BYTES)).getFloat();
    }

    /**
     * Returns the header's value interpreted as a big-endian IEEE 754 double.
     *
     * <p>It is the caller's responsibility to ensure the value was originally stored as a double.
     *
     * @return the header's value as a double.
     * @throws IllegalArgumentException if the header's value is null or is not exactly 8 bytes.
     */
    default double doubleValue() {
        return ByteBuffer.wrap(nonNullValue(Double.BYTES)).getDouble();
    }

    private byte[] nonNullValue() {
        byte[] v = value();
        if (v == null)
            throw new IllegalArgumentException("Header '" + key() + "' has a null value");
        return v;
    }

    private byte[] nonNullValue(int size) {
        byte[] v = nonNullValue();
        if (v.length != size)
            throw new IllegalArgumentException(
                "Header '" + key() + "' value has " + v.length + " bytes, expected " + size);
        return v;
    }

}
