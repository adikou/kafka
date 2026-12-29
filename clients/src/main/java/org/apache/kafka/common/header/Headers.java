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
 * A mutable ordered collection of {@link Header} objects. Note that multiple headers may have the same {@link Header#key() key}.
 * <p>
 * The order of headers is preserved in the order they were added.
 */
@InterfaceAudience.Public
public interface Headers extends Iterable<Header> {

    /**
     * Adds a header (key inside), to the end, returning if the operation succeeded.
     *
     * @param header the Header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    Headers add(Header header) throws IllegalStateException;

    /**
     * Creates and adds a header, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added; may be null.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    Headers add(String key, byte[] value) throws IllegalStateException;

    /**
     * Creates and adds a header with a boolean value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addBoolean(String key, boolean value) throws IllegalStateException {
        return add(key, new byte[]{(byte) (value ? 1 : 0)});
    }

    /**
     * Creates and adds a header with a byte value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addByte(String key, byte value) throws IllegalStateException {
        return add(key, new byte[]{value});
    }

    /**
     * Creates and adds a header with a string value encoded using the given charset, to the end, returning if the
     * operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added; may be null.
     * @param charset the charset to use for encoding the string value; must not be null.
     * @return this instance of the Headers, once the header is added.
     * @throws NullPointerException if charset is null.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addString(String key, String value, Charset charset) throws IllegalStateException {
        Objects.requireNonNull(charset, "Charset must not be null");
        return add(key, value == null ? null : value.getBytes(charset));
    }

    /**
     * Creates and adds a header with a short value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addShort(String key, short value) throws IllegalStateException {
        return add(key, ByteBuffer.allocate(Short.BYTES).putShort(value).array());
    }

    /**
     * Creates and adds a header with an int value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addInt(String key, int value) throws IllegalStateException {
        return add(key, ByteBuffer.allocate(Integer.BYTES).putInt(value).array());
    }

    /**
     * Creates and adds a header with a long value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addLong(String key, long value) throws IllegalStateException {
        return add(key, ByteBuffer.allocate(Long.BYTES).putLong(value).array());
    }

    /**
     * Creates and adds a header with a float value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addFloat(String key, float value) throws IllegalStateException {
        return add(key, ByteBuffer.allocate(Float.BYTES).putFloat(value).array());
    }

    /**
     * Creates and adds a header with a double value, to the end, returning if the operation succeeded.
     *
     * @param key of the header to be added; must not be null.
     * @param value of the header to be added.
     * @return this instance of the Headers, once the header is added.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    default Headers addDouble(String key, double value) throws IllegalStateException {
        return add(key, ByteBuffer.allocate(Double.BYTES).putDouble(value).array());
    }

    /**
     * Removes all headers for the given key returning if the operation succeeded,
     * while preserving the insertion order of the remaining headers.
     * 
     * @param key to remove all headers for; must not be null.
     * @return this instance of the Headers, once the header is removed.
     * @throws IllegalStateException is thrown if headers are in a read-only state.
     */
    Headers remove(String key) throws IllegalStateException;

    /**
     * Returns just one (the very last) header for the given key, if present.
     * 
     * @param key to get the last header for; must not be null.
     * @return this last header matching the given key, returns null if not present.
     */
    Header lastHeader(String key);

    /**
     * Returns all headers for the given key, in the order they were added in, if present.
     * The iterator does not support {@link java.util.Iterator#remove()}.
     *
     * @param key to return the headers for; must not be null.
     * @return all headers for the given key, in the order they were added in, if NO headers are present an empty iterable is returned.
     */
    Iterable<Header> headers(String key);

    /**
     * Returns all headers as an array, in the order they were added in.
     *
     * @return the headers as a Header[], mutating this array will not affect the Headers, if NO headers are present an empty array is returned.
     */
    Header[] toArray();

}
