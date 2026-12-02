/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.serialization;

import net.openhft.chronicle.hash.ChronicleHash;
import net.openhft.chronicle.hash.ChronicleHashBuilder;
import net.openhft.chronicle.hash.Data;
import net.openhft.chronicle.map.ChronicleMapBuilder;
import net.openhft.chronicle.wire.Marshallable;
import org.jetbrains.annotations.NotNull;

import java.nio.ByteBuffer;

/**
 * Strategy of accessing flat byte contents of objects, using a reusable {@link Data} object, cached
 * inside the {@code DataAccess} instance. This strategy interface is suitable for types of objects,
 * that are already in fact sequences of bytes ({@code byte[]}, {@link ByteBuffer}, etc.) and
 * shouldn't be serialized, and allows to avoid extra data copying. Accessed bytes should be later
 * readable by some {@link BytesReader}.
 * <p>
 * Read <a href="https://github.com/OpenHFT/Chronicle-Map/blob/ea/docs/CM_Tutorial_DataAccess.adoc">{@link
 * DataAccess} and {@code SizedReader}</a> and
 * <a href="https://github.com/OpenHFT/Chronicle-Map/blob/ea/docs/CM_Tutorial.adoc#custom-serialization-checklist">custom
 * serialization checklist</a> sections in the Chronicle Map tutorial for more information on this
 * interface, how to implement and use it properly.
 *
 * @param <T> the type of objects accessed
 * @see ChronicleHashBuilder#keyReaderAndDataAccess(SizedReader, DataAccess)
 * @see ChronicleMapBuilder#valueReaderAndDataAccess(SizedReader, DataAccess)
 */
public interface DataAccess<T> extends StatefulCopyable<DataAccess<T>>, Marshallable {

    /**
     * Obtain {@code Data} accessor to the bytes of the given object. Typically a {@code Data}
     * instance should be cached in a field of this {@code DataAccess}, so always the same object
     * is returned.
     * <p>
     * Keep the supplied object unchanged while using the returned data. An accessor may retain
     * the object and cache its serialized bytes when this method is called.
     *
     * @param instance the object to access bytes (serialized form) of
     * @return an accessor to the bytes of the given object
     */
    Data<T> getData(@NotNull T instance);

    /**
     * Clear references to the accessed object (provided in {@link #getData(Object)} method) in
     * caching fields of this {@code DataAccess} or the cached {@link Data} object, returned from
     * {@link #getData(Object)}.
     * <p>
     * {@code DataAccess} is cached itself in thread-local variables for {@link ChronicleHash}
     * instances, this method prevents leaking of accessed objects (they are not eligible for
     * garbage collection while there are some references).
     */
    void uninit();
}
