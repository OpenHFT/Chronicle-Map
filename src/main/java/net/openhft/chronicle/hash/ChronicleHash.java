/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash;

import net.openhft.chronicle.bytes.BytesStore;
import net.openhft.chronicle.map.ChronicleMap;
import net.openhft.chronicle.map.MapClosable;
import net.openhft.chronicle.map.MapMethods;
import net.openhft.chronicle.map.MapQueryContext;
import net.openhft.chronicle.set.ChronicleSet;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.File;
import java.lang.reflect.Type;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Common base interface for {@link ChronicleMap} and {@link ChronicleSet}.
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public interface ChronicleHash<K, E extends HashEntry<K>, S extends HashSegmentContext<K, ?>,
        Q extends ExternalHashQueryContext<K>> extends MapClosable {
    /**
     * Returns the file this hash container mapped to, i.e. when it is created by {@link ChronicleHashBuilder#create()} call, or {@code null} if it
     * is purely in-memory, i.e. if it is created by {@link ChronicleHashBuilder#create()} call.
     *
     * @return the file this {@link ChronicleMap} or {@link ChronicleSet} is mapped to, or {@code null} if it is not mapped to any file
     * @see ChronicleHashBuilder#createPersistedTo(File)
     */
    @Nullable
    File file();

    /**
     * Returns the name of this {@code ChronicleHash}, configured by {@link ChronicleHashBuilder#name(String)}, or {@code null}, if not configured.
     *
     * @return the name of this this {@link ChronicleMap} or {@link ChronicleSet}
     */
    @Nullable
    String name();

    /**
     * Returns a {@code String}, useful for identifying this {@code ChronicleHash} in debugging, logging, and error reporting. {@link Object#toString()} of
     * concrete {@code ChronicleHash} subinterfaces, {@link ChronicleMap} and {@link ChronicleSet}, has to follow {@code Map.toString()} and {@code Set.toString()} contracts respectively, making it not always useful (or even impossible to use, if this {@code ChronicleHash} contains a lot of
     * entries) for the purposes listed above.
     * <p>
     * This method return a string of the form:<br><br>
     * [ChronicleMap|ChronicleSet]{name={@link #name()}, file={@link #file()}, identityHashCode={@link System#identityHashCode
     * System.identityHashCode(thisChronicleHash)}}
     * <br><br>
     * This form could be changed in any subsequent Chronicle Map library release (including patch release). The user code shouldn't depend on this
     * form.
     *
     * @return a {@code String}, useful for identifying this {@code ChronicleHash} in debugging, logging, and error reporting
     */
    @NotNull
    String toIdentityString();

    /**
     * Returns the number of entries in this store.
     *
     * @return the number of entries in this store
     */
    long longSize();

    /**
     * Returns the amount of off-heap memory (in bytes), allocated by this {@code ChronicleHash} or shared with with other ChronicleHashes, persisting
     * to the same {@link #file()}.
     * <p>
     * After {@link #close()} this method returns 0.
     *
     * @return the amount of off-heap memory, used by this {@code ChronicleHash} (in bytes)
     */
    long offHeapMemoryUsed();

    /**
     * @return the class of {@code <K>}
     */
    Class<K> keyClass();

    /**
     * @return Type as a Class or UnresolvedType if unknown.
     */
    Type keyType();

    /**
     * Returns a context to perform arbitrary operations with the given key in this store.
     * Conventionally, should be used in a try-with-resources block: <pre>{@code
     * try (ExternalHashQueryContext<K> q = hash.queryContext(key)) {
     *     // ... do something
     * }}</pre>
     * <p>
     * See documentation to {@link HashQueryContext} interface and methods in {@link MapMethods}
     * interface for examples of using contexts. Also see <a href="https://github.com/OpenHFT/Chronicle-Map/blob/ea/docs/CM_Tutorial.adoc#working-with-an-entry-within-a-context">
     * Working with an entry within a context</a> section in the Chronicle Map tutorial.
     *
     * <p>
     * While this context is open, perform operations on its key through the context.
     * Opening a second query context for the same key on this thread throws {@link IllegalStateException}.
     *
     * @param key the queried key
     * @return the context to perform operations with the key
     * @see HashQueryContext
     * @see MapQueryContext
     * @see ExternalHashQueryContext
     * @see MapMethods
     */
    @NotNull
    Q queryContext(K key);

    /**
     * Returns a context to perform arbitrary operations with the given key, provided in {@link Data} form. Equivalent to {@link
     * #queryContext(Object)}, but accepts {@code Data} instead of object key. This method is useful, when you already have {@code Data}, calling this
     * method instead of {@link #queryContext(Object)} might help to avoid unnecessary deserialization.
     * <p>
     * See documentation to {@link HashQueryContext} interface and methods in {@link MapMethods}
     * interface for examples of using contexts. Also see <a href="https://github.com/OpenHFT/Chronicle-Map/blob/ea/docs/CM_Tutorial.adoc#working-with-an-entry-within-a-context">
     * Working with an entry within a context</a> section in the Chronicle Map tutorial.
     *
     * @param key the queried key as {@code Data}
     * @return the context to perform operations with the key
     */
    @NotNull
    Q queryContext(Data<K> key);

    /**
     * Returns a context to perform arbitrary operations with the given key, provided in the serialized form. See {@link #queryContext(Object)} and
     * {@link #queryContext(Data)} for more information on contexts semantics and usage patterns.
     *
     * @param keyBytes the bytes store with the key bytes to query
     * @param offset   actual offset of the key bytes within the given BytesStore
     * @param size     length of the key bytes sequence within the given BytesStore
     * @return the context to perform operations with the key
     */
    @NotNull
    Q queryContext(BytesStore<?, ?> keyBytes, long offset, long size);

    /**
     * Returns a context of the segment with the given index. Segments are indexed from 0 to {@link #segments()}{@code - 1}.
     *
     * @see HashSegmentContext
     */
    S segmentContext(int segmentIndex);

    /**
     * Returns the number of segments in this {@code ChronicleHash}.
     *
     * @see ChronicleHashBuilder#minSegments(int)
     * @see ChronicleHashBuilder#actualSegments(int)
     */
    int segments();

    /**
     * Checks the given predicate on each entry in this {@code ChronicleHash} until all entries have been processed or the predicate returns {@code
     * false} for some entry, or throws an {@code Exception}. Exceptions thrown by the predicate are relayed to the caller.
     * <p>
     * The order in which the entries will be processed is unspecified. It might differ from
     * the order of iteration via {@code Iterator} returned by any method of this {@code ChronicleHash} or it's collection view.
     * <p>
     * If the {@code ChronicleHash} is empty, this method returns {@code true} immediately.
     *
     * @param predicate the predicate to be checked for each entry
     * @return {@code true} if the predicate returned {@code true} for all entries of the {@code ChronicleHash}, {@code false} if it returned {@code
     * false} for the entry
     */
    boolean forEachEntryWhile(Predicate<? super E> predicate);

    /**
     * Performs the given action for each entry in this {@code ChronicleHash} until all entries have been processed or the action throws an {@code
     * Exception}. Exceptions thrown by the action are relayed to the caller.
     * <p>
     * The order in which the entries will be processed is unspecified. It might differ from
     * the order of iteration via {@code Iterator} returned by any method of this {@code ChronicleHash} or it's collection view.
     *
     * @param action the action to be performed for each entry
     */
    void forEachEntry(Consumer<? super E> action);

    /**
     * Releases the off-heap memory, used by this hash container and resources, used by replication, if any. However, if hash container (hence
     * off-heap memory, used by it) is mapped to the file and there are other instances mapping the same data on the server across JVMs, the memory
     * won't be actually freed on operating system level. I. e. this method call doesn't affect other {@link ChronicleMap} or {@link ChronicleSet}
     * instances mapping the same data.
     * <p>
     * If you won't call this method, memory would be held at least until next garbage
     * collection. This could be a problem if, for example, you target rare garbage collections, but load and drop {@code ChronicleHash}es regularly.
     * <p>
     * After this method call, all methods requiring an open hash (querying entries, {@link
     * #longSize()}, {@code size()}, and opening contexts) throw {@link ChronicleHashClosedException}
     * (a {@link net.openhft.chronicle.core.io.ClosedIllegalStateException}). Passive state checks
     * such as {@link #isClosed()} and {@link #isOpen()} remain safe at any time ({@link #isOpen()}
     * returns {@code false}). A successful close is idempotent (repetitive {@code close()}, even
     * from concurrent threads, are safe). If cleanup fails before any native release, a later
     * {@code close()} can resume outstanding work without reopening the container.
     * A warning identifies incomplete cleanup that can be retried.
     * <p>
     * Native references and views bound to entries borrow this hash's off-heap storage and are
     * valid only within the producing context or call while this hash remains open.
     * <p>Close outstanding contexts before closing this hash. A close attempted on the same thread
     * while a {@link #queryContext(Object)}, an {@code acquireContext} handle, or a
     * {@link #forEachEntry(Consumer)} callback is active throws {@link IllegalStateException}
     * and leaves this hash open.
     *
     * @throws IllegalStateException if the calling thread still holds an open context for this hash
     */
    @Override
    void close();

    /**
     * Tells whether or not this {@code ChronicleHash} (on-heap instance) is open.
     *
     * @return {@code true} is {@link #close()} is not yet called
     */
    default boolean isOpen() {
        return !isClosed();
    }
}
