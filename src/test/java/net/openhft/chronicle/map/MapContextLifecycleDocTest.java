/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.values.Values;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MapContextLifecycleDocTest {

    @Test
    void acquireContextHoldsWriteLockExcludingConcurrentSegmentReaders() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ChronicleMap<Long, LongValue> map = ChronicleMapBuilder
                .of(Long.class, LongValue.class)
                .entries(16)
                .actualSegments(1)
                .create()) {
            assertEquals(1, map.segments());
            LongValue initial = Values.newHeapInstance(LongValue.class);
            initial.setValue(7L);
            map.put(1L, initial);
            map.put(2L, initial);

            LongValue value = Values.newHeapInstance(LongValue.class);
            try (Closeable handle = map.acquireContext(1L, value)) {
                assertNotNull(handle);
                Boolean acquiredReadLock = executor.submit(() -> {
                    try (ExternalMapQueryContext<Long, LongValue, ?> q = map.queryContext(2L)) {
                        return q.readLock().tryLock();
                    }
                }).get(5, TimeUnit.SECONDS);
                assertFalse(acquiredReadLock,
                        "Another thread must not acquire a read lock while acquireContext holds the write lock");
            }
            Boolean acquiredAfterClose = executor.submit(() -> {
                try (ExternalMapQueryContext<Long, LongValue, ?> q = map.queryContext(2L)) {
                    return q.readLock().tryLock();
                }
            }).get(5, TimeUnit.SECONDS);
            assertTrue(acquiredAfterClose,
                    "Read lock must be available after acquireContext handle closes");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void closeFromActiveAcquireContextOnSameThreadThrowsAndLeavesMapOpen() {
        try (ChronicleMap<Long, LongValue> map = ChronicleMapBuilder
                .of(Long.class, LongValue.class)
                .entries(16)
                .actualSegments(1)
                .create()) {
            LongValue value = Values.newHeapInstance(LongValue.class);
            try (Closeable handle = map.acquireContext(1L, value)) {
                assertNotNull(handle);
                assertThrows(IllegalStateException.class, map::close);
                assertTrue(map.isOpen(), "Rejected close inside acquireContext must leave the map open");
                value.setValue(42L);
            }
            assertTrue(map.isOpen());
            assertEquals(42L, map.get(1L).getValue());
        }
    }

    @Test
    void closeFromLockFreeQueryContextOnSameThreadThrowsAndLeavesMapOpen() {
        try (ChronicleMap<Long, LongValue> map = ChronicleMapBuilder
                .of(Long.class, LongValue.class)
                .entries(16)
                .actualSegments(1)
                .create()) {
            LongValue initial = Values.newHeapInstance(LongValue.class);
            initial.setValue(9L);
            map.put(1L, initial);

            try (ExternalMapQueryContext<Long, LongValue, ?> context = map.queryContext(1L)) {
                assertNotNull(context);
                assertThrows(IllegalStateException.class, map::close);
                assertTrue(map.isOpen(), "Rejected close inside lock-free queryContext must leave the map open");
            }
            assertTrue(map.isOpen());
            assertEquals(9L, map.get(1L).getValue());
        }
    }
}
