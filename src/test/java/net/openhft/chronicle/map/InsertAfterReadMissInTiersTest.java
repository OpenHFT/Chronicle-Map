/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.hash.ChronicleHashBuilderPrivateAPI;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A key found absent under the read lock may be inserted by another thread before this thread takes
 * the update lock. The search has to be repeated, also in a segment which has grown to more tiers.
 */
@Timeout(60)
class InsertAfterReadMissInTiersTest {

    private static final int FILLED = 500;
    private static final int KEY = 1_000;

    private static ChronicleMap<Integer, Integer> tieredMap(boolean replicated) {
        ChronicleMapBuilder<Integer, Integer> builder =
                ChronicleMapBuilder.of(Integer.class, Integer.class)
                        .entries(20).actualSegments(1).maxBloatFactor(20);
        if (replicated)
            ((ChronicleHashBuilderPrivateAPI<?, ?>) Jvm.getValue(builder, "privateAPI"))
                    .replication((byte) 1);
        ChronicleMap<Integer, Integer> map = builder.create();
        int resizesBefore = map.remainingAutoResizes();
        for (int i = 0; i < FILLED; i++)
            map.put(i, i);
        assertTrue(map.remainingAutoResizes() < resizesBefore, "the segment has no second tier");
        return map;
    }

    private static void assertConsistent(ChronicleMap<Integer, Integer> map, int expectedValue) {
        assertEquals(expectedValue, map.get(KEY));
        assertEquals(FILLED + 1, map.size());
        Set<Integer> keys = new HashSet<>();
        map.forEach((k, v) -> assertTrue(keys.add(k), () -> "visited twice: " + k));
        assertEquals(FILLED + 1, keys.size());
        map.remove(KEY);
        assertNull(map.get(KEY));
        assertEquals(FILLED, map.size());
    }

    /**
     * Takes the update lock, waits until the other thread has missed the key under the read lock
     * and stands in line for the update lock, and only then inserts the key.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void putIfAbsentSeesInsertMadeWhileWaiting(boolean replicated) throws InterruptedException {
        try (ChronicleMap<Integer, Integer> map = tieredMap(replicated)) {
            AtomicReference<Object> result = new AtomicReference<>();
            Thread second = new Thread(() -> {
                try {
                    result.set(map.putIfAbsent(KEY, 2));
                } catch (Throwable t) {
                    result.set(t);
                }
            }, "second-put-if-absent");
            try (ExternalMapQueryContext<Integer, Integer, ?> first = map.queryContext(KEY)) {
                first.updateLock().lock();
                second.start();
                while (!waitsForUpdateLock(second)) {
                    assertTrue(second.isAlive(), () -> "did not wait: " + result);
                    Thread.sleep(1);
                }
                first.insert(first.absentEntry(), first.wrapValueAsData(1));
            }
            second.join();
            assertEquals(1, result.get());
            assertConsistent(map, 1);
        }
    }

    private static boolean waitsForUpdateLock(Thread thread) {
        for (StackTraceElement element : thread.getStackTrace())
            if (element.getMethodName().equals("updateLock") && element.getClassName().endsWith("SegmentHeader"))
                return true;
        return false;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void contextSearchesAgainAfterReadUnlock(boolean replicated) throws InterruptedException {
        try (ChronicleMap<Integer, Integer> map = tieredMap(replicated);
             ExternalMapQueryContext<Integer, Integer, ?> context = map.queryContext(KEY)) {
            context.readLock().lock();
            assertNotNull(context.absentEntry());
            context.readLock().unlock();

            Thread other = new Thread(() -> map.put(KEY, 1));
            other.start();
            other.join();

            context.updateLock().lock();
            assertNull(context.absentEntry());
            MapEntry<Integer, Integer> entry = context.entry();
            assertNotNull(entry);
            assertEquals(1, entry.value().get());
        }
    }
}
