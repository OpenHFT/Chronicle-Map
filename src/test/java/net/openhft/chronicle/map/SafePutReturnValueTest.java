/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Pins the documented return value of {@link ChronicleMap#safePut(Object, Object, BiConsumer)}:
 * the previous value, as for {@link ChronicleMap#put(Object, Object)}, and {@code null} when the
 * entry is rejected.
 */
class SafePutReturnValueTest {

    @Test
    void safePutReturnsPreviousValueLikePut() {
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .entries(100).averageKey("k2").averageValue("v2").create()) {
            AtomicInteger failures = new AtomicInteger();
            BiConsumer<String, String> onFail = (k, v) -> failures.incrementAndGet();

            assertNull(map.safePut("k2", "v2", onFail), "new key returns null, not the value put");
            assertEquals("v2", map.safePut("k2", "v3", onFail), "existing key returns the previous value");
            assertEquals("v3", map.get("k2"));
            assertEquals(0, failures.get());

            assertEquals("v3", map.put("k2", "v4"), "put returns the previous value the same way");
        }
    }

    @Test
    void rejectedSafePutReturnsNullAndLeavesMapUnchanged() {
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .entries(100).averageKey("k2").averageValue("v2")
                .actualChunkSize(64).maxChunksPerEntry(1).create()) {
            String oversized = String.join("", java.util.Collections.nCopies(256, "x"));
            AtomicInteger failures = new AtomicInteger();
            BiConsumer<String, String> onFail = (k, v) -> {
                assertEquals("k2", k);
                assertSame(oversized, v);
                failures.incrementAndGet();
            };

            map.put("k2", "v3");
            assertNull(map.safePut("k2", oversized, onFail),
                    "a rejected put returns null even though the key has a value");
            assertEquals(1, failures.get());
            assertEquals("v3", map.get("k2"));
        }
    }

    @Test
    void safePutReturnsNullWhenPutReturnsNullIsConfigured() {
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .entries(100).averageKey("k2").averageValue("v2").putReturnsNull(true).create()) {
            AtomicInteger failures = new AtomicInteger();
            BiConsumer<String, String> onFail = (k, v) -> failures.incrementAndGet();

            assertNull(map.safePut("k2", "v2", onFail));
            assertNull(map.safePut("k2", "v3", onFail));
            assertEquals("v3", map.get("k2"));
            assertEquals(0, failures.get());
        }
    }
}
