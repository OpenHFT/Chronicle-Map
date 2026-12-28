/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A key or value whose size differs from the constant size is rejected with the same message whether it is
 * too short or too long, before any chunk is allocated.
 */
class ConstantSizeMismatchTest {

    private static final String CONSTANT_SIZE_MESSAGE = "constant size should be: 8";

    private static ChronicleMap<byte[], byte[]> newMap() {
        return ChronicleMap.of(byte[].class, byte[].class)
                .constantKeySizeBySample(new byte[8])
                .constantValueSizeBySample(new byte[8])
                .entries(100)
                .create();
    }

    private static byte[] bytes(int length, int seed) {
        byte[] b = new byte[length];
        for (int i = 0; i < length; i++)
            b[i] = (byte) (seed + i);
        return b;
    }

    private static void assertConstantSizeRejected(ChronicleMap<byte[], byte[]> map, byte[] key, byte[] value) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> map.put(key, value),
                key.length + "-byte key, " + value.length + "-byte value");
        assertTrue(e.getMessage().contains(CONSTANT_SIZE_MESSAGE), e.getMessage());
    }

    @Test
    void safePutKeepsTheExistingValueOnConstantSizeMismatch() {
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            byte[] key = bytes(8, 1);
            byte[] original = bytes(8, 100);
            map.put(key, original);
            java.util.concurrent.atomic.AtomicInteger callbacks = new java.util.concurrent.atomic.AtomicInteger();
            for (int size : new int[]{7, 9}) {
                IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                        () -> map.safePut(key, bytes(size, 50), (k, v) -> callbacks.incrementAndGet()));
                assertTrue(ex.getMessage().contains(CONSTANT_SIZE_MESSAGE));
                assertEquals(0, callbacks.get());
                assertArrayEquals(original, map.get(key));
            }
        }
    }

    @Test
    void tooLongKeyIsAConstantSizeMismatch() {
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            assertConstantSizeRejected(map, bytes(9, 1), bytes(8, 100));
            assertConstantSizeRejected(map, bytes(12, 1), bytes(8, 100));
            assertConstantSizeRejected(map, bytes(100, 1), bytes(8, 100));
            assertEquals(0, map.size());
        }
    }

    @Test
    void tooLongValueIsAConstantSizeMismatch() {
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            assertConstantSizeRejected(map, bytes(8, 1), bytes(9, 100));
            assertConstantSizeRejected(map, bytes(8, 1), bytes(12, 100));
            assertConstantSizeRejected(map, bytes(8, 1), bytes(100, 100));
            assertEquals(0, map.size());
        }
    }

    @Test
    void tooShortKeyOrValueLeavesTheMapEmpty() {
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            assertConstantSizeRejected(map, bytes(4, 1), bytes(8, 100));
            assertConstantSizeRejected(map, bytes(0, 1), bytes(8, 100));
            assertConstantSizeRejected(map, bytes(8, 1), bytes(4, 100));
            assertConstantSizeRejected(map, bytes(8, 1), bytes(0, 100));
            assertEquals(0, map.size());
        }
    }

    @Test
    void replacingWithAWrongSizeValueKeepsTheOldValue() {
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            byte[] key = bytes(8, 1);
            byte[] value = bytes(8, 100);
            map.put(key, value);
            assertConstantSizeRejected(map, key, bytes(12, 50));
            assertConstantSizeRejected(map, key, bytes(4, 50));
            assertArrayEquals(value, map.get(key));
            assertEquals(1, map.size());
        }
    }

    @Test
    void rejectedPutsDoNotUseUpTheMap() {
        byte[] shortKey = bytes(4, 1);
        byte[] longKey = bytes(9, 1);
        byte[] validKey = bytes(8, 1);
        byte[] shortValue = bytes(4, 100);
        byte[] longValue = bytes(12, 100);
        byte[] validValue = bytes(8, 100);
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            for (int i = 0; i < 1_000; i++) {
                assertThrows(IllegalArgumentException.class, () -> map.put(shortKey, validValue));
                assertThrows(IllegalArgumentException.class, () -> map.put(validKey, shortValue));
                assertThrows(IllegalArgumentException.class, () -> map.put(longKey, validValue));
                assertThrows(IllegalArgumentException.class, () -> map.put(validKey, longValue));
            }
            for (int i = 0; i < 100; i++)
                map.put(bytes(8, i), bytes(8, 100 + i));
            assertEquals(100, map.size());
            assertArrayEquals(bytes(8, 142), map.get(bytes(8, 42)));
        }
    }

    @Test
    void wrongSizeLookupsFindNothingControl() {
        try (ChronicleMap<byte[], byte[]> map = newMap()) {
            map.put(bytes(8, 1), bytes(8, 100));
            assertNull(map.get(bytes(12, 1)));
            assertNull(map.get(bytes(4, 1)));
            assertFalse(map.containsKey(bytes(12, 1)));
            assertFalse(map.containsKey(bytes(4, 1)));
            assertNull(map.remove(bytes(12, 1)));
            assertEquals(1, map.size());
            assertTrue(Arrays.equals(bytes(8, 100), map.get(bytes(8, 1))));
        }
    }
}
