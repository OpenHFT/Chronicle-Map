/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class FixedSizeReplacementPolicyTest {
    @Test void ordinarySafePut() { checkSafePut(false); }
    @Test void replicatedSafePut() { checkSafePut(true); }
    @Test void ordinaryIteration() { checkIteration(false); }
    @Test void replicatedIteration() { checkIteration(true); }

    private static ChronicleMap<byte[], byte[]> open(boolean replicated) {
        ChronicleMapBuilder<byte[], byte[]> builder = ChronicleMap.of(byte[].class, byte[].class)
                .constantKeySizeBySample(new byte[8]).constantValueSizeBySample(new byte[8]).entries(64);
        if (replicated)
            builder.replication((byte) 1);
        return builder.create();
    }

    private static byte[] bytes(int size, int value) {
        byte[] result = new byte[size];
        Arrays.fill(result, (byte) value);
        return result;
    }

    private void checkSafePut(boolean replicated) {
        byte[] key = bytes(8, 1);
        byte[] original = bytes(8, 2);
        AtomicInteger callbacks = new AtomicInteger();
        try (ChronicleMap<byte[], byte[]> map = open(replicated)) {
            map.put(key, original);
            for (int length : new int[]{7, 9, 128}) {
                byte[] invalid = bytes(length, 4);
                assertThrows(IllegalArgumentException.class,
                        () -> map.safePut(key, invalid, (k, v) -> callbacks.incrementAndGet()));
                assertEquals(0, callbacks.get());
                assertArrayEquals(original, map.get(key));
            }
            map.safePut(key, bytes(8, 3), (k, v) -> callbacks.incrementAndGet());
            assertArrayEquals(bytes(8, 3), map.get(key));
            assertEquals(0, callbacks.get());
        }
    }

    private void checkIteration(boolean replicated) {
        byte[] key = bytes(8, 1);
        byte[] original = bytes(8, 2);
        try (ChronicleMap<byte[], byte[]> map = open(replicated)) {
            map.put(key, original);
            for (int length : new int[]{7, 9, 128}) {
                IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                        () -> map.forEachEntry(entry -> entry.doReplaceValue(
                                entry.context().wrapValueAsData(bytes(length, 4)))));
                assertTrue(error.getMessage().contains("constant size"), error::getMessage);
                assertArrayEquals(original, map.get(key));
            }
            map.forEachEntry(entry -> entry.doReplaceValue(entry.context().wrapValueAsData(bytes(8, 3))));
            assertArrayEquals(bytes(8, 3), map.get(key));
        }
    }
}
