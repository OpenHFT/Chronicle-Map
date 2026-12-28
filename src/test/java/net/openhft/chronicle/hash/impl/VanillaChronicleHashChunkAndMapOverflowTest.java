/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl;

import net.openhft.chronicle.map.ChronicleMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VanillaChronicleHashChunkAndMapOverflowTest {

    @Test
    void inChunksAvoidsIntAndLongOverflow() {
        try (ChronicleMap<Integer, Integer> map = ChronicleMap
                .of(Integer.class, Integer.class)
                .entries(16)
                .create()) {
            VanillaChronicleHash<?, ?, ?, ?> hash = (VanillaChronicleHash<?, ?, ?, ?>) map;
            long chunkSize = hash.chunkSize;
            assertEquals(1, hash.inChunks(0L));
            assertEquals(1, hash.inChunks(chunkSize));
            long expected = (Integer.MAX_VALUE / chunkSize) + ((Integer.MAX_VALUE % chunkSize) == 0 ? 0L : 1L);
            assertEquals((int) expected, hash.inChunks(Integer.MAX_VALUE));
            assertThrows(IllegalArgumentException.class, () -> hash.inChunks(-1L));
            assertThrows(ArithmeticException.class, () -> hash.inChunks(Long.MAX_VALUE));
        }
    }

    @Test
    void mapRejectsOverflowingMinFileSize(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("overflow.cmap");
        try (ChronicleMap<Integer, Integer> map = ChronicleMap
                .of(Integer.class, Integer.class)
                .entries(16)
                .createPersistedTo(file.toFile())) {
            VanillaChronicleHash<?, ?, ?, ?> hash = (VanillaChronicleHash<?, ?, ?, ?>) map;
            Method mapMethod = VanillaChronicleHash.class.getDeclaredMethod("map", long.class, long.class);
            mapMethod.setAccessible(true);
            InvocationTargetException ex = assertThrows(
                    InvocationTargetException.class,
                    () -> mapMethod.invoke(hash, 4096L, Long.MAX_VALUE - 1024L));
            assertInstanceOf(ArithmeticException.class, ex.getCause());
        }
    }
}
