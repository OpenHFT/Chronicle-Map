/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.map.ChronicleMap;
import net.openhft.chronicle.map.ChronicleMapBuilder;
import net.openhft.chronicle.map.VanillaChronicleMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PublicCloseRetryTest {
    @Test
    void retryReleasesReplicatedNativeMemory() throws IOException {
        checkRetry(null, true);
    }

    @Test
    void retryReleasesPersistedFile(@TempDir File directory) throws IOException {
        checkRetry(new File(directory, "map.dat"), false);
    }

    private static void checkRetry(File file, boolean replicated) throws IOException {
        ChronicleMapBuilder<Integer, Integer> builder = ChronicleMap.of(Integer.class, Integer.class).entries(100);
        if (replicated)
            builder.replication((byte) 1);
        ChronicleMap<Integer, Integer> map = file == null ? builder.create() : builder.createPersistedTo(file);
        ChronicleHashResources resources = Jvm.getValue(map, "resources");
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        try {
            map.put(1, 2);
            long initial = map.offHeapMemoryUsed();
            assertTrue(initial > 0);
            VanillaChronicleMap<?, ?, ?> vanilla = (VanillaChronicleMap<?, ?, ?>) map;
            vanilla.addCloseable(completed::incrementAndGet);
            vanilla.addCloseable(() -> {
                if (attempts.incrementAndGet() == 1)
                    throw new IOException("transient close failure");
            });
            map.close();
            assertFalse(map.isOpen());
            assertThrows(IllegalStateException.class, () -> map.put(1, 3));
            assertEquals(1, attempts.get());
            long pendingBytes = resources.totalMemory();
            map.close();
            assertEquals(2, attempts.get());
            assertEquals(initial, pendingBytes);
            assertEquals(1, completed.get());
            assertEquals(0, resources.totalMemory());
            assertNull(Jvm.getValue(resources, "memoryResources"));
            map.close();
            assertEquals(2, attempts.get());
            if (file != null) {
                try (ChronicleMap<Integer, Integer> reopened = builder.createPersistedTo(file)) {
                    assertEquals(Integer.valueOf(2), reopened.get(1));
                }
                Files.delete(file.toPath());
            }
        } finally {
            // An unfixed build may leave native memory held after the assertion fails.
            map.close();
            resources.releaseManually();
        }
    }
}
