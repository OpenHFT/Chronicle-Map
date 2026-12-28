/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.hash.impl.VanillaChronicleHash;
import net.openhft.chronicle.hash.impl.util.jna.PosixFallocate;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Java25DenyMapRegressionTest {

    @Test
    void inMemoryAndQueryContextOperationsWorkWithoutUnsafe() {
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .name("java25-deny-in-memory")
                .entries(256)
                .averageKeySize(24)
                .averageValueSize(48)
                .create()) {
            map.put("k1", "v1");
            assertEquals("v1", map.get("k1"));
            assertNull(map.putIfAbsent("k2", "v2"));
            assertEquals("v2", map.putIfAbsent("k2", "ignored"));

            try (ExternalMapQueryContext<String, String, ?> q = map.queryContext("k-ctx")) {
                q.writeLock().lock();
                assertNull(q.entry());
                q.insert(q.absentEntry(), q.wrapValueAsData("ctx-val-1"));
            }
            assertEquals("ctx-val-1", map.get("k-ctx"));

            try (ExternalMapQueryContext<String, String, ?> q = map.queryContext("k-ctx")) {
                q.writeLock().lock();
                MapEntry<String, String> entry = q.entry();
                assertEquals("ctx-val-1", entry.value().get());
                entry.doReplaceValue(q.wrapValueAsData("ctx-val-2"));
            }
            assertEquals("ctx-val-2", map.get("k-ctx"));

            try (ExternalMapQueryContext<String, String, ?> q = map.queryContext("k-ctx")) {
                q.writeLock().lock();
                q.entry().doRemove();
            }
            assertNull(map.get("k-ctx"));
            assertTrue(map.offHeapMemoryUsed() > 0L);
        }
    }

    @Test
    void persistedMapRoundTripMsyncAndDeleteOnClose() throws Exception {
        Path tempDir = Files.createTempDirectory("chmap-java25-deny-");
        File mapFile = tempDir.resolve("persisted.map").toFile();
        try {
            try (ChronicleMap<String, byte[]> map = ChronicleMap.of(String.class, byte[].class)
                    .name("java25-deny-persisted")
                    .entries(128)
                    .averageKeySize(24)
                    .averageValueSize(64)
                    .createPersistedTo(mapFile)) {
                for (int i = 0; i < 64; i++) {
                    map.put("key-" + i, ("payload-" + i).getBytes(StandardCharsets.UTF_8));
                }
                ((VanillaChronicleHash<?, ?, ?, ?>) map).msync();
            }

            try (ChronicleMap<String, byte[]> reopened = ChronicleMap.of(String.class, byte[].class)
                    .name("java25-deny-persisted")
                    .entries(128)
                    .averageKeySize(24)
                    .averageValueSize(64)
                    .createPersistedTo(mapFile)) {
                assertEquals(64, reopened.size());
                for (int i = 0; i < 64; i++) {
                    assertArrayEquals(("payload-" + i).getBytes(StandardCharsets.UTF_8), reopened.get("key-" + i));
                }
            }

            assertTrue(Files.deleteIfExists(mapFile.toPath()));
        } finally {
            Files.deleteIfExists(mapFile.toPath());
            Files.deleteIfExists(tempDir);
        }
    }

    @Test
    void posixFallocateSupportProbeDoesNotThrowUnderJava25Encapsulation() {
        // PosixFallocate.isSupported() cleanly reflects platform + FileDescriptor.fd accessibility.
        PosixFallocate.isSupported();
    }
}
