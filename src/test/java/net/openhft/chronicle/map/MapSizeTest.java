/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MapSizeTest {

    @TempDir
    Path tempDir;

    @Test
    void rejectedConstantSizeKeysDoNotConsumeMapCapacityAcrossReopen() throws IOException {
        for (boolean rejectInvalidFirst : new boolean[]{false, true}) {
            File file = tempDir.resolve("map-" + rejectInvalidFirst + ".cm3").toFile();
            try (ChronicleMap<String, Long> map = ChronicleMap.of(String.class, Long.class)
                    .constantKeySizeBySample("ORDER-0001")
                    .entries(100)
                    .createPersistedTo(file)) {
                if (rejectInvalidFirst) {
                    int rejected = 0;
                    for (int i = 0; i < 300; i++) {
                        final long value = i;
                        assertThrows(IllegalArgumentException.class, () -> map.put("ORDER-1", value));
                        rejected++;
                    }
                    assertEquals(300, rejected);
                }
                assertEquals(0, map.size());
            }

            try (ChronicleMap<String, Long> map = ChronicleMap.of(String.class, Long.class)
                    .constantKeySizeBySample("ORDER-0001")
                    .entries(100)
                    .createPersistedTo(file)) {
                assertEquals(0, map.size());
                int ok = 0;
                for (int i = 0; i < 100; i++) {
                    map.put(String.format("ORDER-%04d", i), (long) i);
                    ok++;
                }
                assertEquals(100, ok);
                assertEquals(100, map.size());
                assertEquals(42L, map.get("ORDER-0042"));
            }
        }
    }
}
