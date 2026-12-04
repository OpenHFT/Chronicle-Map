/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;

import static org.junit.jupiter.api.Assertions.*;

class PersistedHeaderTypeTest {
    @TempDir File directory;

    private File stored() throws Exception {
        File file = new File(directory, "types.map");
        try (ChronicleMap<Integer, String> map = ChronicleMap.of(Integer.class, String.class)
                .averageValue("value").entries(10).createPersistedTo(file)) {
            map.put(1, "first");
        }
        return file;
    }

    @Test
    void mismatchedKey() throws Exception {
        checkMismatch(String.class, String.class, "key", String.class, Integer.class);
    }

    @Test
    void mismatchedValue() throws Exception {
        checkMismatch(Integer.class, Integer.class, "value", Integer.class, String.class);
    }

    private <K, V> void checkMismatch(Class<K> key, Class<V> value, String role,
                                      Class<?> requested, Class<?> stored) throws Exception {
        File file = stored();
        ChronicleMapBuilder<K, V> builder = ChronicleMap.of(key, value);
        if (Boolean.getBoolean("chronicle.map.checkPersistedTypes")) {
            byte[] before = Files.readAllBytes(file.toPath());
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> builder.createPersistedTo(file).close());
            assertTrue(error.getMessage().contains(role + " type " + requested.getTypeName()));
            assertTrue(error.getMessage().contains("Stored " + role + " type is " + stored.getTypeName()));
            assertArrayEquals(before, Files.readAllBytes(file.toPath()));
        } else {
            builder.createPersistedTo(file).close();
        }
        try (ChronicleMap<Integer, String> original = ChronicleMap.of(Integer.class, String.class).createPersistedTo(file)) {
            assertEquals("first", original.get(1));
        }
    }

    @Test
    void acceptsWiderRequestedTypes() throws Exception {
        File file = stored();
        try (ChronicleMap<Number, CharSequence> map = ChronicleMap.of(Number.class, CharSequence.class).createPersistedTo(file)) {
            assertEquals("first", map.get(1).toString());
        }
    }
}
