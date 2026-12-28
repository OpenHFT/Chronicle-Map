/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.hash.ReplicatedHashSegmentContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * An update which needs a new segment tier can be refused with an {@link IllegalStateException}.
 * The refused update must leave the existing entry, and the space it takes, as they were.
 */
class RefusedRelocationTest {

    private static final String LONG_SUFFIX = new String(new char[120]).replace('\0', 'h');

    private static final String TOO_LARGE = new String(new char[100_000]).replace('\0', 't');

    private static ChronicleMap<Integer, String> createMap(boolean replicated, double maxBloatFactor) {
        ChronicleMapBuilder<Integer, String> builder = ChronicleMap
                .of(Integer.class, String.class)
                .entries(20)
                .averageValue(value(0))
                .maxBloatFactor(maxBloatFactor)
                .actualSegments(1);
        if (replicated)
            builder.replication((byte) 1);
        return builder.create();
    }

    private static String value(int key) {
        return "balance=" + (1_000_000 + key);
    }

    private static Map<Integer, String> fill(ChronicleMap<Integer, String> map) {
        Map<Integer, String> expected = new TreeMap<>();
        for (int key = 0; ; key++) {
            try {
                map.put(key, value(key));
            } catch (IllegalStateException full) {
                return expected;
            }
            expected.put(key, value(key));
        }
    }

    private static void putMore(ChronicleMap<Integer, String> map, Map<Integer, String> expected) {
        for (int key = 1_000; key < 1_040; key++) {
            try {
                map.put(key, value(key));
            } catch (IllegalStateException full) {
                continue;
            }
            expected.put(key, value(key));
        }
    }

    private static void assertContent(Map<Integer, String> expected, ChronicleMap<Integer, String> map) {
        for (Map.Entry<Integer, String> e : expected.entrySet())
            assertEquals(e.getValue(), map.get(e.getKey()), "key " + e.getKey());
        assertEquals(expected.size(), map.size());
        Set<Integer> visited = new HashSet<>();
        map.forEach((key, value) -> assertTrue(visited.add(key), "visited twice: " + key));
        assertEquals(expected.keySet(), visited);
        ((VanillaChronicleMap<?, ?, ?>) map).verifyTierCountersAreaData();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void refusedPutKeepsTheOldEntry(boolean replicated) {
        try (ChronicleMap<Integer, String> map = createMap(replicated, 1)) {
            Map<Integer, String> expected = fill(map);
            int refused = 0;
            for (Map.Entry<Integer, String> e : expected.entrySet()) {
                String longer = e.getValue() + LONG_SUFFIX;
                try {
                    map.put(e.getKey(), longer);
                    e.setValue(longer);
                } catch (IllegalStateException full) {
                    refused++;
                }
            }
            assertNotEquals(0, refused);
            putMore(map, expected);
            assertContent(expected, map);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void refusedReplaceDuringIterationKeepsTheOldEntry(boolean replicated) {
        try (ChronicleMap<Integer, String> map = createMap(replicated, 1)) {
            Map<Integer, String> expected = fill(map);
            for (int i = 0; i < 5; i++) {
                assertThrows(IllegalStateException.class, () -> map.forEachEntry(e ->
                        e.doReplaceValue(e.context().wrapValueAsData(e.value().get() + LONG_SUFFIX))));
                // entries visited before the refused one may have been replaced
                for (Map.Entry<Integer, String> e : expected.entrySet()) {
                    String longer = e.getValue() + LONG_SUFFIX;
                    if (longer.equals(map.get(e.getKey())))
                        e.setValue(longer);
                }
            }
            putMore(map, expected);
            assertContent(expected, map);
        }
    }

    /**
     * A replicated map keeps removed entries for a while. Putting such a key again reuses the entry.
     */
    @Test
    void refusedPutOfARemovedKeyKeepsTheSize() {
        try (ChronicleMap<Integer, String> map = createMap(true, 1)) {
            Map<Integer, String> expected = fill(map);
            int refused = 0;
            for (int key = 0; key < 10; key++) {
                map.remove(key);
                String longer = value(key) + LONG_SUFFIX;
                try {
                    map.put(key, longer);
                    expected.put(key, longer);
                } catch (IllegalStateException full) {
                    expected.remove(key);
                    refused++;
                }
            }
            assertNotEquals(0, refused);
            assertContent(expected, map);
        }
    }

    /**
     * A value over the maximum entry size is refused with a different exception.
     */
    @Test
    void tooLargePutOfARemovedKeyKeepsTheSize() {
        try (ChronicleMap<Integer, String> map = createMap(true, 1)) {
            Map<Integer, String> expected = fill(map);
            for (int key = 0; key < 5; key++) {
                map.remove(key);
                expected.remove(key);
                int removed = key;
                assertThrows(IllegalArgumentException.class, () -> map.put(removed, TOO_LARGE));
            }
            assertContent(expected, map);
        }
    }

    @Test
    void tooLargeInsertDuringIterationKeepsTheSize() {
        try (ChronicleMap<Integer, String> map = createMap(true, 1)) {
            Map<Integer, String> expected = fill(map);
            map.remove(3);
            expected.remove(3);
            int[] refused = {0};
            try (MapSegmentContext<Integer, String, ?> context = map.segmentContext(0)) {
                ((ReplicatedHashSegmentContext<?, ?>) context).forEachSegmentReplicableEntryWhile(e -> {
                    if (!(e instanceof MapAbsentEntry))
                        return true;
                    MapAbsentEntry<Integer, String> absent = Jvm.uncheckedCast(e);
                    assertThrows(IllegalArgumentException.class,
                            () -> absent.doInsert(absent.context().wrapValueAsData(TOO_LARGE)));
                    refused[0]++;
                    return false;
                });
            }
            assertEquals(1, refused[0]);
            assertContent(expected, map);
        }
    }

    /**
     * Relocation to another tier still frees the old chunks: the same space is used by later entries.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relocationToAnotherTierFreesTheOldChunks(boolean replicated) {
        try (ChronicleMap<Integer, String> map = createMap(replicated, 10)) {
            Map<Integer, String> expected = new TreeMap<>();
            for (int key = 0; key < 100; key++) {
                map.put(key, value(key));
                expected.put(key, value(key));
            }
            for (int i = 0; i < 200; i++) {
                for (Map.Entry<Integer, String> e : expected.entrySet()) {
                    String next = value(e.getKey()) + (i % 2 == 0 ? LONG_SUFFIX : "");
                    map.put(e.getKey(), next);
                    e.setValue(next);
                }
            }
            assertContent(expected, map);
        }
    }
}
