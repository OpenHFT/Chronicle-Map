/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.set.ChronicleSetBuilder;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Pins the behaviour documented in the {@link net.openhft.chronicle.hash.ChronicleHashBuilder}
 * Javadoc of {@code entries(long)}, {@code minSegments(int)}, {@code actualSegments(int)} and
 * {@code maxChunksPerEntry(int)}.
 */
class ChronicleHashBuilderDocContractTest {

    private static final int MAX_SEGMENTS = 1 << 30;

    @Test
    void manualMapSizingCanOmitTheTargetEntryCount() {
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .actualSegments(1).entriesPerSegment(16).actualChunkSize(64)
                .actualChunksPerSegmentTier(32).create()) {
            map.put("desk", "London");
            assertEquals("London", map.get("desk"));
        }
    }

    @Test
    void automaticSizingRequiresAnEntryCount() {
        ChronicleMapBuilder<Long, Long> builder = ChronicleMap.of(Long.class, Long.class);
        IllegalStateException e = assertThrows(IllegalStateException.class, builder::create);
        assertTrue(e.getMessage().contains("entries() must be configured"), e.getMessage());
    }

    @Test
    void entriesSetExplicitlyCreates() {
        try (ChronicleMap<Long, Long> map = ChronicleMap.of(Long.class, Long.class)
                .entries(1L << 10)
                .create()) {
            assertEquals(0, map.size());
        }
    }

    @Test
    void minSegmentsBounds() {
        ChronicleMapBuilder<Long, Long> builder = ChronicleMap.of(Long.class, Long.class);
        assertThrows(IllegalArgumentException.class, () -> builder.minSegments(0));
        assertThrows(IllegalArgumentException.class, () -> builder.minSegments(-1));
        assertThrows(IllegalArgumentException.class, () -> builder.minSegments(MAX_SEGMENTS + 1));
        assertSame(builder, builder.minSegments(1));
        assertSame(builder, builder.minSegments(MAX_SEGMENTS));
    }

    @Test
    void actualSegmentsBounds() {
        ChronicleMapBuilder<Long, Long> builder = ChronicleMap.of(Long.class, Long.class);
        assertThrows(IllegalArgumentException.class, () -> builder.actualSegments(0));
        assertThrows(IllegalArgumentException.class, () -> builder.actualSegments(-1));
        assertThrows(IllegalArgumentException.class, () -> builder.actualSegments(MAX_SEGMENTS + 1));
        assertThrows(IllegalArgumentException.class, () -> builder.actualSegments(Integer.MAX_VALUE));
        assertSame(builder, builder.actualSegments(1));
        assertSame(builder, builder.actualSegments(MAX_SEGMENTS));
    }

    @Test
    void setBuilderSegmentsBounds() {
        ChronicleSetBuilder<CharSequence> builder = ChronicleSetBuilder.of(CharSequence.class);
        assertThrows(IllegalArgumentException.class, () -> builder.minSegments(0));
        assertThrows(IllegalArgumentException.class, () -> builder.actualSegments(MAX_SEGMENTS + 1));
    }

    @Test
    void maxChunksPerEntryLowerBoundOnly() {
        ChronicleMapBuilder<String, String> builder = ChronicleMap.of(String.class, String.class);
        assertThrows(IllegalArgumentException.class, () -> builder.maxChunksPerEntry(0));
        assertThrows(IllegalArgumentException.class, () -> builder.maxChunksPerEntry(-1));
        // there is no upper bound
        assertSame(builder, builder.maxChunksPerEntry(65));
        assertSame(builder, builder.maxChunksPerEntry(1000));
        assertSame(builder, builder.maxChunksPerEntry(Integer.MAX_VALUE));
    }

    @Test
    void maxChunksPerEntryRejectedForConstantSizes() {
        ChronicleMapBuilder<Long, Long> builder = ChronicleMap.of(Long.class, Long.class);
        assertThrows(IllegalStateException.class, () -> builder.maxChunksPerEntry(2));
    }

    @Test
    void oversizedEntryThrowsIllegalArgumentException() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 500; i++)
            sb.append('x');
        String large = sb.toString();
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .entries(100)
                .averageKeySize(8)
                .averageValueSize(16)
                .maxChunksPerEntry(2)
                .create()) {
            IllegalArgumentException e =
                    assertThrows(IllegalArgumentException.class, () -> map.put("k", large));
            assertTrue(e.getMessage().contains("Entry is too large"), e.getMessage());

            map.put("k", "v");
            IllegalArgumentException e2 =
                    assertThrows(IllegalArgumentException.class, () -> map.put("k", large));
            assertTrue(e2.getMessage().contains("too large"), e2.getMessage());
            assertEquals("v", map.get("k"));
        }
    }
}
