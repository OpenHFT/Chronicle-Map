/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.set.ChronicleSet;
import net.openhft.chronicle.set.ChronicleSetBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code nonTieredSegmentsPercentile} must accept values in (0.5, 1.0), both bounds excluded,
 * and reject everything else in the setter.
 */
class NonTieredSegmentsPercentileTest {

    @ParameterizedTest
    @ValueSource(doubles = {0.5000001, 0.6, 0.75, 0.9, 0.99, 0.99999})
    void acceptsValuesInsideTheOpenRange(double percentile) {
        ChronicleMapBuilder<Long, Long> builder = ChronicleMapBuilder.of(Long.class, Long.class)
                .entries(1000);
        assertSame(builder, builder.nonTieredSegmentsPercentile(percentile));
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.5, 1.0, 0.49, 0.1, 0.0, -3.0, 1.5,
            Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY})
    void rejectsValuesOutsideTheOpenRange(double percentile) {
        ChronicleMapBuilder<Long, Long> builder = ChronicleMapBuilder.of(Long.class, Long.class)
                .entries(1000);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> builder.nonTieredSegmentsPercentile(percentile));
        assertTrue(e.getMessage().contains("(0.5, 1.0)"), e.getMessage());
    }

    @Test
    void mapCanBeCreatedAndUsedWithACustomPercentile() {
        try (ChronicleMap<Long, Long> map = ChronicleMapBuilder.of(Long.class, Long.class)
                .entries(1000)
                .actualSegments(4)
                .nonTieredSegmentsPercentile(0.9)
                .create()) {
            for (long i = 0; i < 1000; i++) {
                map.put(i, i * 2);
            }
            assertEquals(1000, map.size());
            assertEquals(Long.valueOf(42), map.get(21L));
        }
    }

    @Test
    void sizesANewMapFromThePercentileWithoutPinningSegments() {
        try (ChronicleMap<Long, Long> map = ChronicleMapBuilder.of(Long.class, Long.class)
                .entries(256)
                .nonTieredSegmentsPercentile(0.51)
                .create()) {
            map.put(21L, 42L);
            assertEquals(Long.valueOf(42L), map.get(21L));
        }
    }

    @Test
    void setBuilderAcceptsValidAndRejectsInvalidPercentile() {
        ChronicleSetBuilder<Long> builder = ChronicleSet.of(Long.class).entries(1000);
        assertSame(builder, builder.nonTieredSegmentsPercentile(0.99));
        assertThrows(IllegalArgumentException.class, () -> builder.nonTieredSegmentsPercentile(0.1));
    }
}
