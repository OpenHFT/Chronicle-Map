/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.serialization.impl;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class StopBitSizeRangeTest {
    private final StopBitSizeMarshaller sizes = StopBitSizeMarshaller.INSTANCE;

    @Test
    public void singletonLengthsMatchTheirEncoding() {
        assertEquals(5, sizes.minStoringLengthOfSizesInRange(4294967295L, 4294967295L));
        assertEquals(6, sizes.minStoringLengthOfSizesInRange(-4294967295L, -4294967295L));
        for (long n : new long[]{Long.MIN_VALUE, -4294967295L, -1, 0, 127, 128, 4294967295L, Long.MAX_VALUE}) {
            assertEquals(sizes.storingLength(n), sizes.minStoringLengthOfSizesInRange(n, n));
            assertEquals(sizes.storingLength(n), sizes.maxStoringLengthOfSizesInRange(n, n));
        }
    }

    @Test
    public void usesTheShortestEncodingInsideEachRange() {
        assertEquals(1, sizes.minStoringLengthOfSizesInRange(Long.MIN_VALUE, Long.MAX_VALUE - 1));
        for (long lo : new long[]{-200, -130, -2, 125, 4294967295L}) {
            int shortest = Integer.MAX_VALUE;
            for (long hi = lo; hi < lo + 8; hi++) {
                shortest = Math.min(shortest, sizes.storingLength(hi));
                assertEquals(shortest, sizes.minStoringLengthOfSizesInRange(lo, hi));
            }
        }
    }

    @Test
    public void requiresOrderedEndpoints() {
        assertThrows(IllegalArgumentException.class,
                () -> sizes.minStoringLengthOfSizesInRange(Long.MAX_VALUE, Long.MIN_VALUE));
    }
}
