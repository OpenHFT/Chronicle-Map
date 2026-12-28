/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl.util.math;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PoissonDistributionNanTest {

    @Test
    void rejectsNaNAndOutOfBoundsProbabilities() {
        assertThrows(IllegalArgumentException.class,
                () -> PoissonDistribution.inverseCumulativeProbability(4.0, Double.NaN));
        assertThrows(IllegalArgumentException.class,
                () -> PoissonDistribution.inverseCumulativeProbability(4.0, -0.01));
        assertThrows(IllegalArgumentException.class,
                () -> PoissonDistribution.inverseCumulativeProbability(4.0, 1.01));
        assertEquals(4, PoissonDistribution.inverseCumulativeProbability(4.0, 0.5));
    }
}
