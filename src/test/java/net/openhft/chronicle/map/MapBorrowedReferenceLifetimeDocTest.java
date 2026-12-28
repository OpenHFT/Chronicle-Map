/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.hash.ChronicleHashClosedException;
import net.openhft.chronicle.values.Values;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Characterises the documented closed-state and borrowed-reference lifetime contracts.
 */
class MapBorrowedReferenceLifetimeDocTest {

    @Test
    void closedMapThrowsClosedIllegalStateExceptionOnOperationsAndAllowsPassiveChecks() {
        ChronicleMap<Integer, Long> map = ChronicleMap.of(Integer.class, Long.class)
                .entries(8)
                .create();
        map.put(1, 42L);
        assertTrue(map.isOpen());
        assertFalse(map.isClosed());

        map.close();

        // Passive state checks and repeated close remain safe anytime.
        assertTrue(map.isClosed());
        assertFalse(map.isOpen());
        assertDoesNotThrow(map::close);

        // Operations requiring an open map throw ChronicleHashClosedException (a ClosedIllegalStateException).
        ClosedIllegalStateException getErr = assertThrows(ClosedIllegalStateException.class, () -> map.get(1));
        assertTrue(getErr instanceof ChronicleHashClosedException);
        assertThrows(ClosedIllegalStateException.class, map::size);
        assertThrows(ClosedIllegalStateException.class, map::longSize);
        assertThrows(ClosedIllegalStateException.class, () -> map.queryContext(1));
    }

    @Test
    void queryContextAllowsCopyingEntryValueWithinProducingContext() {
        try (ChronicleMap<Integer, String> map = ChronicleMap.of(Integer.class, String.class)
                .averageValueSize(16)
                .entries(8)
                .create()) {
            map.put(1, "alpha");
            String copied;
            try (ExternalMapQueryContext<Integer, String, ?> ctx = map.queryContext(1)) {
                ctx.readLock().lock();
                MapEntry<Integer, String> entry = ctx.entry();
                assertNotNull(entry);
                copied = entry.value().get();
            }
            assertEquals("alpha", copied);
        }
    }

    @Test
    void acquireContextHoldsBorrowedNativeReferenceValidWithinContext() {
        try (ChronicleMap<Integer, LongValue> map = ChronicleMap.of(Integer.class, LongValue.class)
                .entries(8)
                .create()) {
            LongValue using = Values.newNativeReference(LongValue.class);
            long observed;
            try (Closeable ctx = map.acquireContext(7, using)) {
                assertNotNull(ctx);
                using.addAtomicValue(10L);
                observed = using.getValue();
            }
            assertEquals(10L, observed);
            assertEquals(10L, map.get(7).getValue());
        }
    }
}
