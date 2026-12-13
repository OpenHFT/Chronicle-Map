/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.hash.Data;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReadOnlyMapEntryGuardTest {

    @Test
    void forEachReadOnlyEntryAndGuardRejectDirectMutations() {
        try (ChronicleMap<String, String> map = ChronicleMap.of(String.class, String.class)
                .entries(16)
                .averageKeySize(16)
                .averageValueSize(16)
                .create()) {
            map.put("alpha", "beta");

            AtomicReference<String> seenKey = new AtomicReference<>();
            AtomicReference<String> seenVal = new AtomicReference<>();
            map.forEachReadOnlyEntry(entry -> {
                seenKey.set(entry.key().get());
                seenVal.set(entry.value().get());
                assertThrows(UnsupportedOperationException.class, entry::doRemove);
                assertThrows(UnsupportedOperationException.class,
                        () -> entry.doReplaceValue(entry.context().wrapValueAsData("mutated")));
                assertThrows(UnsupportedOperationException.class, () -> entry.context().remove(entry));
                assertThrows(UnsupportedOperationException.class,
                        () -> entry.context().replaceValue(entry, entry.context().wrapValueAsData("mutated")));
            });
            assertEquals("alpha", seenKey.get());
            assertEquals("beta", seenVal.get());

            try (ExternalMapQueryContext<String, String, ?> ctx = map.queryContext("alpha")) {
                ctx.readLock().lock();
                MapEntry<String, String> delegate = ctx.entry();
                MapEntry<String, String> ro = new ReadOnlyMapEntryGuard<>(delegate);
                assertSame(delegate.context(), ro.context());
                assertEquals("alpha", ro.key().get());
                assertEquals("beta", ro.value().get());

                Data<String> replacement = ctx.wrapValueAsData("gamma");
                assertThrows(UnsupportedOperationException.class, () -> ro.doReplaceValue(replacement));
                assertThrows(UnsupportedOperationException.class, ro::doRemove);
            }
            assertEquals("beta", map.get("alpha"));
        }
    }
}
