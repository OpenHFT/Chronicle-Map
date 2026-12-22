/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class IteratorOwnershipMessageTest {
    @Test
    void foreignFirstAccessNamesTheCreatingThreadRequirement() throws Exception {
        try (ChronicleMap<Integer, Integer> map = ChronicleMap.of(Integer.class, Integer.class)
                .entries(4).create()) {
            map.put(1, 2);
            Iterator<Integer> iterator = map.keySet().iterator();
            FutureTask<Boolean> access = new FutureTask<>(iterator::hasNext);
            Thread worker = new Thread(access);
            worker.setDaemon(true);
            worker.start();
            ExecutionException error = assertThrows(ExecutionException.class,
                    () -> access.get(10, TimeUnit.SECONDS));
            assertTrue(error.getCause() instanceof IllegalStateException);
            assertTrue(error.getCause().getMessage().contains("thread that created it"));
            assertEquals(Integer.valueOf(1), iterator.next());
        }
    }
}
