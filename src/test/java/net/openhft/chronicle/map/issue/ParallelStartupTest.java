/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map.issue;

import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.map.ChronicleMap;
import net.openhft.chronicle.map.ChronicleMapBuilder;
import org.junit.jupiter.api.RepeatedTest;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

class ParallelStartupTest {

    private static final int WORKERS = 16;

    @RepeatedTest(5)
    void test() throws IOException {
        final File file = IOTools.createTempFile("issue342");
        final long started = System.nanoTime();
        final AtomicInteger threadIds = new AtomicInteger();
        final ExecutorService executor = Executors.newFixedThreadPool(WORKERS, r -> {
            Thread thread = new Thread(r, workerName(threadIds.getAndIncrement()));
            // A stuck worker must not keep the test JVM alive after the diagnostic deadline.
            thread.setDaemon(true);
            return thread;
        });
        final AtomicInteger successes = new AtomicInteger();
        final AtomicReferenceArray<Throwable> failures = new AtomicReferenceArray<>(WORKERS);

        boolean interrupted = false;
        boolean terminated = false;
        boolean cleanedUp = true;
        InterruptedException cleanupInterrupted = null;
        try {
            for (int i = 0; i < WORKERS; i++) {
                final int id = i;
                executor.submit(() -> {
                    try (ChronicleMap<Integer, CharSequence> map = ChronicleMapBuilder
                            .of(Integer.class, CharSequence.class)
                            .entries(100)
                            .averageValueSize(100)
                            .createPersistedTo(file)) {
                        map.put(id, workerName(id));
                    } catch (Throwable failure) {
                        failures.set(id, failure);
                        return;
                    }
                    successes.incrementAndGet();
                });
            }
            executor.shutdown();
            try {
                terminated = executor.awaitTermination(90, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        } finally {
            if (!terminated) {
                executor.shutdownNow();
                try {
                    cleanedUp = executor.awaitTermination(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    cleanupInterrupted = e;
                    cleanedUp = false;
                    interrupted = true;
                }
            }
            if (interrupted)
                Thread.currentThread().interrupt();
        }

        if (interrupted || !terminated || successes.get() != WORKERS) {
            StringBuilder detail = new StringBuilder("Parallel startup failed: expected ")
                    .append(WORKERS).append(" successful workers, completed=").append(successes.get())
                    .append(", elapsedMs=").append(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
                    .append(", interrupted=").append(interrupted)
                    .append(", terminated=").append(terminated)
                    .append(", cleanedUp=").append(cleanedUp)
                    .append("\nfile=").append(file.getAbsolutePath())
                    .append(", exists=").append(file.exists()).append(", length=").append(file.length())
                    .append("\njava=").append(System.getProperty("java.runtime.version"))
                    .append(", os=").append(System.getProperty("os.name"));
            AssertionError error = new AssertionError(detail.toString());
            if (cleanupInterrupted != null)
                error.addSuppressed(cleanupInterrupted);
            for (int i = 0; i < WORKERS; i++) {
                Throwable failure = failures.get(i);
                if (failure != null)
                    error.addSuppressed(failure);
            }
            fail(error.getMessage(), error);
        }

        try (ChronicleMap<Integer, CharSequence> reopened = ChronicleMapBuilder
                .of(Integer.class, CharSequence.class)
                .entries(100)
                .averageValueSize(100)
                .createPersistedTo(file)) {
            assertEquals(WORKERS, reopened.size(), "All workers' entries must survive reopening");
            for (int i = 0; i < WORKERS; i++)
                assertEquals(workerName(i), reopened.get(i).toString(), "Persisted entry " + i);
        }
    }

    private static String workerName(int id) {
        return "parallel-startup-" + id;
    }
}
