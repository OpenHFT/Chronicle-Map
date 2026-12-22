/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@ResourceLock(Resources.SYSTEM_OUT)
@ResourceLock(Resources.SYSTEM_ERR)
class MapDiagnosticInputsTest {
    @TempDir
    Path directory;

    @Test
    void noArgumentsExplainsUsageAndExitsOne() throws Exception {
        RunResult result = run(true);
        assertTrue(result.output.contains("Usage:"), "stderr was: " + result.output);
        assertEquals(1, result.exitCode);
    }

    @Test
    void extraArgumentExplainsUsageAndExitsOne() throws Exception {
        Path file = populatedMap();
        RunResult result = run(true, file.toString(), "extra");
        assertTrue(result.output.contains("Usage:"), "stderr was: " + result.output);
        assertEquals(1, result.exitCode);
    }

    @Test
    void missingInputIsNamedLeftMissingAndExitsOne() throws Exception {
        Path missing = directory.resolve("missing.dat");
        RunResult result = run(true, missing.toString());
        assertTrue(result.output.contains(missing.toString()), "stderr was: " + result.output);
        assertFalse(Files.exists(missing));
        assertEquals(1, result.exitCode);
    }

    @Test
    void emptyInputIsNamedLeftEmptyAndExitsOne() throws Exception {
        Path empty = Files.createFile(directory.resolve("empty.dat"));
        RunResult result = run(true, empty.toString());
        assertTrue(result.output.contains(empty.toString()), "stderr was: " + result.output);
        assertEquals(0L, Files.size(empty));
        assertEquals(1, result.exitCode);
    }

    @Test
    void directoryIsNamedAsInvalidInputAndExitsOne() throws Exception {
        RunResult result = run(true, directory.toString());
        assertTrue(result.output.contains(directory.toString()), "stderr was: " + result.output);
        assertTrue(Files.isDirectory(directory));
        assertEquals(1, result.exitCode);
    }

    @Test
    void unreadableInputIsNamedAndExitsOne() throws Exception {
        Path unreadable = populatedMap();
        assumeTrue(unreadable.toFile().setReadable(false, false) && !unreadable.toFile().canRead());
        try {
            RunResult result = run(true, unreadable.toString());
            assertTrue(result.output.contains(unreadable.toString()), "stderr was: " + result.output);
            assertEquals(1, result.exitCode);
        } finally {
            //noinspection ResultOfMethodCallIgnored
            unreadable.toFile().setReadable(true, false);
        }
    }

    @Test
    void validMapPrintsSegmentStatsAndExitsZero() throws Exception {
        RunResult result = run(false, populatedMap().toString());
        assertTrue(result.output.contains("segment 0 contains 1 entries"), "stdout was: " + result.output);
        assertEquals(0, result.exitCode);
    }

    private Path populatedMap() throws IOException {
        Path file = directory.resolve("live.dat");
        try (ChronicleMap<Integer, Long> map = ChronicleMap.of(Integer.class, Long.class)
                .actualSegments(1).entries(8).createPersistedTo(file.toFile())) {
            map.put(1, 7L);
        }
        return file;
    }

    private static RunResult run(boolean captureErrors, String... args) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream original = captureErrors ? System.err : System.out;
        AtomicInteger exitStatus = new AtomicInteger(0);
        Field exitHandlerField = findExitHandlerField();
        Object previousHandler = null;
        if (exitHandlerField != null) {
            previousHandler = exitHandlerField.get(null);
            exitHandlerField.set(null, (IntConsumer) exitStatus::set);
        }
        try (PrintStream output = new PrintStream(bytes, true, "UTF-8")) {
            if (captureErrors)
                System.setErr(output);
            else
                System.setOut(output);
            MapDiagnostics.main(args);
        } finally {
            if (exitHandlerField != null)
                exitHandlerField.set(null, previousHandler);
            if (captureErrors)
                System.setErr(original);
            else
                System.setOut(original);
        }
        return new RunResult(bytes.toString("UTF-8"), exitStatus.get());
    }

    private static Field findExitHandlerField() {
        try {
            Field f = MapDiagnostics.class.getDeclaredField("exitHandler");
            f.setAccessible(true);
            return f;
        } catch (NoSuchFieldException e) {
            return null;
        }
    }

    private static final class RunResult {
        final String output;
        final int exitCode;

        RunResult(String output, int exitCode) {
            this.output = output;
            this.exitCode = exitCode;
        }
    }
}
