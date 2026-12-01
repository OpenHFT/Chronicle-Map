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
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_OUT)
@ResourceLock(Resources.SYSTEM_ERR)
class MapDiagnosticInputsTest {
    @TempDir
    Path directory;

    @Test
    void noArgumentsExplainsUsage() throws IOException {
        assertTrue(run(true).contains("Usage:"));
    }

    @Test
    void extraArgumentExplainsUsage() throws IOException {
        Path file = populatedMap();
        assertTrue(run(true, file.toString(), "extra").contains("Usage:"));
    }

    @Test
    void missingInputIsNamedAndLeftMissing() throws IOException {
        Path missing = directory.resolve("missing.dat");
        assertTrue(run(true, missing.toString()).contains(missing.toString()));
        assertFalse(Files.exists(missing));
    }

    @Test
    void emptyInputIsNamedAndLeftEmpty() throws IOException {
        Path empty = Files.createFile(directory.resolve("empty.dat"));
        assertTrue(run(true, empty.toString()).contains(empty.toString()));
        assertEquals(0L, Files.size(empty));
    }

    @Test
    void directoryIsNamedAsAnInvalidInput() throws IOException {
        assertTrue(run(true, directory.toString()).contains(directory.toString()));
        assertTrue(Files.isDirectory(directory));
    }

    @Test
    void validMapPrintsItsSegmentAndEntryCount() throws IOException {
        assertTrue(run(false, populatedMap().toString()).contains("segment 0 contains 1 entries"));
    }

    private Path populatedMap() throws IOException {
        Path file = directory.resolve("live.dat");
        try (ChronicleMap<Integer, Long> map = ChronicleMap.of(Integer.class, Long.class)
                .actualSegments(1).entries(8).createPersistedTo(file.toFile())) {
            map.put(1, 7L);
        }
        return file;
    }

    private static String run(boolean captureErrors, String... args) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream original = captureErrors ? System.err : System.out;
        try (PrintStream output = new PrintStream(bytes, true, "UTF-8")) {
            if (captureErrors)
                System.setErr(output);
            else
                System.setOut(output);
            MapDiagnostics.main(args);
        } finally {
            if (captureErrors)
                System.setErr(original);
            else
                System.setOut(original);
        }
        return bytes.toString("UTF-8");
    }
}
