/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class CreatePersistedToMissingParentTest {

    @TempDir
    File tempDir;

    @Test
    void missingParentDirectoryIsNamedInTheException() throws IOException {
        File file = new File(new File(tempDir, "no-such-dir"), "map.dat");
        String expectedPath = file.getCanonicalPath();

        IOException e = assertThrows(IOException.class, () ->
                ChronicleMapBuilder.of(Long.class, Long.class)
                        .entries(10)
                        .createPersistedTo(file));

        assertNotNull(e.getMessage());
        assertTrue(e.getMessage().contains(expectedPath),
                "message should name " + expectedPath + " but was: " + e.getMessage());
        assertNotNull(e.getCause(), "original JDK exception should be kept as the cause");
        assertFalse(file.getParentFile().exists(), "parent directory must not be created");
    }

}
