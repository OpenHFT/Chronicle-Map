/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl.util;

import net.openhft.chronicle.hash.ChronicleFileLockException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
import static org.junit.jupiter.api.Assertions.*;

class RetryFileLockReleaseTest {
    @Test
    void failedFinalReleaseKeepsTheClaimForRetry(@TempDir Path directory) throws IOException {
        AtomicInteger attempts = new AtomicInteger();
        try (FileChannel channel = FileChannel.open(directory.resolve("lock"), CREATE, WRITE)) {
            FileLock lock = new FileLock(channel, 0, 1, false) {
                @Override
                public boolean isValid() {
                    return attempts.get() < 2;
                }

                @Override
                public void release() throws IOException {
                    if (attempts.incrementAndGet() == 1)
                        throw new IOException("first release failed");
                }
            };
            CanonicalRandomAccessFiles.FileLockReference ref = new CanonicalRandomAccessFiles.FileLockReference(lock);
            assertEquals(2, ref.reserve());
            assertEquals(1, ref.release());
            assertThrows(ChronicleFileLockException.class, ref::release);
            assertTrue(lock.isValid());
            assertEquals(0, ref.release());
            assertFalse(lock.isValid());
            assertEquals(2, attempts.get());
        }
    }
}
