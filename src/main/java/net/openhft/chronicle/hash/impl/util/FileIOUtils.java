/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl.util;

import net.openhft.chronicle.core.Jvm;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

/**
 * Shared-channel I/O helpers that serialize file growth with positional reads and writes.
 * On Windows Java 8, {@link RandomAccessFile#length()}, {@link RandomAccessFile#setLength(long)},
 * and positional {@link FileChannel} I/O share a native file pointer; use {@link FileChannel#size()}
 * and synchronize on the channel monitor. Cross-process allocation still requires the caller's locks.
 */
public final class FileIOUtils {

    private FileIOUtils() {
    }

    /**
     * Grows a file without racing positional I/O on its shared channel.
     *
     * @return whether the file was enlarged
     */
    public static boolean growFile(RandomAccessFile file, long minimumSize) throws IOException {
        FileChannel channel = file.getChannel();
        synchronized (channel) {
            if (channel.size() >= minimumSize)
                return false;
            file.setLength(minimumSize);
            return true;
        }
    }

    // Intentional exception to Sonar S2445: callers coordinate on the shared channel monitor.
    @SuppressWarnings("java:S2445")
    public static void readFully(FileChannel fileChannel, long filePosition, ByteBuffer buffer)
            throws IOException {
        synchronized (fileChannel) {
            int startBufferPosition = buffer.position();
            while (buffer.remaining() > 0 &&
                    buffer.position() < fileChannel.size()) {
                long position = filePosition + buffer.position() - startBufferPosition;
                try {
                    int bytesRead = fileChannel.read(buffer, position);
                    if (bytesRead == -1)
                        break;
                } catch (IOException e) {
                    Jvm.warn().on(FileIOUtils.class, "IOException in readFully: " +
                            "fileChannel: " + fileChannel +
                            ", position= " + position +
                            ", filePosition=" + filePosition +
                            ", buffer.position()=" + buffer.position() +
                            ", buffer.remaining()=" + buffer.remaining() +
                            ", startBufferPosition=" + startBufferPosition, e);
                    throw e;
                }
            }
        }
    }

    // Intentional exception to Sonar S2445: callers coordinate on the shared channel monitor.
    @SuppressWarnings("java:S2445")
    public static void writeFully(FileChannel fileChannel, long filePosition, ByteBuffer buffer)
            throws IOException {
        synchronized (fileChannel) {
            int startBufferPosition = buffer.position();
            while (buffer.remaining() > 0) {
                long position = filePosition + buffer.position() - startBufferPosition;
                try {
                    fileChannel.write(buffer, position);
                } catch (IOException ioe) {
                    Jvm.warn().on(FileIOUtils.class, "IOException in writeFully: " +
                            "fileChannel: " + fileChannel +
                            ", position= " + position +
                            ", filePosition=" + filePosition +
                            ", buffer.position()=" + buffer.position() +
                            ", buffer.remaining()=" + buffer.remaining() +
                            ", startBufferPosition=" + startBufferPosition, ioe);
                    throw ioe;
                }
            }
        }
    }
}
