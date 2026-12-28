/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl.util.jna;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.OS;
import net.openhft.posix.PosixAPI;

import java.io.FileDescriptor;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicBoolean;

public final class PosixFallocate {

    private static final Field FD_FIELD = resolveFdField();
    private static final AtomicBoolean LOGGED_FD_UNAVAILABLE = new AtomicBoolean();

    private PosixFallocate() {
    }

    private static Field resolveFdField() {
        try {
            Field field = FileDescriptor.class.getDeclaredField("fd");
            Jvm.setAccessible(field);
            return field;
        } catch (Exception ignored) {
            return null;
        }
    }

    public static boolean isSupported() {
        return OS.isLinux() && FD_FIELD != null;
    }

    public static void fallocate(FileDescriptor descriptor, long offset, long length) throws IOException {
        int fd = getNativeFileDescriptor(descriptor);
        if (fd != -1) {
            int ret = PosixAPI.posix().fallocate(fd, 0, offset, length);
            if (ret != 0) {
                throw new IOException("posix_fallocate() returned " + ret);
            }
        }
    }

    private static int getNativeFileDescriptor(FileDescriptor descriptor) throws IOException {
        if (FD_FIELD == null) {
            if (LOGGED_FD_UNAVAILABLE.compareAndSet(false, true)) {
                Jvm.debug().on(PosixFallocate.class,
                        "FileDescriptor.fd is encapsulated (no --add-opens=java.base/java.io); skipping posix_fallocate hint");
            }
            return -1;
        }
        try {
            return FD_FIELD.getInt(descriptor);
        } catch (IllegalAccessException e) {
            if (LOGGED_FD_UNAVAILABLE.compareAndSet(false, true)) {
                Jvm.debug().on(PosixFallocate.class,
                        "FileDescriptor.fd is encapsulated (no --add-opens=java.base/java.io); skipping posix_fallocate hint");
            }
            return -1;
        } catch (final Exception e) {
            throw new IOException("unsupported FileDescriptor implementation", e);
        }
    }
}
