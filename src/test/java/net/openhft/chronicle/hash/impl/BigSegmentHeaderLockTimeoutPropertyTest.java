/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.onoes.ExceptionKey;
import net.openhft.chronicle.core.onoes.LogLevel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks how the static initialiser of {@link BigSegmentHeader} reads
 * {@code net.openhft.chronicle.map.lockTimeoutSeconds}. Each case loads a fresh copy of the class
 * in its own class loader, so the property is read again.
 */
public class BigSegmentHeaderLockTimeoutPropertyTest {
    private static final String PROPERTY = "net.openhft.chronicle.map.lockTimeoutSeconds";
    private static final String CLASS_NAME = BigSegmentHeader.class.getName();

    private final String oldTimeout = System.getProperty(PROPERTY);

    @AfterEach
    public void tearDown() {
        if (oldTimeout == null)
            System.clearProperty(PROPERTY);
        else
            System.setProperty(PROPERTY, oldTimeout);
        Jvm.resetExceptionHandlers();
    }

    @Test
    public void unsetUsesDefaultWithoutWarning() throws Exception {
        System.clearProperty(PROPERTY);
        Map<ExceptionKey, Integer> exceptions = Jvm.recordExceptions();
        assertEquals(60, loadTimeout());
        assertEquals(0, warningsMentioningProperty(exceptions));
    }

    @Test
    public void validValueIsUsedWithoutWarning() throws Exception {
        System.setProperty(PROPERTY, "2");
        Map<ExceptionKey, Integer> exceptions = Jvm.recordExceptions();
        assertEquals(2, loadTimeout());
        assertEquals(0, warningsMentioningProperty(exceptions));
    }

    @Test
    public void malformedValueWarnsAndUsesDefault() throws Exception {
        checkMalformed("60s");
    }

    @Test
    public void emptyValueWarnsAndUsesDefault() throws Exception {
        checkMalformed("");
    }

    @Test
    public void paddedValueWarnsAndUsesDefault() throws Exception {
        checkMalformed(" 30");
    }

    @Test
    public void overflowingValueWarnsAndUsesDefault() throws Exception {
        checkMalformed("99999999999");
    }

    private static void checkMalformed(String value) throws Exception {
        System.setProperty(PROPERTY, value);
        Map<ExceptionKey, Integer> exceptions = Jvm.recordExceptions();
        assertEquals(60, loadTimeout());
        assertEquals(1, warningsMentioningProperty(exceptions), "a malformed value should be reported: " + exceptions);
    }

    @Test
    public void zeroIsPreservedWithoutWarning() throws Exception {
        System.setProperty(PROPERTY, "0");
        Map<ExceptionKey, Integer> exceptions = Jvm.recordExceptions();
        assertEquals(0, loadTimeout());
        assertEquals(0, warningsMentioningProperty(exceptions));
    }

    @Test
    public void negativeIsPreservedWithoutWarning() throws Exception {
        System.setProperty(PROPERTY, "-1");
        Map<ExceptionKey, Integer> exceptions = Jvm.recordExceptions();
        assertEquals(-1, loadTimeout());
        assertEquals(0, warningsMentioningProperty(exceptions));
    }

    private static int warningsMentioningProperty(Map<ExceptionKey, Integer> exceptions) {
        int count = 0;
        for (Map.Entry<ExceptionKey, Integer> entry : exceptions.entrySet()) {
            ExceptionKey key = entry.getKey();
            if (key.level() == LogLevel.WARN
                    && key.message() != null && key.message().contains(PROPERTY))
                count += entry.getValue();
        }
        return count;
    }

    private static int loadTimeout() throws Exception {
        ClassLoader loader = new IsolatingClassLoader(BigSegmentHeaderLockTimeoutPropertyTest.class.getClassLoader());
        Class<?> c = Class.forName(CLASS_NAME, true, loader);
        assertTrue(c != BigSegmentHeader.class, "the class must be loaded afresh");
        return c.getField("LOCK_TIMEOUT_SECONDS").getInt(null);
    }

    /**
     * Defines {@link BigSegmentHeader} itself again and delegates every other class to the parent.
     */
    private static final class IsolatingClassLoader extends ClassLoader {
        IsolatingClassLoader(ClassLoader parent) {
            super(parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!CLASS_NAME.equals(name))
                return super.loadClass(name, resolve);
            synchronized (getClassLoadingLock(name)) {
                Class<?> c = findLoadedClass(name);
                if (c == null) {
                    byte[] bytes = readClass(name);
                    c = defineClass(name, bytes, 0, bytes.length);
                }
                if (resolve)
                    resolveClass(c);
                return c;
            }
        }

        private byte[] readClass(String name) throws ClassNotFoundException {
            String resource = name.replace('.', '/') + ".class";
            try (InputStream in = getParent().getResourceAsStream(resource)) {
                if (in == null)
                    throw new ClassNotFoundException(name);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buffer = new byte[4096];
                for (int n; (n = in.read(buffer)) > 0; )
                    out.write(buffer, 0, n);
                return out.toByteArray();
            } catch (IOException e) {
                throw new ClassNotFoundException(name, e);
            }
        }
    }
}
