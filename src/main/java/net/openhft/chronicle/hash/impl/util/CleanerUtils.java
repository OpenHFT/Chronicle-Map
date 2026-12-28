/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl.util;

import net.openhft.chronicle.core.Jvm;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

public final class CleanerUtils {

    private static final Object JAVA9_CLEANER;
    private static final Method REGISTER_OR_CREATE_METHOD;
    private static final Method CLEAN_METHOD;

    static {
        try {
            if (Jvm.isJava9Plus()) {
                Class<?> cleanerClass = Class.forName("java.lang.ref.Cleaner");
                Class<?> cleanableClass = Class.forName("java.lang.ref.Cleaner$Cleanable");
                JAVA9_CLEANER = cleanerClass.getMethod("create").invoke(null);
                REGISTER_OR_CREATE_METHOD = cleanerClass.getMethod("register", Object.class, Runnable.class);
                CLEAN_METHOD = cleanableClass.getMethod("clean");
            } else {
                Class<?> cleanerClass = Class.forName("sun.misc.Cleaner");
                JAVA9_CLEANER = null;
                REGISTER_OR_CREATE_METHOD = cleanerClass.getDeclaredMethod("create", Object.class, Runnable.class);
                Jvm.setAccessible(REGISTER_OR_CREATE_METHOD);
                CLEAN_METHOD = cleanerClass.getDeclaredMethod("clean");
                Jvm.setAccessible(CLEAN_METHOD);
            }
        } catch (ClassNotFoundException | NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
            Jvm.error().on(CleanerUtils.class, "Unable to initialise CleanerUtils", e);
            throw new RuntimeException(e);
        }
    }

    private CleanerUtils() {
    }

    public static Cleaner createCleaner(Object ob, Runnable thunk) {
        try {
            Object cleanerInstance = REGISTER_OR_CREATE_METHOD.invoke(JAVA9_CLEANER, ob, thunk);
            return () -> doClean(cleanerInstance);
        } catch (IllegalAccessException | InvocationTargetException e) {
            Jvm.error().on(CleanerUtils.class, "Unable to create cleaner", e);
            throw new RuntimeException(e);
        }
    }

    private static void doClean(Object cleanerInstance) {
        try {
            CLEAN_METHOD.invoke(cleanerInstance);
        } catch (IllegalAccessException | InvocationTargetException e) {
            Jvm.warn().on(CleanerUtils.class, "Failed to clean buffer", e);
        }
    }
}
