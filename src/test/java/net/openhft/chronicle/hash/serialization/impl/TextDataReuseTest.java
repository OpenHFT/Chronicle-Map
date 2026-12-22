/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.serialization.impl;

import net.openhft.chronicle.hash.Data;
import net.openhft.chronicle.hash.serialization.DataAccess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class TextDataReuseTest {
    static Stream<DataAccess<? super StringBuilder>> textAccessors() {
        return Stream.of(new StringBuilderUtf8DataAccess(), new CharSequenceUtf8DataAccess());
    }

    @ParameterizedTest
    @MethodSource("textAccessors")
    void selfCopyKeepsTextAndIdentity(DataAccess<? super StringBuilder> access) {
        StringBuilder source = new StringBuilder("café");
        try {
            assertSame(source, access.getData(source).getUsing(source));
            assertEquals("café", source.toString());
        } finally {
            access.uninit();
        }
    }

    @ParameterizedTest
    @MethodSource("textAccessors")
    void distinctAndNullDestinationsCopyCurrentText(DataAccess<? super StringBuilder> access) {
        StringBuilder source = new StringBuilder("café");
        StringBuilder target = new StringBuilder("old text");
        try {
            Data<? super StringBuilder> data = access.getData(source);
            assertSame(target, data.getUsing(target));
            assertEquals("café", target.toString());
            Object allocated = data.getUsing(null);
            assertTrue(allocated instanceof StringBuilder);
            assertNotSame(source, allocated);
            assertEquals("café", allocated.toString());
        } finally {
            access.uninit();
        }
    }

    @Test
    void nonBuilderDestinationGetsAFreshBuilderEvenWhenItIsTheSource() {
        CharSequenceUtf8DataAccess access = new CharSequenceUtf8DataAccess();
        CharSequence source = new StringBuffer("café");
        try {
            CharSequence result = access.getData(source).getUsing(source);
            assertTrue(result instanceof StringBuilder);
            assertNotSame(source, result);
            assertEquals("café", result.toString());
            assertEquals("café", source.toString());
        } finally {
            access.uninit();
        }
    }
}
