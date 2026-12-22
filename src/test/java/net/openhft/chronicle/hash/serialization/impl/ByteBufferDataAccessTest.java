/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.serialization.impl;

import net.openhft.chronicle.hash.Data;
import org.junit.jupiter.api.Test;

import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.*;

class ByteBufferDataAccessTest {

    @Test
    void getUsingTest() {
        ByteBufferDataAccess bbDataAccess = new ByteBufferDataAccess();
        ByteBuffer bb1 = ByteBuffer.allocate(10);
        for (int i = 0; i < 10; i++) {
            bb1.put((byte) i);
        }
        Buffer bb1View = bb1;
        bb1View.position(3);
        bb1View.limit(5);
        Data<ByteBuffer> data1 = bbDataAccess.getData(bb1);
        ByteBuffer bb2 = ByteBuffer.allocate(2);
        data1.getUsing(bb2);
        assertEquals(3, bb2.get(0));
        assertEquals(4, bb2.get(1));
    }

    @Test
    void shouldKeepOriginalOrder() {
        ByteBufferDataAccess da = new ByteBufferDataAccess();
        ByteBuffer bb = ByteBuffer.allocateDirect(Long.BYTES);
        ByteOrder originalOrder = bb.order();

        bb.putLong(1L);
        Data<ByteBuffer> data = da.getData(bb);

        assertSame(originalOrder, data.get().order());
        assertEquals(1L, data.get().getLong(0));
    }

    @Test
    void sameHeapBufferKeepsItsReadableWindow() {
        assertSourceWindow(ByteBuffer.allocate(9));
    }

    @Test
    void sameDirectBufferKeepsItsReadableWindow() {
        assertSourceWindow(ByteBuffer.allocateDirect(9));
    }

    private static void assertSourceWindow(ByteBuffer backing) {
        for (int i = 0; i < backing.capacity(); i++)
            backing.put(i, (byte) (10 + i));
        ((Buffer) backing).position(1);
        ByteBuffer source = backing.slice().order(ByteOrder.LITTLE_ENDIAN);
        Buffer window = source;
        window.position(2);
        window.mark();
        window.limit(5);
        ByteBufferDataAccess access = new ByteBufferDataAccess();
        try {
            Data<ByteBuffer> data = access.getData(source);
            assertSame(source, data.getUsing(source));
            assertEquals(2, source.position());
            assertEquals(5, source.limit());
            assertSame(ByteOrder.LITTLE_ENDIAN, source.order());
            assertEquals(13, source.get(2));
            assertEquals(15, source.get(4));
            assertEquals(3, data.size());
            window.reset();
            assertEquals(2, source.position());
        } finally {
            access.uninit();
        }
    }
}
