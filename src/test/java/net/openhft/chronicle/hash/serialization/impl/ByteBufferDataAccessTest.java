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
    void cleanupBeforeFirstBindingAllowsALaterBinding() {
        ByteBufferDataAccess access = new ByteBufferDataAccess();
        access.uninit();
        try {
            assertEquals(19, access.getData(ByteBuffer.wrap(new byte[]{19})).get().get(0));
        } finally {
            access.uninit();
        }
    }

    @Test
    void repeatedCleanupAllowsReuseWithADifferentBuffer() {
        ByteBufferDataAccess access = new ByteBufferDataAccess();
        ByteBuffer direct = ByteBuffer.allocateDirect(3).order(ByteOrder.LITTLE_ENDIAN);
        direct.put(1, (byte) 17);
        ((Buffer) direct).position(1);
        try {
            Data<ByteBuffer> first = access.getData(direct);
            assertEquals(17, first.bytes().readByte(first.offset()));
            assertSame(ByteOrder.LITTLE_ENDIAN, direct.order());
            assertEquals(1, direct.position());
        } finally {
            access.uninit();
        }
        access.uninit();
        try {
            Data<ByteBuffer> next = access.getData(ByteBuffer.wrap(new byte[]{29}));
            assertEquals(29, next.bytes().readByte(next.offset()));
        } finally {
            access.uninit();
        }
    }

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
}
