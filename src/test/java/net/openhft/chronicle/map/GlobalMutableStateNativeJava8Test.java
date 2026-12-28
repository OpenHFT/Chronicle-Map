/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.BytesStore;
import net.openhft.chronicle.hash.VanillaGlobalMutableState$$Native;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class GlobalMutableStateNativeJava8Test {

    @Test
    void vanillaGlobalMutableStateBitPackedLayoutAndMarshallable() {
        BytesStore<?, ?> bs1 = BytesStore.wrap(new byte[64]);
        BytesStore<?, ?> bs2 = BytesStore.wrap(new byte[64]);
        VanillaGlobalMutableState$$Native s1 = new VanillaGlobalMutableState$$Native();
        VanillaGlobalMutableState$$Native s2 = new VanillaGlobalMutableState$$Native();
        s1.bytesStore(bs1, 8, 25);
        s2.bytesStore(bs2, 8, 25);

        s1.setAllocatedExtraTierBulks(12345);
        s1.setFirstFreeTierIndex(9876543210L);
        s1.setExtraTiersInUse(42L);
        s1.setSegmentHeadersOffset(1_000_000L);
        s1.setDataStoreSize(4096L);
        assertEquals(8192L, s1.addDataStoreSize(4096L));

        assertEquals(12345, s1.getAllocatedExtraTierBulks());
        assertEquals(9876543210L, s1.getFirstFreeTierIndex());
        assertEquals(42L, s1.getExtraTiersInUse());
        assertEquals(1_000_000L, s1.getSegmentHeadersOffset());
        assertEquals(8192L, s1.getDataStoreSize());

        s2.copyFrom(s1);
        assertEquals(s1, s2);
        assertEquals(s1.hashCode(), s2.hashCode());

        Bytes<?> buf = Bytes.allocateElasticOnHeap(128);
        try {
            s1.writeMarshallable(buf);
            VanillaGlobalMutableState$$Native s3 = new VanillaGlobalMutableState$$Native();
            s3.bytesStore(BytesStore.wrap(new byte[64]), 0, 25);
            s3.readMarshallable(buf);
            assertEquals(s1, s3);
        } finally {
            buf.releaseLast();
        }
        assertThrows(IllegalArgumentException.class, () -> s1.setAllocatedExtraTierBulks(-1));
        assertThrows(IllegalArgumentException.class, () -> s1.bytesStore(bs1, 0, 24));
    }

    @Test
    void replicatedGlobalMutableStateV2BitPackedLayoutAndBitmap() {
        BytesStore<?, ?> bs1 = BytesStore.wrap(new byte[96]);
        BytesStore<?, ?> bs2 = BytesStore.wrap(new byte[96]);
        ReplicatedGlobalMutableStateV2$$Native r1 = new ReplicatedGlobalMutableStateV2$$Native();
        ReplicatedGlobalMutableStateV2$$Native r2 = new ReplicatedGlobalMutableStateV2$$Native();
        r1.bytesStore(bs1, 16, 50);
        r2.bytesStore(bs2, 16, 50);

        r1.setAllocatedExtraTierBulks(77);
        r1.setFirstFreeTierIndex(123456L);
        r1.setExtraTiersInUse(11L);
        r1.setDataStoreSize(16384L);
        assertEquals(20480L, r1.addDataStoreSize(4096L));
        r1.setCurrentCleanupSegmentIndex(3);
        assertEquals(2, r1.addModificationIteratorsCount(2));
        r1.setModificationIteratorInitAt(0, true);
        r1.setModificationIteratorInitAt(63, true);
        r1.setModificationIteratorInitAt(127, true);
        r1.setSegmentHeadersOffset(65536L);

        assertTrue(r1.getModificationIteratorInitAt(0));
        assertFalse(r1.getModificationIteratorInitAt(1));
        assertTrue(r1.getModificationIteratorInitAt(63));
        assertTrue(r1.getModificationIteratorInitAt(127));

        r2.copyFrom(r1);
        assertEquals(r1, r2);
        assertEquals(r1.hashCode(), r2.hashCode());

        Bytes<?> buf = Bytes.allocateElasticOnHeap(256);
        try {
            r1.writeMarshallable(buf);
            ReplicatedGlobalMutableStateV2$$Native r3 = new ReplicatedGlobalMutableStateV2$$Native();
            r3.bytesStore(BytesStore.wrap(new byte[96]), 0, 50);
            r3.readMarshallable(buf);
            assertEquals(r1, r3);
        } finally {
            buf.releaseLast();
        }
        assertThrows(ArrayIndexOutOfBoundsException.class, () -> r1.getModificationIteratorInitAt(128));
        assertThrows(IllegalArgumentException.class, () -> r1.bytesStore(bs1, 0, 49));
    }
}
