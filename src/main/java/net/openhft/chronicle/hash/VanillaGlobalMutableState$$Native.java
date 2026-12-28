/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash;

import net.openhft.chronicle.bytes.Byteable;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesMarshallable;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.BytesStore;
import net.openhft.chronicle.values.Copyable;

/**
 * Pre-generated native {@link Byteable} implementation of {@link VanillaGlobalMutableState}
 * matching {@code Chronicle-Values} 25-byte bit-packed layout without runtime {@code javac} or
 * reflective {@code ClassLoader.defineClass}.
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public class VanillaGlobalMutableState$$Native
        implements VanillaGlobalMutableState, Copyable<VanillaGlobalMutableState>, BytesMarshallable, Byteable {

    private BytesStore bs;
    private long offset;

    @Override
    public int getAllocatedExtraTierBulks() {
        return bs.readInt(offset) & ((1 << 24) - 1);
    }

    @Override
    public void setAllocatedExtraTierBulks(int allocatedExtraTierBulks) {
        if (allocatedExtraTierBulks < 0 || allocatedExtraTierBulks > 16777215) {
            throw new IllegalArgumentException(
                    "_allocatedExtraTierBulks should be in [0, 16777215] range, "
                            + allocatedExtraTierBulks + " is given");
        }
        bs.writeInt(offset, (bs.readInt(offset) & 0xFF000000) | allocatedExtraTierBulks);
    }

    @Override
    public long getFirstFreeTierIndex() {
        return bs.readLong(offset + 3) & ((1L << 40) - 1);
    }

    @Override
    public void setFirstFreeTierIndex(long firstFreeTierIndex) {
        if (firstFreeTierIndex < 0 || firstFreeTierIndex > 1099511627775L) {
            throw new IllegalArgumentException(
                    "_firstFreeTierIndex should be in [0, 1099511627775] range, "
                            + firstFreeTierIndex + " is given");
        }
        bs.writeLong(offset + 3, (bs.readLong(offset + 3) & 0xFFFFFF0000000000L) | firstFreeTierIndex);
    }

    @Override
    public long getExtraTiersInUse() {
        return bs.readLong(offset + 8) & ((1L << 40) - 1);
    }

    @Override
    public void setExtraTiersInUse(long extraTiersInUse) {
        if (extraTiersInUse < 0 || extraTiersInUse > 1099511627775L) {
            throw new IllegalArgumentException(
                    "_extraTiersInUse should be in [0, 1099511627775] range, "
                            + extraTiersInUse + " is given");
        }
        bs.writeLong(offset + 8, (bs.readLong(offset + 8) & 0xFFFFFF0000000000L) | extraTiersInUse);
    }

    @Override
    public long getSegmentHeadersOffset() {
        return bs.readInt(offset + 13) & 0xFFFFFFFFL;
    }

    @Override
    public void setSegmentHeadersOffset(long segmentHeadersOffset) {
        if (segmentHeadersOffset < 0 || segmentHeadersOffset > 4294967295L) {
            throw new IllegalArgumentException(
                    "_segmentHeadersOffset should be in [0, 4294967295] range, "
                            + segmentHeadersOffset + " is given");
        }
        bs.writeInt(offset + 13, (int) segmentHeadersOffset);
    }

    @Override
    public long getDataStoreSize() {
        return bs.readLong(offset + 17);
    }

    @Override
    public void setDataStoreSize(long dataStoreSize) {
        if (dataStoreSize < 0) {
            throw new IllegalArgumentException(
                    "_dataStoreSize should be in [0, 9223372036854775807] range, "
                            + dataStoreSize + " is given");
        }
        bs.writeLong(offset + 17, dataStoreSize);
    }

    @Override
    public long addDataStoreSize(long addition) {
        long oldDataStoreSize = bs.readLong(offset + 17);
        long newDataStoreSize = oldDataStoreSize + addition;
        if (newDataStoreSize < 0) {
            throw new IllegalStateException(
                    "bs.readLong(offset + 17) should be in [0, 9223372036854775807] range, the value was "
                            + oldDataStoreSize + ", + " + addition + " = " + newDataStoreSize + " out of the range");
        }
        bs.writeLong(offset + 17, newDataStoreSize);
        return newDataStoreSize;
    }

    @Override
    public void copyFrom(VanillaGlobalMutableState from) {
        if (from instanceof VanillaGlobalMutableState$$Native) {
            VanillaGlobalMutableState$$Native nativeFrom = (VanillaGlobalMutableState$$Native) from;
            bs.write(offset, nativeFrom.bytesStore(), nativeFrom.offset(), 25);
        } else {
            setAllocatedExtraTierBulks(from.getAllocatedExtraTierBulks());
            setFirstFreeTierIndex(from.getFirstFreeTierIndex());
            setExtraTiersInUse(from.getExtraTiersInUse());
            setSegmentHeadersOffset(from.getSegmentHeadersOffset());
            setDataStoreSize(from.getDataStoreSize());
        }
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        bytes.writeInt(bs.readInt(offset) & ((1 << 24) - 1));
        bytes.writeLong(bs.readLong(offset + 3) & ((1L << 40) - 1));
        bytes.writeLong(bs.readLong(offset + 8) & ((1L << 40) - 1));
        bytes.writeLong(bs.readInt(offset + 13) & 0xFFFFFFFFL);
        bytes.writeLong(bs.readLong(offset + 17));
    }

    @Override
    public void readMarshallable(BytesIn bytes) {
        bs.writeInt(offset, (bs.readInt(offset) & 0xFF000000) | bytes.readInt());
        bs.writeLong(offset + 3, (bs.readLong(offset + 3) & 0xFFFFFF0000000000L) | bytes.readLong());
        bs.writeLong(offset + 8, (bs.readLong(offset + 8) & 0xFFFFFF0000000000L) | bytes.readLong());
        bs.writeInt(offset + 13, (int) bytes.readLong());
        bs.writeLong(offset + 17, bytes.readLong());
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof VanillaGlobalMutableState)) {
            return false;
        }
        VanillaGlobalMutableState other = (VanillaGlobalMutableState) obj;
        return getAllocatedExtraTierBulks() == other.getAllocatedExtraTierBulks()
                && getFirstFreeTierIndex() == other.getFirstFreeTierIndex()
                && getExtraTiersInUse() == other.getExtraTiersInUse()
                && getSegmentHeadersOffset() == other.getSegmentHeadersOffset()
                && getDataStoreSize() == other.getDataStoreSize();
    }

    @Override
    public int hashCode() {
        int hashCode = 1;
        hashCode = hashCode * 1000003 ^ Integer.hashCode(getAllocatedExtraTierBulks());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getFirstFreeTierIndex());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getExtraTiersInUse());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getSegmentHeadersOffset());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getDataStoreSize());
        return hashCode;
    }

    @Override
    public void bytesStore(BytesStore bytesStore, long offset, long length) {
        if (length != maxSize()) {
            throw new IllegalArgumentException("Constant size is 25, given length is " + length);
        }
        this.bs = bytesStore;
        if (offset + length > bytesStore.capacity()) {
            throw new AssertionError();
        }
        this.offset = offset;
    }

    @Override
    public BytesStore bytesStore() {
        return bs;
    }

    @Override
    public long offset() {
        return offset;
    }

    @Override
    public long maxSize() {
        return 25;
    }
}
