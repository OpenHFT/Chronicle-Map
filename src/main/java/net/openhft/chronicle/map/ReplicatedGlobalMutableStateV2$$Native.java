/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import net.openhft.chronicle.bytes.Byteable;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesMarshallable;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.BytesStore;
import net.openhft.chronicle.values.Copyable;

/**
 * Pre-generated native {@link Byteable} implementation of {@link ReplicatedGlobalMutableStateV2}
 * matching {@code Chronicle-Values} 50-byte bit-packed layout without runtime {@code javac} or
 * reflective {@code ClassLoader.defineClass}.
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public class ReplicatedGlobalMutableStateV2$$Native
        implements ReplicatedGlobalMutableStateV2, Copyable<ReplicatedGlobalMutableStateV2>,
        BytesMarshallable, Byteable {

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
    public long getDataStoreSize() {
        return bs.readLong(offset + 13);
    }

    @Override
    public void setDataStoreSize(long dataStoreSize) {
        if (dataStoreSize < 0) {
            throw new IllegalArgumentException(
                    "_dataStoreSize should be in [0, 9223372036854775807] range, "
                            + dataStoreSize + " is given");
        }
        bs.writeLong(offset + 13, dataStoreSize);
    }

    @Override
    public long addDataStoreSize(long addition) {
        long oldDataStoreSize = bs.readLong(offset + 13);
        long newDataStoreSize = oldDataStoreSize + addition;
        if (newDataStoreSize < 0) {
            throw new IllegalStateException(
                    "bs.readLong(offset + 13) should be in [0, 9223372036854775807] range, the value was "
                            + oldDataStoreSize + ", + " + addition + " = " + newDataStoreSize + " out of the range");
        }
        bs.writeLong(offset + 13, newDataStoreSize);
        return newDataStoreSize;
    }

    @Override
    public int getCurrentCleanupSegmentIndex() {
        return bs.readInt(offset + 21);
    }

    @Override
    public void setCurrentCleanupSegmentIndex(int currentCleanupSegmentIndex) {
        if (currentCleanupSegmentIndex < 0) {
            throw new IllegalArgumentException(
                    "_currentCleanupSegmentIndex should be in [0, 2147483647] range, "
                            + currentCleanupSegmentIndex + " is given");
        }
        bs.writeInt(offset + 21, currentCleanupSegmentIndex);
    }

    @Override
    public int getModificationIteratorsCount() {
        return bs.readByte(offset + 25) & 0xFF;
    }

    @Override
    public int addModificationIteratorsCount(int addition) {
        int oldCount = bs.readByte(offset + 25) & 0xFF;
        int newCount = oldCount + addition;
        if (newCount < 0 || newCount > 128) {
            throw new IllegalStateException(
                    "(bs.readByte(offset + 25)) & 0xFF should be in [0, 128] range, the value was "
                            + oldCount + ", + " + addition + " = " + newCount + " out of the range");
        }
        bs.writeByte(offset + 25, (byte) newCount);
        return newCount;
    }

    @Override
    public boolean getModificationIteratorInitAt(int index) {
        if (index < 0 || index >= 128) {
            throw new ArrayIndexOutOfBoundsException(index + " is out of bounds, array length 128");
        }
        int bitOffset = 208 + index;
        int byteOffset = bitOffset / 8;
        int bitShift = bitOffset & 7;
        return (bs.readByte(offset + byteOffset) & (1 << bitShift)) != 0;
    }

    @Override
    public void setModificationIteratorInitAt(int index, boolean init) {
        if (index < 0 || index >= 128) {
            throw new ArrayIndexOutOfBoundsException(index + " is out of bounds, array length 128");
        }
        int bitOffset = 208 + index;
        int byteOffset = bitOffset / 8;
        int bitShift = bitOffset & 7;
        int b = bs.readByte(offset + byteOffset);
        if (init) {
            b |= (1 << bitShift);
        } else {
            b &= ~(1 << bitShift);
        }
        bs.writeByte(offset + byteOffset, (byte) b);
    }

    @Override
    public long getSegmentHeadersOffset() {
        return bs.readLong(offset + 42);
    }

    @Override
    public void setSegmentHeadersOffset(long segmentHeadersOffset) {
        if (segmentHeadersOffset < 0) {
            throw new IllegalArgumentException(
                    "_segmentHeadersOffset should be in [0, 9223372036854775807] range, "
                            + segmentHeadersOffset + " is given");
        }
        bs.writeLong(offset + 42, segmentHeadersOffset);
    }

    @Override
    public void copyFrom(ReplicatedGlobalMutableStateV2 from) {
        if (from instanceof ReplicatedGlobalMutableStateV2$$Native) {
            ReplicatedGlobalMutableStateV2$$Native nativeFrom = (ReplicatedGlobalMutableStateV2$$Native) from;
            bs.write(offset, nativeFrom.bytesStore(), nativeFrom.offset(), 50);
        } else {
            setAllocatedExtraTierBulks(from.getAllocatedExtraTierBulks());
            setFirstFreeTierIndex(from.getFirstFreeTierIndex());
            setExtraTiersInUse(from.getExtraTiersInUse());
            setDataStoreSize(from.getDataStoreSize());
            setCurrentCleanupSegmentIndex(from.getCurrentCleanupSegmentIndex());
            int modIterCount = from.getModificationIteratorsCount();
            if (modIterCount < 0 || modIterCount > 128) {
                throw new IllegalArgumentException(
                        "_modificationIteratorsCount should be in [0, 128] range, "
                                + modIterCount + " is given");
            }
            bs.writeByte(offset + 25, (byte) modIterCount);
            for (int index = 0; index < 128; index++) {
                setModificationIteratorInitAt(index, from.getModificationIteratorInitAt(index));
            }
            setSegmentHeadersOffset(from.getSegmentHeadersOffset());
        }
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        bytes.writeInt(bs.readInt(offset) & ((1 << 24) - 1));
        bytes.writeLong(bs.readLong(offset + 3) & ((1L << 40) - 1));
        bytes.writeLong(bs.readLong(offset + 8) & ((1L << 40) - 1));
        bytes.writeLong(bs.readLong(offset + 13));
        bytes.writeInt(bs.readInt(offset + 21));
        bytes.writeInt(bs.readByte(offset + 25) & 0xFF);
        for (int index = 0; index < 128; index++) {
            bytes.writeBoolean(getModificationIteratorInitAt(index));
        }
        bytes.writeLong(bs.readLong(offset + 42));
    }

    @Override
    public void readMarshallable(BytesIn bytes) {
        bs.writeInt(offset, (bs.readInt(offset) & 0xFF000000) | bytes.readInt());
        bs.writeLong(offset + 3, (bs.readLong(offset + 3) & 0xFFFFFF0000000000L) | bytes.readLong());
        bs.writeLong(offset + 8, (bs.readLong(offset + 8) & 0xFFFFFF0000000000L) | bytes.readLong());
        bs.writeLong(offset + 13, bytes.readLong());
        bs.writeInt(offset + 21, bytes.readInt());
        bs.writeByte(offset + 25, (byte) bytes.readInt());
        for (int index = 0; index < 128; index++) {
            setModificationIteratorInitAt(index, bytes.readBoolean());
        }
        bs.writeLong(offset + 42, bytes.readLong());
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof ReplicatedGlobalMutableStateV2)) {
            return false;
        }
        ReplicatedGlobalMutableStateV2 other = (ReplicatedGlobalMutableStateV2) obj;
        if (getAllocatedExtraTierBulks() != other.getAllocatedExtraTierBulks()
                || getFirstFreeTierIndex() != other.getFirstFreeTierIndex()
                || getExtraTiersInUse() != other.getExtraTiersInUse()
                || getDataStoreSize() != other.getDataStoreSize()
                || getCurrentCleanupSegmentIndex() != other.getCurrentCleanupSegmentIndex()
                || getModificationIteratorsCount() != other.getModificationIteratorsCount()) {
            return false;
        }
        for (int index = 0; index < 128; index++) {
            if (getModificationIteratorInitAt(index) != other.getModificationIteratorInitAt(index)) {
                return false;
            }
        }
        return getSegmentHeadersOffset() == other.getSegmentHeadersOffset();
    }

    @Override
    public int hashCode() {
        int hashCode = 1;
        hashCode = hashCode * 1000003 ^ Integer.hashCode(getAllocatedExtraTierBulks());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getFirstFreeTierIndex());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getExtraTiersInUse());
        hashCode = hashCode * 1000003 ^ Long.hashCode(getDataStoreSize());
        hashCode = hashCode * 1000003 ^ Integer.hashCode(getCurrentCleanupSegmentIndex());
        hashCode = hashCode * 1000003 ^ Integer.hashCode(getModificationIteratorsCount());
        int modInitHash = 1;
        for (int index = 0; index < 128; index++) {
            modInitHash = modInitHash * 1000003 ^ Boolean.hashCode(getModificationIteratorInitAt(index));
        }
        hashCode = hashCode * 1000003 ^ modInitHash;
        hashCode = hashCode * 1000003 ^ Long.hashCode(getSegmentHeadersOffset());
        return hashCode;
    }

    @Override
    public void bytesStore(BytesStore bytesStore, long offset, long length) {
        if (length != maxSize()) {
            throw new IllegalArgumentException("Constant size is 50, given length is " + length);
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
        return 50;
    }
}
