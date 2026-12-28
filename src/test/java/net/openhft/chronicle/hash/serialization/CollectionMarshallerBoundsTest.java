/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.serialization;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.hash.impl.InternalMapFileAnalyzer;
import net.openhft.chronicle.hash.serialization.impl.CharSequenceBytesReader;
import net.openhft.chronicle.hash.serialization.impl.CharSequenceBytesWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CollectionMarshallerBoundsTest {

    private static Bytes<byte[]> bytesWithInt(int size) {
        Bytes<byte[]> bytes = Bytes.allocateElasticOnHeap(8);
        bytes.writeInt(size);
        return bytes;
    }

    @Test
    void rejectsNegativeAndOversizedListWithoutMutatingUsing() {
        ListMarshaller<CharSequence> m = new ListMarshaller<>(CharSequenceBytesReader.INSTANCE, CharSequenceBytesWriter.INSTANCE);
        List<CharSequence> using = new ArrayList<>(Arrays.asList("keep"));
        for (int bad : new int[]{-1, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
            assertThrows(IllegalStateException.class, () -> m.read(bytesWithInt(bad), null));
            assertThrows(IllegalStateException.class, () -> m.read(bytesWithInt(bad), using));
            assertEquals(Collections.singletonList("keep"), using);
        }
    }

    @Test
    void rejectsNegativeAndOversizedSetWithoutMutatingUsing() {
        SetMarshaller<CharSequence> m = new SetMarshaller<>(CharSequenceBytesReader.INSTANCE, CharSequenceBytesWriter.INSTANCE);
        Set<CharSequence> using = new HashSet<>(Collections.singleton("keep"));
        for (int bad : new int[]{-1, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
            assertThrows(IllegalStateException.class, () -> m.read(bytesWithInt(bad), null));
            assertThrows(IllegalStateException.class, () -> m.read(bytesWithInt(bad), using));
            assertEquals(Collections.singleton("keep"), using);
        }
    }

    @Test
    void rejectsNegativeAndOversizedMapWithoutMutatingUsing() {
        MapMarshaller<CharSequence, CharSequence> m = new MapMarshaller<>(
                CharSequenceBytesReader.INSTANCE, CharSequenceBytesWriter.INSTANCE,
                CharSequenceBytesReader.INSTANCE, CharSequenceBytesWriter.INSTANCE);
        Map<CharSequence, CharSequence> using = new HashMap<>();
        using.put("k", "v");
        for (int bad : new int[]{-1, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
            assertThrows(IllegalStateException.class, () -> m.read(bytesWithInt(bad), null));
            assertThrows(IllegalStateException.class, () -> m.read(bytesWithInt(bad), using));
            assertEquals(Collections.singletonMap("k", "v"), using);
        }
    }

    @Test
    void internalMapFileAnalyzerRejectsCorruptHeaderLength(@TempDir Path dir) throws Exception {
        for (int badLen : new int[]{-1, Integer.MIN_VALUE, 1024}) {
            Path file = dir.resolve("corrupt-" + badLen + ".cmap");
            ByteBuffer buf = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
            buf.putLong(0L);
            buf.putInt(badLen);
            buf.putInt(0);
            Files.write(file, buf.array());
            assertThrows(IllegalStateException.class, () -> InternalMapFileAnalyzer.main(new String[]{file.toString()}));
        }
    }
}
