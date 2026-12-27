/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.map;

import java.io.File;
import java.io.IOException;
import java.util.function.IntConsumer;

@SuppressWarnings({"rawtypes", "unchecked"})
public final class MapDiagnostics {

    @SuppressWarnings("java:S3077") // Swapped atomically as a package-private test seam; keeping IntConsumer preserves caller compatibility
    static volatile IntConsumer exitHandler = System::exit;

    private MapDiagnostics() {
    }

    /**
     * Prints segment and entry statistics for an existing persisted {@link ChronicleMap} file.
     * <p>
     * Invalid arguments or missing, empty, or unreadable file inputs are reported to
     * {@link System#err} and terminate with exit status {@code 1} via {@link #exit(int)}.
     *
     * @param args single-element array containing the path to the persisted map file
     * @throws IOException if reading the map file fails
     */
    @SuppressWarnings("java:S106") // CLI reports invalid arguments and files to System.err as documented and asserted by MapDiagnosticInputsTest
    public static void main(String[] args) throws IOException {
        if (args == null || args.length != 1) {
            System.err.println("Usage: MapDiagnostics filename");
            exit(1);
            return;
        }
        File mapFile = new File(args[0]);
        if (!mapFile.isFile() || !mapFile.canRead() || mapFile.length() == 0) {
            System.err.println("Expected an existing, readable, non-empty map file: " + mapFile);
            exit(1);
            return;
        }
        try (ChronicleMap map = ChronicleMap.of(Object.class, Object.class)
                .createPersistedTo(mapFile)) {
            printMapStats(map);
        }
    }

    /**
     * Package-overridable termination seam for CLI exit status handling.
     *
     * @param status process exit code
     */
    static void exit(int status) {
        exitHandler.accept(status);
    }

    public static <K, V> void printMapStats(ChronicleMap<K, V> map) {
        for (int i = 0; i < map.segments(); i++) {
            try (MapSegmentContext<K, V, ?> c = map.segmentContext(i)) {
                System.out.printf("segment %d contains %d entries\n", i, c.size());
                c.forEachSegmentEntry(e -> System.out.printf("%s, %d bytes -> %s, %d bytes\n",
                        e.key(), e.key().size(), e.value(), e.value().size()));
            }
        }
    }
}
