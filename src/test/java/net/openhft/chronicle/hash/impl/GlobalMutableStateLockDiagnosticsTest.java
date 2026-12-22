/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl;

import net.openhft.chronicle.map.ChronicleMap;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.UnsupportedEncodingException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GlobalMutableStateLockDiagnosticsTest {

    private static final Pattern ADDRESS_LINE =
            Pattern.compile("^(BS address: {3}|Lock Address: )0x([0-9a-f]+) {3}NTZ: (\\d+)$", Pattern.MULTILINE);

    @Test
    public void lockFailureDiagnosticsPrintHexAddressesWithoutTrailingD() throws UnsupportedEncodingException {
        try (ChronicleMap<Long, Long> map = ChronicleMap.of(Long.class, Long.class).entries(100).create()) {
            VanillaChronicleHash<?, ?, ?, ?> hash = (VanillaChronicleHash<?, ?, ?, ?>) map;
            long bsAddress = hash.bsAddress();
            String err;
            hash.globalMutableStateLock();
            try {
                PrintStream oldErr = System.err;
                ByteArrayOutputStream buf = new ByteArrayOutputStream();
                System.setErr(new PrintStream(buf, true, "ISO-8859-1"));
                try {
                    // the lock is not re-entrant, so a second acquire times out and prints diagnostics
                    assertThrows(IllegalStateException.class, hash::globalMutableStateLock);
                } finally {
                    System.setErr(oldErr);
                }
                err = buf.toString("ISO-8859-1").replace("\r", "");
            } finally {
                hash.globalMutableStateUnlock();
            }

            String expectedBs = String.format("BS address:   0x%x   NTZ: %d",
                    bsAddress, Long.numberOfTrailingZeros(bsAddress));
            assertTrue(err.contains(expectedBs + "\n"), "expected <" + expectedBs + "> in stderr:\n" + err);

            Matcher m = ADDRESS_LINE.matcher(err);
            int lines = 0;
            while (m.find()) {
                lines++;
                long address = Long.parseUnsignedLong(m.group(2), 16);
                assertEquals(Long.numberOfTrailingZeros(address), Integer.parseInt(m.group(3)),
                        "printed NTZ must match the printed address: " + m.group());
            }
            assertEquals(2, lines, "expected BS and Lock address lines in stderr:\n" + err);
        }
    }
}
