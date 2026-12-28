/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.hash.impl.stage.query;

import net.openhft.chronicle.hash.impl.stage.entry.Alloc;
import net.openhft.chronicle.hash.impl.stage.entry.SegmentStages;
import net.openhft.sg.StageRef;
import net.openhft.sg.Staged;

@Staged
public class QueryAlloc implements Alloc {

    @StageRef
    public SegmentStages s;

    @Override
    public long alloc(int chunks, long prevPos, int prevChunks) {
        long ret = s.allocReturnCode(chunks);
        if (ret >= 0) {
            if (prevPos >= 0)
                s.free(prevPos, prevChunks);
            return ret;
        }
        // nextTier() can refuse to allocate a tier. Free the previous chunks only after the new ones
        // are allocated, because until then the hash lookup slot points to them.
        int alreadyAttemptedTier = s.tier;
        long alreadyAttemptedTierIndex = s.tierIndex;
        long alreadyAttemptedTierBaseAddr = s.tierBaseAddr;
        s.goToFirstTier();
        while (true) {
            if (s.tier != alreadyAttemptedTier) {
                ret = s.allocReturnCode(chunks);
                if (ret >= 0) {
                    if (prevPos >= 0)
                        s.freeInTier(alreadyAttemptedTier, alreadyAttemptedTierIndex,
                                alreadyAttemptedTierBaseAddr, prevPos, prevChunks);
                    return ret;
                }
            }
            s.nextTier();
        }
    }
}
