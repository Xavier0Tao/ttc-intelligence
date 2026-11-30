package com.ttcintelligence.delaypredictor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class BunchingDetectorTest {

    private final ReferenceData ref = TestData.branchedRoute();

    private List<Integer> place(Object[][] vehicles) {
        List<Integer> out = new ArrayList<>();
        for (Object[] v : vehicles) {
            Integer pos = ref.trunkPosition("52", 0, (String) v[0], (Integer) v[1]);
            if (pos != null) {
                out.add(pos);
            }
        }
        return out;
    }

    @Test
    void sameStopSequenceOnDifferentBranchesIsNotBunching() {
        // a1 at seq 10 is stop T9; c1 at seq 10 is stop T14 — five stops apart,
        // even though the raw stop_sequence is identical. b1 at seq 30 is out on
        // its branch tail (B10), which the main path doesn't cover.
        List<Integer> positions = place(new Object[][] {{"a1", 10}, {"c1", 10}, {"a2", 20}, {"b1", 30}});
        assertEquals(List.of(9, 14, 19), positions);

        BunchingDetector.Result r = BunchingDetector.detect(positions, 58.0, ref.trunkStopCount("52", 0));
        assertFalse(r.bunching(), "evenly spaced on the main path");
        assertEquals(3, r.placedVehicles());
        assertEquals(5 * 2.0, r.minGapMinutes(), 1e-9); // 58 min over 29 hops = 2 min/hop
    }

    @Test
    void bunchingAcrossBranchesOnTheSharedStretchIsCaught() {
        // a1 at T9 and b1 at T10 are nose-to-tail on the shared stretch.
        List<Integer> positions = place(new Object[][] {{"a1", 10}, {"b1", 11}, {"a2", 25}});
        assertEquals(List.of(9, 10, 24), positions);
        assertTrue(BunchingDetector.detect(positions, 58.0, 30).bunching());
    }

    @Test
    void unknownTripOrStopIsSkippedNotGuessed() {
        assertNull(ref.trunkPosition("52", 0, "nope", 5));
        assertNull(ref.trunkPosition("52", 0, "c1", 3)); // C3, before it joins the main path
        assertNull(ref.trunkPosition("52", 0, null, 5));
    }

    @Test
    void needsThreeVehiclesToCallBunching() {
        assertFalse(BunchingDetector.detect(List.of(1, 2), 58.0, 30).bunching());
        assertNull(BunchingDetector.detect(List.of(4), 58.0, 30).minGapMinutes());
    }
}
