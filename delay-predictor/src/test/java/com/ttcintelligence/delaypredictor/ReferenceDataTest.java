package com.ttcintelligence.delaypredictor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ReferenceDataTest {

    private final ReferenceData ref = TestData.branchedRoute();

    @Test
    void prefersTheDirectionsOwnSchedule() {
        ReferenceData.ScheduledHeadway h = ref.scheduledHeadway("504", 0, 8);
        assertEquals(5.0, h.minutes());
        assertEquals(ReferenceData.HeadwaySource.DIRECTION, h.source());
    }

    @Test
    void fallsBackToRouteLevelWhenDirectionRowMissing() {
        ReferenceData.ScheduledHeadway h = ref.scheduledHeadway("52", 0, 8);
        assertEquals(6.0, h.minutes());
        assertEquals(ReferenceData.HeadwaySource.ROUTE_FALLBACK, h.source());
    }

    @Test
    void noScheduleAtAllIsNull() {
        assertNull(ref.scheduledHeadway("999", 0, 8));
    }

    @Test
    void emptySnapshotIsNotUsable() {
        assertFalse(ReferenceData.empty().isUsable());
        assertTrue(ref.isUsable());
    }
}
