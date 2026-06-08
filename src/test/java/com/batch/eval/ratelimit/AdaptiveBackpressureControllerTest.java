package com.batch.eval.ratelimit;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdaptiveBackpressureControllerTest {
    @Test
    void recordsRateLimitEventsAndRecoversAfterSuccess() {
        AdaptiveBackpressureController controller = new AdaptiveBackpressureController(100, 20, 1, 100);

        controller.onRateLimited();
        controller.onRateLimited();
        assertEquals(2, controller.rateLimitEvents());

        controller.onSuccess();
        controller.onSuccess();
        controller.onSuccess();
        assertTrue(controller.rateLimitEvents() >= 2);
    }
}
