package com.sas.ci360.audiencefromevents.stream;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class EventThroughputStatsTest {

    private static final long MS = 1_000_000;

    @Test
    void reportsEveryIntervalEventsAndSplitsTheTime() {
        AtomicLong now = new AtomicLong(5_000 * MS); // application started long before the first event
        EventThroughputStats stats = new EventThroughputStats(2, now::get);

        // each event: 1 ms collect, 3 ms processEvent, then 1 ms until the next event arrives
        now.addAndGet(3 * MS);
        assertThat(stats.record(3 * MS, MS)).isNull();
        now.addAndGet(4 * MS);
        String summary = stats.record(3 * MS, MS);

        // window = 3 ms (first event) + 1 ms idle + 3 ms (second event) = 7 ms
        assertThat(summary).isEqualTo("Event throughput: 2 events in 0.0 s = 286 events/s (2 in total); "
                + "per event: collect 1.000 ms, process 3.000 ms, idle 0.500 ms (waiting for the next event)");

        // next window starts where the last one ended
        now.addAndGet(10 * MS);
        assertThat(stats.record(2 * MS, MS)).isNull();
        now.addAndGet(10 * MS);
        assertThat(stats.record(2 * MS, MS)).startsWith("Event throughput: 2 events in 0.0 s = 100 events/s (4 in total)")
                .contains("idle 8.000 ms");
    }
}
