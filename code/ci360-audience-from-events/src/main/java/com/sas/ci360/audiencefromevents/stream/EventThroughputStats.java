package com.sas.ci360.audiencefromevents.stream;

import java.util.Locale;

/**
 * Throughput statistics of the event stream, reported every {@code interval} events, to find out where the time
 * per event goes:
 * <ul>
 *   <li><b>collect</b>: {@code EventCollector.collect} (parsing + writing into the SQLite buffer)</li>
 *   <li><b>process</b>: all of {@code processEvent}, i.e. collect plus logging etc.</li>
 *   <li><b>idle</b>: the rest of the wall-clock time, outside {@code processEvent} - waiting for the next event
 *       (delivery by the gateway, network, acknowledgements)</li>
 * </ul>
 * {@link #record} is synchronized: the SDK calls {@code processEvent} one event at a time, but possibly from a
 * different thread after a reconnect.
 */
final class EventThroughputStats {

    private final int interval;
    private final NanoClock clock;

    private long windowStart;
    private long events;
    private long processNanos;
    private long collectNanos;
    private long total;

    EventThroughputStats(int interval) {
        this(interval, System::nanoTime);
    }

    EventThroughputStats(int interval, NanoClock clock) {
        this.interval = interval;
        this.clock = clock;
    }

    @FunctionalInterface
    interface NanoClock {
        long nanoTime();
    }

    long nanoTime() {
        return clock.nanoTime();
    }

    /**
     * Records one event.
     *
     * @return the summary to log if this event completes an interval, otherwise null
     */
    synchronized String record(long processDurationNanos, long collectDurationNanos) {
        if (total == 0) {
            // the first window starts with the first event, not at application start
            windowStart = clock.nanoTime() - processDurationNanos;
        }
        events++;
        total++;
        processNanos += processDurationNanos;
        collectNanos += collectDurationNanos;
        if (events < interval) {
            return null;
        }

        long now = clock.nanoTime();
        long wallNanos = Math.max(now - windowStart, 1);
        String summary = String.format(Locale.ROOT,
                "Event throughput: %d events in %.1f s = %.0f events/s (%d in total); per event: "
                        + "collect %.3f ms, process %.3f ms, idle %.3f ms (waiting for the next event)",
                events, wallNanos / 1e9, events * 1e9 / wallNanos, total,
                perEventMillis(collectNanos), perEventMillis(processNanos),
                perEventMillis(Math.max(wallNanos - processNanos, 0)));

        windowStart = now;
        events = 0;
        processNanos = 0;
        collectNanos = 0;
        return summary;
    }

    private double perEventMillis(long nanos) {
        return nanos / 1e6 / events;
    }
}
