package com.sas.ci360.audiencefromevents.stream;

import com.sas.ci360.audiencefromevents.audience.EventCollector;
import com.sas.mkt.agent.sdk.CI360Agent;
import com.sas.mkt.agent.sdk.CI360AgentException;
import com.sas.mkt.agent.sdk.CI360StreamInterface;
import com.sas.mkt.agent.sdk.ErrorCode;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import jakarta.annotation.PreDestroy;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
public class CI360AgentService implements CI360StreamInterface {

    /** Max. wait on shutdown for the event buffer connection to become idle. */
    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration SHUTDOWN_POLL_INTERVAL = Duration.ofMillis(50);
    /** Throughput is logged every this many events (see {@link EventThroughputStats}). */
    private static final int STATS_INTERVAL = 10_000;

    private final EventThroughputStats stats = new EventThroughputStats(STATS_INTERVAL);

    @Getter
    private final AtomicBoolean alreadySeenStreamClosedCall = new AtomicBoolean(false);
    @Setter
    @Getter
    private volatile boolean exiting = false;
    private final CI360Agent agent;
    private final EventCollector eventCollector;
    private final DataSource dataSource;

    public CI360AgentService(CI360Agent agent, EventCollector eventCollector, DataSource dataSource) {
        this.agent = agent;
        this.eventCollector = eventCollector;
        this.dataSource = dataSource;
    }

    public void startAgent() {
        try {
            // synchronous: the SDK acknowledges an event when processEvent returns true
            agent.startStream(this, true);
        } catch (CI360AgentException e) {
            log.error("CI360AgentException", e);
        }
    }

    /**
     * Graceful shutdown: stop the stream, wait until the event buffer connection is no longer busy (an event
     * still being written), only then let the application - and the datasource, which this bean depends on -
     * shut down.
     */
    @PreDestroy
    public void shutdown() {
        this.exiting = true;
        agent.stopStream();
        log.info("Agent stream stopped, waiting for events still being written");

        HikariPoolMXBean pool = hikariPool();
        if (pool == null) {
            return;
        }
        Instant deadline = Instant.now().plus(SHUTDOWN_TIMEOUT);
        try {
            while (pool.getActiveConnections() > 0) {
                if (Instant.now().isAfter(deadline)) {
                    log.error("Event buffer connection still busy after {}, shutting down anyway", SHUTDOWN_TIMEOUT);
                    return;
                }
                Thread.sleep(SHUTDOWN_POLL_INTERVAL);
            }
            log.info("Event buffer idle, all received events are written");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** The Hikari pool of the buffer datasource, or null if it is not a (started) Hikari pool. */
    private HikariPoolMXBean hikariPool() {
        try {
            if (dataSource.isWrapperFor(HikariDataSource.class)) {
                return dataSource.unwrap(HikariDataSource.class).getHikariPoolMXBean();
            }
        } catch (SQLException e) {
            log.warn("Cannot access the connection pool of the event buffer", e);
        }
        return null;
    }

    /**
     * Writes the event synchronously into the SQLite buffer. The stream runs in synchronous mode, so the SDK
     * acknowledges the event to CI360 only when this method returns true - i.e. after the event is stored.
     * <ul>
     *   <li>buffer not writable (or shutdown in progress): false - not acknowledged, CI360 delivers it again</li>
     *   <li>event cannot be parsed: logged and true - redelivering it would fail again and block the stream</li>
     * </ul>
     */
    @Override
    public boolean processEvent(final String event) {
        if (event.startsWith("CFG")) {
            log.debug("Config event received");
            return true;
        }
        if (exiting) {
            log.warn("Shutdown in progress, event not acknowledged: {}", event);
            return false;
        }
        long start = stats.nanoTime();
        long collectNanos = 0;
        try {
            log.trace("Processing event: {}", event);
            long collectStart = stats.nanoTime();
            try {
                eventCollector.collect(event);
            } finally {
                collectNanos = stats.nanoTime() - collectStart;
            }
            return true;
        } catch (DataAccessException e) {
            log.error("Could not write event into the buffer, not acknowledged: {}", event, e);
            return false;
        } catch (RuntimeException e) {
            log.error("Invalid event dropped: {}", event, e);
            return true;
        } finally {
            String summary = stats.record(stats.nanoTime() - start, collectNanos);
            if (summary != null) {
                log.info(summary);
            }
        }
    }

    @Override
    public void streamClosed(ErrorCode errorCode, String message) {
        if (isExiting()) {
            log.info("Stream closed");
            return;
        }

        log.info("Stream closed {}: {}", errorCode, message);

        if (message != null && (message.contains("MKTCMN74224") || message.contains("MKTCMN74248") || message.contains("MKTCMN74261") || message.contains("MKTCMN74265") || message.contains("MKTCMN74282"))) {
            System.exit(-1);
        }

        if (getAlreadySeenStreamClosedCall().compareAndSet(false, true)) {
            log.info("Passed compareAndSet test");

            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(15000);
                } catch (InterruptedException ignored) {
                }

                getAlreadySeenStreamClosedCall().set(false);

                try {
                    agent.startStream(this, true);
                } catch (CI360AgentException e) {
                    log.error("ERROR {}: {}", e.getErrorCode(), e.getMessage());
                }
            });
        }
    }

}