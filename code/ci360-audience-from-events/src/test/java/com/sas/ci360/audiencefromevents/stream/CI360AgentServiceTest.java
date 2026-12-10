package com.sas.ci360.audiencefromevents.stream;

import com.sas.ci360.audiencefromevents.audience.AudienceProperties;
import com.sas.ci360.audiencefromevents.audience.EventBuffer;
import com.sas.ci360.audiencefromevents.audience.EventCollector;
import com.sas.mkt.agent.sdk.CI360Agent;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class CI360AgentServiceTest {

    private static final String EVENT = "{\"attributes\":{\"eventName\":\"click\",\"subject_id\":\"s1\"}}";

    private final CI360Agent agent = mock(CI360Agent.class);
    private final AudienceProperties properties = new AudienceProperties(Duration.ofHours(1), "Events {eventName}",
            "d", 30, "subject_id", "subject_id", List.of(), List.of(), "yyyy-MM-dd HH:mm:ss", "user", "secret", null);
    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private SingleConnectionDataSource dataSource;
    private EventBuffer buffer;

    @BeforeEach
    void setUp() {
        dataSource = new SingleConnectionDataSource("jdbc:sqlite::memory:", true);
        buffer = new EventBuffer(JdbcClient.create(dataSource), jsonMapper);
    }

    private CI360AgentService service(EventBuffer eventBuffer, javax.sql.DataSource ds) {
        return new CI360AgentService(agent, new EventCollector(jsonMapper, eventBuffer, properties), ds);
    }

    @Test
    void eventIsStoredBeforeItIsAcknowledged() {
        CI360AgentService service = service(buffer, dataSource);

        assertThat(service.processEvent(EVENT)).isTrue();
        // synchronous: already stored when processEvent returns
        assertThat(buffer.findAll()).hasSize(1);
    }

    @Test
    void eventIsNotAcknowledgedWhenBufferIsNotWritable() {
        EventBuffer failing = spy(buffer);
        doThrow(new DataAccessResourceFailureException("db down")).when(failing).add(anyString(), anyMap());

        assertThat(service(failing, dataSource).processEvent(EVENT)).isFalse();
    }

    @Test
    void invalidEventIsAcknowledgedAndDropped() {
        assertThat(service(buffer, dataSource).processEvent("not json")).isTrue();
        assertThat(buffer.findAll()).isEmpty();
    }

    @Test
    void eventsAfterShutdownAreNotAcknowledged() {
        CI360AgentService service = service(buffer, dataSource);

        service.shutdown();

        verify(agent).stopStream();
        assertThat(service.processEvent(EVENT)).isFalse();
        assertThat(buffer.findAll()).isEmpty();
    }

    @Test
    void shutdownWaitsWhileBufferConnectionIsBusy() throws Exception {
        AtomicInteger active = new AtomicInteger(1);
        HikariPoolMXBean pool = mock(HikariPoolMXBean.class);
        when(pool.getActiveConnections()).thenAnswer(_ -> active.get());
        HikariDataSource hikari = mock(HikariDataSource.class);
        when(hikari.isWrapperFor(HikariDataSource.class)).thenReturn(true);
        when(hikari.unwrap(HikariDataSource.class)).thenReturn(hikari);
        when(hikari.getHikariPoolMXBean()).thenReturn(pool);
        CI360AgentService service = service(buffer, hikari);

        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(service::shutdown);
        Thread.sleep(200);
        verify(agent).stopStream();
        assertThat(shutdown).as("shutdown waits while a connection is active").isNotDone();

        active.set(0);
        shutdown.get(5, TimeUnit.SECONDS);
    }
}
