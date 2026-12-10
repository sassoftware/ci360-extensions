package com.sas.ci360.audiencefromevents.audience;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class EventCollectorTest {

    private EventBuffer buffer;
    private EventCollector collector;

    @BeforeEach
    void setUp() {
        JsonMapper jsonMapper = JsonMapper.builder().build();
        buffer = new EventBuffer(JdbcClient.create(new SingleConnectionDataSource("jdbc:sqlite::memory:", true)), jsonMapper);
        AudienceProperties properties = new AudienceProperties(Duration.ofHours(1), "Events {eventName}", "d", 30,
                "subject_id", "subject_id", List.of(), List.of("SessionId", "subject_id", "cookie.*"),"yyyy-MM-dd HH:mm:ss", "user", "secret", null);
        collector = new EventCollector(jsonMapper, buffer, properties);
    }

    @Test
    void buffersAttributesWithoutIgnoredOnes() {
        collector.collect("""
                {"rowKey":"abc","attributes":{"eventName":"click","subject_id":"s1","sessionId":"x",
                 "count":3,"nested":{"a":1},"empty":null,"cookie._ga":"g","Cookie._fbp":"f"}}""");

        List<EventBuffer.BufferedEvent> events = buffer.findAll();
        assertThat(events).hasSize(1);
        assertThat(events.getFirst().audienceName()).isEqualTo("Events click");
        // identity is never ignored, even if configured
        assertThat(events.getFirst().attributes())
                .containsEntry("subject_id", "s1")
                .containsEntry("count", "3")
                .containsEntry("nested", "{\"a\":1}")
                .doesNotContainKeys("sessionId", "empty", "cookie._ga", "Cookie._fbp");
    }

    @Test
    void keepsOnlySnakeCaseSpellingOfDuplicateAttributes() {
        collector.collect("""
                {"attributes":{"eventName":"direct","subjectId":"s0","subject_id":"s1","taskId":"t1",
                 "task_id":"t1","channelId":"c1","event_channel":"onprem","segment_id":"g1","segmentId":"g1"}}""");

        // identity wins, otherwise the spelling with underscore; different names (channelId/event_channel) stay
        assertThat(buffer.findAll().getFirst().attributes())
                .containsOnlyKeys("eventName", "subject_id", "task_id", "channelId", "event_channel", "segment_id")
                .containsEntry("subject_id", "s1")
                .containsEntry("task_id", "t1");
    }

    @Test
    void dropsEventsWithoutIdentity() {
        collector.collect("{\"attributes\":{\"eventName\":\"click\",\"datahub_id\":\"d1\"}}");

        assertThat(buffer.findAll()).isEmpty();
    }

    @Test
    void keepsOnlyFirstAttributesAndAlwaysTheIdentity() {
        JsonMapper jsonMapper = JsonMapper.builder().build();
        AudienceProperties properties = new AudienceProperties(Duration.ofHours(1), "Events {eventName}", "d", 30,
                "subject_id", "subject_id", List.of(), List.of("ignored"), "yyyy-MM-dd HH:mm:ss", "user", "secret", 3);
        EventCollector limited = new EventCollector(jsonMapper, buffer, properties);

        // ignored attributes do not count; the identity is kept even though it comes last
        limited.collect("""
                {"attributes":{"eventName":"click","ignored":"i","a":"1","b":"2","c":"3","subject_id":"s1"}}""");
        // within the limit: unchanged
        limited.collect("""
                {"attributes":{"eventName":"view","subject_id":"s2","a":"1"}}""");

        List<EventBuffer.BufferedEvent> events = buffer.findAll();
        assertThat(events.get(0).attributes()).containsOnlyKeys("eventName", "a", "subject_id");
        assertThat(events.get(1).attributes()).containsOnlyKeys("eventName", "subject_id", "a");
    }
}
