package com.sas.ci360.audiencefromevents.audience;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Persistent (SQLite) buffer for received events, so buffered events survive a restart.
 * <p>
 * An event is <em>pending</em> until it is uploaded. After the upload it is marked with the audience ID and the
 * upload history ID and stays in the buffer until CI360 reports the import as successful (then it is deleted)
 * or as failed (then it is pending again and uploaded with the next run).
 */
@Repository
public class EventBuffer {

    private static final TypeReference<Map<String, String>> ATTRIBUTES_TYPE = new TypeReference<>() {
    };

    private final JdbcClient jdbc;
    private final JsonMapper jsonMapper;

    public EventBuffer(JdbcClient jdbc, JsonMapper jsonMapper) {
        this.jdbc = jdbc;
        this.jsonMapper = jsonMapper;
        jdbc.sql("""
                CREATE TABLE IF NOT EXISTS buffered_event (
                    id            INTEGER PRIMARY KEY AUTOINCREMENT,
                    received_at   TEXT NOT NULL,
                    audience_name TEXT NOT NULL,
                    attributes    TEXT NOT NULL,
                    upload_audience_id TEXT,
                    upload_history_id TEXT
                )""").update();
    }

    public record BufferedEvent(long id, String audienceName, Map<String, String> attributes) {
    }

    /** An upload whose import into CI360 has not been confirmed yet. */
    public record PendingUpload(String audienceName, String audienceId, String historyId) {
    }

    /** Throws if the database is not reachable or the buffer table is missing. */
    public void checkConnection() {
        jdbc.sql("SELECT COUNT(*) FROM buffered_event").query(Long.class).single();
    }

    public void add(String audienceName, Map<String, String> attributes) {
        jdbc.sql("INSERT INTO buffered_event (received_at, audience_name, attributes) VALUES (?, ?, ?)")
                .params(Instant.now().toString(), audienceName, jsonMapper.writeValueAsString(attributes))
                .update();
    }

    /** All buffered events (pending and uploaded) in arrival order. */
    public List<BufferedEvent> findAll() {
        return findEvents("SELECT id, audience_name, attributes FROM buffered_event ORDER BY id");
    }

    /** Events not uploaded yet, in arrival order. */
    public List<BufferedEvent> findPending() {
        return findEvents("SELECT id, audience_name, attributes FROM buffered_event "
                + "WHERE upload_history_id IS NULL ORDER BY id");
    }

    /** Uploads whose import result is still open. */
    public List<PendingUpload> findUploads() {
        return jdbc.sql("""
                        SELECT DISTINCT audience_name, upload_audience_id, upload_history_id FROM buffered_event
                        WHERE upload_history_id IS NOT NULL ORDER BY upload_history_id""")
                .query((rs, _) -> new PendingUpload(
                        rs.getString("audience_name"),
                        rs.getString("upload_audience_id"),
                        rs.getString("upload_history_id")))
                .list();
    }

    @Transactional
    public void markUploaded(List<BufferedEvent> events, String audienceId, String historyId) {
        for (BufferedEvent event : events) {
            jdbc.sql("UPDATE buffered_event SET upload_audience_id = ?, upload_history_id = ? WHERE id = ?")
                    .params(audienceId, historyId, event.id())
                    .update();
        }
    }

    /** Import succeeded: the events of this upload are not needed anymore. */
    public int deleteUpload(String historyId) {
        return jdbc.sql("DELETE FROM buffered_event WHERE upload_history_id = ?").param(historyId).update();
    }

    /** Import failed: the events of this upload become pending again and are uploaded with the next run. */
    public int resetUpload(String historyId) {
        return jdbc.sql("""
                        UPDATE buffered_event SET upload_audience_id = NULL, upload_history_id = NULL
                        WHERE upload_history_id = ?""")
                .param(historyId)
                .update();
    }

    @Transactional
    public void delete(List<BufferedEvent> events) {
        for (BufferedEvent event : events) {
            jdbc.sql("DELETE FROM buffered_event WHERE id = ?").param(event.id()).update();
        }
    }

    private List<BufferedEvent> findEvents(String sql) {
        return jdbc.sql(sql)
                .query((rs, _) -> new BufferedEvent(
                        rs.getLong("id"),
                        rs.getString("audience_name"),
                        jsonMapper.readValue(rs.getString("attributes"), ATTRIBUTES_TYPE)))
                .list();
    }

    private void addColumnIfMissing(String column, String type) {
        boolean exists = jdbc.sql("SELECT COUNT(*) FROM pragma_table_info('buffered_event') WHERE name = ?")
                .param(column)
                .query(Long.class)
                .single() > 0;
        if (!exists) {
            jdbc.sql("ALTER TABLE buffered_event ADD COLUMN " + column + " " + type).update();
        }
    }
}
