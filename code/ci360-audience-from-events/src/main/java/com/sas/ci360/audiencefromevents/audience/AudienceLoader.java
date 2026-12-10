package com.sas.ci360.audiencefromevents.audience;

import com.sas.ci360.audiencefromevents.audience.EventBuffer.BufferedEvent;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiClient;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiModels.AudienceColumn;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiModels.AudienceDefinition;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiModels.AudienceDefinitionBody;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiModels.AudienceSummary;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiModels.AudienceUploadResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.FixedDelayTask;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Periodically loads all buffered events into audiences: one audience per audience name
 * (see {@link AudienceProperties#nameTemplate()}). The audience definition is created if it does not
 * exist yet and extended if events contain attributes that are not columns yet.
 * Uploaded events stay in the buffer until CI360 reports the import as successful; the import status is queried
 * {@link #STATUS_CHECK_DELAY} after the upload and, while the import is running, again with every following run.
 * Failed uploads and imports are retried with the next run. While an import is running, no further data is uploaded into that audience.
 */
@Slf4j
@Component
public class AudienceLoader implements SchedulingConfigurer {

    static final Duration STATUS_CHECK_DELAY = Duration.ofSeconds(3);

    private final EventBuffer buffer;
    private final AudienceApiClient client;
    private final AudienceProperties properties;
    private final AttributeTypes types;
    private final Map<String, String> audienceIdsByName = new ConcurrentHashMap<>();
    /** Wait between triggering an import and the first status query. */
    private final Duration statusCheckDelay;

    @Autowired
    public AudienceLoader(EventBuffer buffer, AudienceApiClient client, AudienceProperties properties) {
        this(buffer, client, properties, STATUS_CHECK_DELAY);
    }

    AudienceLoader(EventBuffer buffer, AudienceApiClient client, AudienceProperties properties,
                   Duration statusCheckDelay) {
        this.buffer = buffer;
        this.client = client;
        this.properties = properties;
        this.types = new AttributeTypes(properties.datetimeFormat());
        this.statusCheckDelay = statusCheckDelay;
    }

    @Override
    public void configureTasks(ScheduledTaskRegistrar registrar) {
        registrar.addFixedDelayTask(
                new FixedDelayTask(this::loadBufferedEvents, properties.flushInterval(), properties.flushInterval()));
        log.info("Buffered events are loaded into audiences every {}", properties.flushInterval());
    }

    public synchronized void loadBufferedEvents() {
        Set<String> importsRunning = checkUploads(buffer.findUploads(), false);

        Map<String, List<BufferedEvent>> byAudience = buffer.findPending().stream()
                .collect(Collectors.groupingBy(BufferedEvent::audienceName, LinkedHashMap::new, Collectors.toList()));

        List<EventBuffer.PendingUpload> uploaded = new ArrayList<>();
        byAudience.forEach((audienceName, events) -> {
            if (importsRunning.contains(audienceName)) {
                log.info("Import into audience '{}' still running, {} new events wait for the next run",
                        audienceName, events.size());
                return;
            }
            try {
                EventBuffer.PendingUpload upload = load(audienceName, events);
                if (upload.historyId() == null) {
                    log.warn("No upload history ID returned for audience '{}', {} events removed without "
                            + "import confirmation", audienceName, events.size());
                    buffer.delete(events);
                } else {
                    buffer.markUploaded(events, upload.audienceId(), upload.historyId());
                    uploaded.add(upload);
                }
            } catch (RuntimeException e) {
                log.error("Loading {} events into audience '{}' failed, retrying with the next run",
                        events.size(), audienceName, e);
            }
        });

        // the upload response carries no import result: wait briefly, then ask CI360 for the import status
        // (imports still running are checked again with the next run)
        if (!uploaded.isEmpty() && waitForImports()) {
            checkUploads(uploaded, true);
        }
    }

    private boolean waitForImports() {
        try {
            Thread.sleep(statusCheckDelay);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Interrupted while waiting for the import status, checking it with the next run");
            return false;
        }
    }

    /**
     * Checks the imports of uploads: succeeded -> events are deleted, failed -> events are pending again.
     *
     * @param justUploaded uploads of this run: if CI360 does not know the upload (yet), it is checked again
     *                     with the next run instead of being uploaded again
     * @return names of the audiences whose import is still running (no new upload for them in this run)
     */
    private Set<String> checkUploads(List<EventBuffer.PendingUpload> uploads, boolean justUploaded) {
        Set<String> running = new HashSet<>();
        for (EventBuffer.PendingUpload upload : uploads) {
            try {
                Optional<AudienceUploadResponse> response = client.getUpload(upload.audienceId(), upload.historyId());
                String status = response.map(AudienceUploadResponse::status).orElse("not found");
                String message = response.map(r -> Objects.toString(r.statusMessage(), "")).orElse("");
                UploadStatus result = response.isEmpty()
                        ? (justUploaded ? UploadStatus.RUNNING : UploadStatus.FAILED)
                        : UploadStatus.of(status);

                switch (result) {
                    case SUCCEEDED -> log.info("Import {} into audience '{}' completed ({}), {} events removed",
                            upload.historyId(), upload.audienceName(), status, buffer.deleteUpload(upload.historyId()));
                    case FAILED -> log.error("Import {} into audience '{}' failed: {} {} - {} events will be uploaded again",
                            upload.historyId(), upload.audienceName(), status, message,
                            buffer.resetUpload(upload.historyId()));
                    case RUNNING -> {
                        running.add(upload.audienceName());
                        log.info("Import {} into audience '{}' still running: {} {}",
                                upload.historyId(), upload.audienceName(), status, message);
                    }
                }
            } catch (RuntimeException e) {
                running.add(upload.audienceName());
                log.error("Checking import {} into audience '{}' failed, checking again with the next run",
                        upload.historyId(), upload.audienceName(), e);
            }
        }
        return running;
    }

    private EventBuffer.PendingUpload load(String audienceName, List<BufferedEvent> events) {
        List<Map<String, String>> rows = events.stream().map(e -> toRow(e.attributes())).toList();

        LinkedHashSet<String> columns = new LinkedHashSet<>();
        columns.add(ColumnNames.of(properties.identityAttribute()));
        Map<String, String> labels = new HashMap<>();
        Map<String, String> dataTypes = new HashMap<>();
        for (BufferedEvent event : events) {
            event.attributes().forEach((attr, value) -> {
                String column = ColumnNames.of(attr);
                columns.add(column);
                labels.putIfAbsent(column, attr);
                dataTypes.put(column, AttributeTypes.merge(dataTypes.get(column), types.detect(value)));
            });
        }
        // the identity is an ID, never a boolean or datetime
        dataTypes.put(ColumnNames.of(properties.identityAttribute()), AttributeTypes.CHARACTER);

        AudienceDefinition definition = ensureDefinition(audienceName, columns, labels, dataTypes);
        byte[] csv = toCsv(definition, rows);
        AudienceUploadResponse response = client.uploadData(definition.audienceId(),
                audienceName + " " + Instant.now(), csv);

        // the response only identifies the import (historyId); its status is queried separately
        String historyId = response == null ? null : response.historyId();
        log.info("Uploaded {} events into audience '{}' ({}), import {}", events.size(), audienceName,
                definition.audienceId(), historyId);
        return new EventBuffer.PendingUpload(audienceName, definition.audienceId(), historyId);
    }

    /** Returns an upload audience definition with the given name that contains (at least) all given columns. */
    AudienceDefinition ensureDefinition(String audienceName, Collection<String> columns,
                                        Map<String, String> labels, Map<String, String> dataTypes) {
        AudienceDefinition existing = findExisting(audienceName);

        if (existing == null) {
            List<AudienceColumn> dataItems = columns.stream().map(c -> newColumn(c, labels, dataTypes)).toList();
            AudienceDefinition created = client.create(body(audienceName, properties.description(),
                    properties.expiration(), null, numbered(dataItems)));
            audienceIdsByName.put(audienceName, created.audienceId());
            log.info("Created audience definition '{}' ({}) with columns {}", audienceName, created.audienceId(),
                    dataItems.stream().map(c -> c.name() + ":" + c.dataType()).toList());
            return created;
        }

        String audienceId = existing.audienceId();
        if (!"upload".equalsIgnoreCase(existing.audienceType())) {
            throw new IllegalStateException("Audience '" + audienceName + "' exists but is of type "
                    + existing.audienceType() + ", not an upload audience");
        }

        List<AudienceColumn> current = existing.dataItems() == null ? List.of() : existing.dataItems().stream()
                // generated by CI360 from contextTypeColumnName, must not be sent as a column
                .filter(c -> existing.contextTypeColumnName() == null || !"Context_Type".equals(c.name()))
                .toList();
        Set<String> known = current.stream().map(c -> c.name().toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        List<AudienceColumn> missing = columns.stream()
                .filter(c -> !known.contains(c.toLowerCase(Locale.ROOT)))
                .map(c -> newColumn(c, labels, dataTypes))
                .toList();
        if (missing.isEmpty()) {
            return existing;
        }

        List<AudienceColumn> dataItems = new ArrayList<>(current);
        dataItems.addAll(missing);
        AudienceDefinition updated = client.update(audienceId, body(audienceName, existing.description(),
                existing.expiration(), existing, numbered(dataItems)));
        log.info("Added columns {} to audience definition '{}' ({})",
                missing.stream().map(c -> c.name() + ":" + c.dataType()).toList(), audienceName, audienceId);
        return updated;
    }

    /**
     * The existing audience definition with this name, or {@code null} if there is none. A cached ID whose
     * audience was deleted in CI360 is dropped and the audience is looked up by name again, so it can be
     * found under a new ID or re-created.
     */
    private AudienceDefinition findExisting(String audienceName) {
        String cachedId = audienceIdsByName.get(audienceName);
        if (cachedId != null) {
            Optional<AudienceDefinition> cached = client.get(cachedId);
            if (cached.isPresent()) {
                return cached.get();
            }
            log.warn("Audience '{}' ({}) no longer exists in CI360, looking it up again", audienceName, cachedId);
            audienceIdsByName.remove(audienceName);
        }

        Optional<String> audienceId = client.findByName(audienceName).map(AudienceSummary::audienceId);
        if (audienceId.isEmpty()) {
            return null;
        }
        // empty if it was deleted between the search and this call -> treated as not existing
        AudienceDefinition definition = client.get(audienceId.get()).orElse(null);
        if (definition != null) {
            audienceIdsByName.put(audienceName, audienceId.get());
        }
        return definition;
    }

    private AudienceDefinitionBody body(String name, String description, Integer expiration,
                                        AudienceDefinition existing, List<AudienceColumn> dataItems) {
        return new AudienceDefinitionBody(
                name,
                description,
                expiration,
                existing == null ? properties.identityType() : existing.identityType(),
                existing == null ? ColumnNames.of(properties.identityAttribute()) : existing.identityColumnName(),
                existing == null ? null : existing.contextValueColumnName(),
                existing == null ? null : existing.contextTypeColumnName(),
                existing == null ? null : existing.emailColumnName(),
                existing == null ? null : existing.smsColumnName(),
                dataItems);
    }

    private AudienceColumn newColumn(String column, Map<String, String> labels, Map<String, String> dataTypes) {
        String dataType = Objects.requireNonNullElse(dataTypes.get(column), AttributeTypes.CHARACTER);
        String label = labels.getOrDefault(column, column);
        boolean identifiable = properties.isIdentifiable(label) || properties.isIdentifiable(column);
        return new AudienceColumn(null, column, label, dataType, identifiable);
    }

    private static List<AudienceColumn> numbered(List<AudienceColumn> columns) {
        List<AudienceColumn> result = new ArrayList<>(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            result.add(columns.get(i).withColumnNumber(i + 1));
        }
        return result;
    }

    private static Map<String, String> toRow(Map<String, String> attributes) {
        Map<String, String> row = new HashMap<>();
        attributes.forEach((attr, value) -> row.put(ColumnNames.of(attr).toLowerCase(Locale.ROOT), value));
        return row;
    }

    /** CSV with header row; columns in the order of the audience definition, values converted to the column type. */
    byte[] toCsv(AudienceDefinition definition, List<Map<String, String>> rows) {
        List<AudienceColumn> columns = definition.dataItems().stream()
                .filter(c -> definition.contextTypeColumnName() == null || !"Context_Type".equals(c.name()))
                .toList();

        StringBuilder csv = new StringBuilder();
        csv.append(columns.stream().map(c -> csvValue(c.name())).collect(Collectors.joining(","))).append("\r\n");
        for (Map<String, String> row : rows) {
            csv.append(columns.stream()
                            .map(c -> csvValue(types.toCsvValue(c.dataType(), row.get(c.name().toLowerCase(Locale.ROOT)))))
                            .collect(Collectors.joining(",")))
                    .append("\r\n");
        }
        return csv.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String csvValue(String value) {
        if (value == null) {
            return "";
        }
        if (value.contains(",") || value.contains("\"") || value.contains("\n") || value.contains("\r")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }
}
