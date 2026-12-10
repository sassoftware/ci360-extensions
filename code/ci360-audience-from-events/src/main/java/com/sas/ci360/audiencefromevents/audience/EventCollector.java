package com.sas.ci360.audiencefromevents.audience;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Extracts the attributes of a raw CI360 event, drops ignored attributes and duplicate spellings of the same
 * attribute (e.g. {@code taskId} next to {@code task_id}), keeps at most
 * {@code audience.max-attributes} of the rest and puts the event into the buffer.
 */
@Slf4j
@Service
public class EventCollector {

    private final JsonMapper jsonMapper;
    private final EventBuffer buffer;
    private final AudienceProperties properties;
    private final AttributeNameMatcher ignoredAttributes;
    /** Attributes dropped from the last event of each name that exceeded the limit (to warn only on changes). */
    private final Map<String, List<String>> droppedByEventName = new ConcurrentHashMap<>();

    public EventCollector(JsonMapper jsonMapper, EventBuffer buffer, AudienceProperties properties) {
        this.jsonMapper = jsonMapper;
        this.buffer = buffer;
        this.properties = properties;
        this.ignoredAttributes = properties.ignoredAttributesMatcher();
    }

    public void collect(String rawEvent) {
        JsonNode attributesNode = jsonMapper.readTree(rawEvent).path("attributes");
        if (!attributesNode.isObject()) {
            log.debug("Event without attributes ignored: {}", rawEvent);
            return;
        }

        Map<String, String> attributes = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> entry : attributesNode.properties()) {
            String name = entry.getKey();
            JsonNode value = entry.getValue();
            if (value.isNull() || isIgnored(name)) {
                continue;
            }
            attributes.put(name, value.isValueNode() ? value.asString() : value.toString());
        }
        removeDuplicateSpellings(attributes);

        String identity = attributes.get(properties.identityAttribute());
        if (identity == null || identity.isBlank()) {
            log.debug("Event without identity attribute '{}' ignored: {}", properties.identityAttribute(), rawEvent);
            return;
        }

        String eventName = attributesNode.path("eventName").asString("");
        String audienceName = properties.audienceName(eventName);
        buffer.add(audienceName, limit(eventName, attributes));
        log.trace("Buffered event for audience '{}'", audienceName);
    }

    /**
     * Keeps only the first {@code max-attributes} attributes (in event order; the identity attribute is always
     * kept and counts towards the limit). Logs a warning per event name, again only if other attributes are dropped.
     */
    private Map<String, String> limit(String eventName, Map<String, String> attributes) {
        int max = properties.maxAttributes();
        if (attributes.size() <= max) {
            return attributes;
        }
        String identityAttribute = properties.identityAttribute();
        Map<String, String> kept = new LinkedHashMap<>();
        List<String> dropped = new ArrayList<>();
        int others = 0;
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            if (entry.getKey().equals(identityAttribute)) {
                kept.put(entry.getKey(), entry.getValue());
            } else if (others < max - 1) {
                kept.put(entry.getKey(), entry.getValue());
                others++;
            } else {
                dropped.add(entry.getKey());
            }
        }
        if (!dropped.equals(droppedByEventName.put(eventName, dropped))) {
            log.warn("Event '{}' has {} attributes, only the first {} are used; dropped: {} "
                            + "(add unneeded attributes to audience.ignored-attributes)",
                    eventName, attributes.size(), max, dropped);
        }
        return kept;
    }

    /**
     * Some events carry an attribute twice in different spellings for compatibility (e.g. {@code taskId} and
     * {@code task_id}). Attributes whose names are equal ignoring case and underscores are reduced to one:
     * the identity attribute, otherwise the snake_case spelling (with underscore), otherwise the first one.
     */
    private void removeDuplicateSpellings(Map<String, String> attributes) {
        Map<String, String> preferred = new HashMap<>();
        for (String name : attributes.keySet()) {
            preferred.merge(spellingKey(name), name, this::preferredSpelling);
        }
        if (preferred.size() < attributes.size()) {
            attributes.keySet().removeIf(name -> !preferred.get(spellingKey(name)).equals(name));
        }
    }

    private static String spellingKey(String attributeName) {
        return attributeName.replace("_", "").toLowerCase(Locale.ROOT);
    }

    private String preferredSpelling(String first, String other) {
        String identityAttribute = properties.identityAttribute();
        if (first.equals(identityAttribute) || other.equals(identityAttribute)) {
            return identityAttribute;
        }
        return !first.contains("_") && other.contains("_") ? other : first;
    }

    private boolean isIgnored(String attributeName) {
        // never drop the identity, an audience cannot exist without it
        return !attributeName.equals(properties.identityAttribute())
                && ignoredAttributes.matches(attributeName);
    }
}
