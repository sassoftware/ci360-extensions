package com.sas.ci360.audiencefromevents.audience;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;

/**
 * Configuration for turning buffered CI360 events into uploaded audiences, bound from {@code audience.*}
 * in application.yaml. All values except {@code ignored-attributes}, {@code identifiable-attributes} and
 * {@code max-attributes} (default 30) are required;
 * the application does not start if one is missing. See application.yaml for a description of each value.
 */
@ConfigurationProperties(prefix = "audience")
public record AudienceProperties(
        Duration flushInterval,
        String nameTemplate,
        String description,
        Integer expiration,
        String identityType,
        String identityAttribute,
        List<String> identifiableAttributes,
        List<String> ignoredAttributes,
        String datetimeFormat,
        String apiUsername,
        String apiSecret,
        Integer maxAttributes
) {

    public static final int DEFAULT_MAX_ATTRIBUTES = 30;

    public static final String EVENT_NAME_PLACEHOLDER = "{eventName}";

    public AudienceProperties {
        require(flushInterval, "flush-interval");
        require(nameTemplate, "name-template");
        require(description, "description");
        require(expiration, "expiration");
        require(identityType, "identity-type");
        require(identityAttribute, "identity-attribute");
        require(datetimeFormat, "datetime-format");
        require(apiUsername, "api-username");
        require(apiSecret, "api-secret");
        if (maxAttributes == null) {
            maxAttributes = DEFAULT_MAX_ATTRIBUTES;
        } else if (maxAttributes < 1) {
            throw new IllegalArgumentException("audience.max-attributes must be at least 1");
        }
        ignoredAttributes = ignoredAttributes == null ? List.of() : List.copyOf(ignoredAttributes);
        identifiableAttributes = identifiableAttributes == null ? List.of() : List.copyOf(identifiableAttributes);
    }

    private static void require(Object value, String property) {
        if (value == null || (value instanceof String s && s.isBlank())) {
            throw new IllegalArgumentException("Missing configuration property audience." + property);
        }
    }

    /** Matcher for {@code ignored-attributes}: names or patterns with {@code *} wildcards, case-insensitive. */
    public AttributeNameMatcher ignoredAttributesMatcher() {
        return new AttributeNameMatcher(ignoredAttributes);
    }

    /** Whether a new column for this attribute is marked as PII (identifiableInformation = true). */
    public boolean isIdentifiable(String attributeName) {
        return identifiableAttributes.stream().anyMatch(a -> a.trim().equalsIgnoreCase(attributeName));
    }

    public String audienceName(String eventName) {
        String name = eventName == null || eventName.isBlank() ? "unknown" : eventName;
        return nameTemplate.replace(EVENT_NAME_PLACEHOLDER, name);
    }
}
