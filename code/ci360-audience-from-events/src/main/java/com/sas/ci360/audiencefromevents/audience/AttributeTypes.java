package com.sas.ci360.audiencefromevents.audience;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Detects the audience data type of event attribute values and converts values into the CSV representation
 * of a column's data type.
 */
public final class AttributeTypes {

    public static final String CHARACTER = "character";
    public static final String LOGICAL = "logical";
    public static final String DATETIME = "datetime";

    /** Accepted date+time inputs; values without zone/offset are interpreted as UTC. */
    private static final List<DateTimeFormatter> LOCAL_DATETIME_FORMATS = List.of(
            DateTimeFormatter.ISO_LOCAL_DATE_TIME,                    // 2026-12-02T10:31:05[.123]
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm[:ss][.SSS]"),
            DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm[:ss]"));

    private static final Pattern EPOCH_MILLIS = Pattern.compile("\\d{13}");
    /** 2001-09-09 (first 13-digit value) to 2100-01-01. */
    private static final long EPOCH_MILLIS_MIN = 1_000_000_000_000L;
    private static final long EPOCH_MILLIS_MAX = Instant.parse("2100-01-01T00:00:00Z").toEpochMilli();

    private final DateTimeFormatter outputFormat;

    public AttributeTypes(String datetimeOutputPattern) {
        this.outputFormat = DateTimeFormatter.ofPattern(datetimeOutputPattern).withZone(ZoneOffset.UTC);
    }

    /** Data type of a single value; {@code null} for blank values (they do not influence the column type). */
    public String detect(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        if (parseBoolean(value).isPresent()) {
            return LOGICAL;
        }
        if (parseDateTime(value).isPresent()) {
            return DATETIME;
        }
        return CHARACTER;
    }

    /** Column type from the types of its values: a uniform type wins, mixed types fall back to character. */
    public static String merge(String current, String next) {
        if (next == null) {
            return current;
        }
        if (current == null || current.equals(next)) {
            return next;
        }
        return CHARACTER;
    }

    /**
     * CSV value for a column of the given type. Values that do not fit a logical/datetime column are empty,
     * so a single bad value does not break the import.
     */
    public String toCsvValue(String dataType, String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        if (LOGICAL.equalsIgnoreCase(dataType)) {
            return parseBoolean(value).map(String::valueOf).orElse(null);
        }
        if (DATETIME.equalsIgnoreCase(dataType)) {
            return parseDateTime(value).map(outputFormat::format).orElse(null);
        }
        return value;
    }

    static Optional<Boolean> parseBoolean(String value) {
        String v = value.trim();
        if (v.equalsIgnoreCase("true")) {
            return Optional.of(true);
        }
        if (v.equalsIgnoreCase("false")) {
            return Optional.of(false);
        }
        return Optional.empty();
    }

    static Optional<Instant> parseDateTime(String value) {
        String v = value.trim();
        if (EPOCH_MILLIS.matcher(v).matches()) {
            // CI360 sends timestamps as epoch milliseconds, e.g. 1772033279989 = 2026-02-25T15:27:59.989Z.
            // Only 13 digits within a plausible range, so other large numbers (IDs, phone numbers) stay character.
            long millis = Long.parseLong(v);
            return millis >= EPOCH_MILLIS_MIN && millis < EPOCH_MILLIS_MAX
                    ? Optional.of(Instant.ofEpochMilli(millis))
                    : Optional.empty();
        }
        // a date+time needs at least "yyyy-MM-dd HH:mm"; this also keeps plain numbers out
        if (v.length() < 16) {
            return Optional.empty();
        }
        try {
            return Optional.of(OffsetDateTime.parse(v, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant());
        } catch (DateTimeParseException ignored) {
            // try next format
        }
        for (DateTimeFormatter format : LOCAL_DATETIME_FORMATS) {
            try {
                return Optional.of(LocalDateTime.parse(v, format).toInstant(ZoneOffset.UTC));
            } catch (DateTimeParseException ignored) {
                // try next format
            }
        }
        return Optional.empty();
    }
}
