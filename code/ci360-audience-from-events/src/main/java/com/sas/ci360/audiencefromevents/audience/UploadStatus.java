package com.sas.ci360.audiencefromevents.audience;

import java.util.Locale;
import java.util.Set;

/**
 * Classification of the status of an audience data upload (import).
 * <p>
 * Terminal statuses as documented in "Marketing Audience API Statuses"
 * (<a href="https://go.documentation.sas.com/doc/en/cintcdc/production.a/cintapis/rest-mkt-audience-status.htm">...</a>).
 * Every other status (e.g. IDENTITY_RESOLUTION_STARTED) means the import is still running.
 */
enum UploadStatus {

    SUCCEEDED, FAILED, RUNNING;

    private static final Set<String> SUCCESS = Set.of("COMPLETE", "SUCCESS");

    private static final Set<String> FAILURE = Set.of(
            "CANCELED",
            "CONNECTION_INACTIVE",
            "CONNECTION_NOT_FOUND",
            "CONNECTION_TABLE_COLUMNS_MISSING",
            "CONNECTION_TABLE_MISSING",
            "DUPLICATE_IDENTITY_VALUES",
            "EXPIRED",
            "LICENSE_FAILED",
            "FILE_COLUMN_DATA_TYPES_NOT_MATCH",
            "FILE_INVALID_FORMAT",
            "FILE_NOT_FOUND",
            "FILE_PROCESSING_FAILED",
            "HARD_ROW_LIMIT_EXCEEDED",
            "IDENTITY_COLUMN_NOT_UNIQUE",
            "IDENTITY_RESOLUTION_FAILED",
            "NO_DATA_FOUND",
            "QUERY_FAILED",
            "SEGMENT_FAILED",
            "SEGMENT_MAP_CANNOT_BE_RUN",
            "SEGMENT_MAP_NOT_ACTIVE",
            "SEGMENT_MAP_NOT_FOUND",
            "SOFT_ROW_LIMIT_EXCEEDED",
            "TENANT_CMK_PAUSE",
            "TENANT_CMK_REVOKED",
            "UNKNOWN_EXCEPTION",
            // audience status values (openapi enum), in case they are reported for an upload
            "FAILED",
            "CANCELLED",
            "CANCELED_BY_USER");

    static UploadStatus of(String status) {
        if (status == null || status.isBlank()) {
            return RUNNING;
        }
        String normalized = status.trim().toUpperCase(Locale.ROOT);
        if (SUCCESS.contains(normalized)) {
            return SUCCEEDED;
        }
        return FAILURE.contains(normalized) ? FAILED : RUNNING;
    }
}
