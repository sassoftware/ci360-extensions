package com.sas.ci360.audiencefromevents.audience.api;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

/**
 * DTOs of the CI360 Marketing Audience API (marketingAudience/v1), only the fields this application uses.
 */
public final class AudienceApiModels {

    private AudienceApiModels() {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AudienceCollection(int start, int count, List<AudienceSummary> items) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AudienceSummary(String audienceId, String name, String status, String audienceType) {
    }

    /** Request body of POST /audiences and PUT /audiences/{id}. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record AudienceDefinitionBody(
            String name,
            String description,
            Integer expiration,
            String identityType,
            String identityColumnName,
            String contextValueColumnName,
            String contextTypeColumnName,
            String emailColumnName,
            String smsColumnName,
            List<AudienceColumn> dataItems
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AudienceDefinition(
            String audienceId,
            String name,
            String description,
            String status,
            String audienceType,
            Integer expiration,
            String identityType,
            String identityColumnName,
            String contextValueColumnName,
            String contextTypeColumnName,
            String emailColumnName,
            String smsColumnName,
            List<AudienceColumn> dataItems
    ) {
    }

    /** Column of an audience definition; {@code columnNumber} is only used in requests. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AudienceColumn(
            Integer columnNumber,
            String name,
            String label,
            String dataType,
            Boolean identifiableInformation
    ) {
        public AudienceColumn withColumnNumber(int number) {
            return new AudienceColumn(number, name, label, dataType, identifiableInformation);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FileTransferLocation(String signedURL, String expiresTimeStamp) {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record AudienceUploadRequest(String name, String audienceId, String fileLocation, boolean headerRowIncluded) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AudienceUploadResponse(String audienceId, String historyId, String status, String statusMessage) {
    }
}
