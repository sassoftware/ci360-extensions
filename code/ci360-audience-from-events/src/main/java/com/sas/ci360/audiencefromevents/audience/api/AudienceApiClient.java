package com.sas.ci360.audiencefromevents.audience.api;

import com.sas.ci360.audiencefromevents.CI360Properties;
import com.sas.ci360.audiencefromevents.audience.AudienceProperties;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiModels.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.net.URI;
import java.time.Clock;
import java.util.List;
import java.util.Optional;

/**
 * Client for the CI360 Marketing Audience REST API. Requests are authorized with a temporary access token
 * ({@link AccessTokenProvider}) obtained with the CI360 API credential {@code audience.api-username}/{@code api-secret}.
 * <p>
 * See <a href="https://support.sas.com/documentation/onlinedoc/ci/ci360-apis/marketingAudience/v1/openapi.json">...</a>
 */
@Component
public class AudienceApiClient {

    private static final int PAGE_SIZE = 100;

    private final AccessTokenProvider tokens;
    private final RestClient api;
    private final RestClient upload;

    @Autowired
    public AudienceApiClient(RestClient.Builder builder,
                             AudienceProperties properties,
                             CI360Properties ci360) {
        this(builder, properties, ci360.gatewayHost(), ci360.tenantId(), ci360.clientSecret(), Clock.systemUTC());
    }

    AudienceApiClient(RestClient.Builder builder, AudienceProperties properties, String gatewayHost,
                      String tenantId, String clientSecret, Clock clock) {
        this.tokens = new AccessTokenProvider(builder.clone().baseUrl("https://" + gatewayHost).build(),
                tenantId, clientSecret, properties.apiUsername(), properties.apiSecret(), clock);
        this.api = builder.clone()
                .baseUrl("https://" + gatewayHost + "/marketingAudience")
                .defaultHeaders(h -> h.setAccept(List.of(MediaType.APPLICATION_JSON)))
                .requestInterceptor(this::authorize)
                .build();
        // the signed upload URL must not get the bearer token (nor a base URL)
        this.upload = builder.clone().build();
    }

    /** Adds the access token; if it is rejected (401), requests a new one and repeats the request once. */
    private ClientHttpResponse authorize(HttpRequest request, byte[] body, ClientHttpRequestExecution execution)
            throws IOException {
        String token = tokens.get();
        request.getHeaders().setBearerAuth(token);
        ClientHttpResponse response = execution.execute(request, body);
        if (response.getStatusCode().value() != HttpStatus.UNAUTHORIZED.value()) {
            return response;
        }
        response.close();
        tokens.invalidate(token);
        request.getHeaders().setBearerAuth(tokens.get());
        return execution.execute(request, body);
    }

    public Optional<AudienceSummary> findByName(String name) {
        for (int start = 0; ; start += PAGE_SIZE) {
            final int offset = start;
            AudienceCollection page = api.get()
                    .uri(u -> u.path("/audiences")
                            .queryParam("name", name)
                            .queryParam("start", offset)
                            .queryParam("limit", PAGE_SIZE)
                            .build())
                    .retrieve()
                    .body(AudienceCollection.class);
            if (page == null || page.items() == null || page.items().isEmpty()) {
                return Optional.empty();
            }
            // the name filter is not guaranteed to be an exact match
            Optional<AudienceSummary> match = page.items().stream().filter(a -> name.equals(a.name())).findFirst();
            if (match.isPresent() || offset + page.items().size() >= page.count()) {
                return match;
            }
        }
    }

    /** The audience definition, or empty if no audience with this ID exists (anymore). */
    public Optional<AudienceDefinition> get(String audienceId) {
        try {
            return Optional.ofNullable(
                    api.get().uri("/audiences/{id}", audienceId).retrieve().body(AudienceDefinition.class));
        } catch (HttpClientErrorException.NotFound e) {
            return Optional.empty();
        }
    }

    public AudienceDefinition create(AudienceDefinitionBody body) {
        return api.post().uri("/audiences")
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .body(AudienceDefinition.class);
    }

    public AudienceDefinition update(String audienceId, AudienceDefinitionBody body) {
        return api.put().uri("/audiences/{id}", audienceId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .body(AudienceDefinition.class);
    }

    /** Uploads the CSV to a temporary location and triggers the import into the audience. */
    public AudienceUploadResponse uploadData(String audienceId, String uploadName, byte[] csv) {
        FileTransferLocation location = api.post().uri("/audiences/fileTransferLocation")
                .retrieve()
                .body(FileTransferLocation.class);
        if (location == null || location.signedURL() == null) {
            throw new IllegalStateException("No signed upload URL returned for audience " + audienceId);
        }

        // URI.create: the pre-signed URL must be sent exactly as returned (no re-encoding)
        upload.put().uri(URI.create(location.signedURL()))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(csv)
                .retrieve()
                .toBodilessEntity();

        return api.put().uri("/audiences/{id}/data", audienceId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(new AudienceUploadRequest(uploadName, audienceId, location.signedURL(), true))
                .retrieve()
                .body(AudienceUploadResponse.class);
    }

    /** Status of an upload (import) of an audience data file, or empty if CI360 does not know the upload. */
    public Optional<AudienceUploadResponse> getUpload(String audienceId, String historyId) {
        try {
            return Optional.ofNullable(api.get()
                    .uri("/audiences/{id}/history/{historyId}", audienceId, historyId)
                    .retrieve()
                    .body(AudienceUploadResponse.class));
        } catch (HttpClientErrorException.NotFound e) {
            return Optional.empty();
        }
    }
}
