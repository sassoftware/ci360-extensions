package com.sas.ci360.audiencefromevents.audience.api;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.http.MediaType;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.RestClient;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

/**
 * Temporary access token for the CI360 secure APIs (Marketing Audience API).
 * <p>
 * The token is requested with {@code POST https://<gatewayHost>/token}: authorized with the static tenant JWT
 * (from tenant ID and client secret), form parameters {@code grant_type=password} and the user name and secret
 * of a CI360 API credential. It is cached and requested again shortly before it expires or after it was rejected.
 * <p>
 * See <a href="https://go.documentation.sas.com/doc/en/cintcdc/production.a/cintapis/rest-mkt-audience-prereq.htm">...</a>
 */
class AccessTokenProvider {

    /** Lifetime assumed if the response has no {@code expires_in} (CI360 default: 12 hours). */
    static final Duration DEFAULT_LIFETIME = Duration.ofHours(12);
    /** A token is renewed when it expires within this margin. */
    static final Duration RENEW_BEFORE_EXPIRY = Duration.ofMinutes(5);

    private final RestClient tokenClient;
    private final String staticJwt;
    private final String username;
    private final String password;
    private final Clock clock;

    private String token;
    private Instant expiresAt = Instant.MIN;

    AccessTokenProvider(RestClient tokenClient, String tenantId, String clientSecret,
                        String username, String password, Clock clock) {
        this.tokenClient = tokenClient;
        this.staticJwt = createJwt(tenantId, clientSecret);
        this.username = username;
        this.password = password;
        this.clock = clock;
    }

    /** A valid access token; requests a new one if there is none or it is about to expire. */
    synchronized String get() {
        if (token == null || clock.instant().isAfter(expiresAt.minus(RENEW_BEFORE_EXPIRY))) {
            requestToken();
        }
        return token;
    }

    /** Discards the token if it is still the cached one (e.g. after the API rejected it with 401). */
    synchronized void invalidate(String rejected) {
        if (rejected != null && rejected.equals(token)) {
            token = null;
        }
    }

    private void requestToken() {
        MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
        form.add("grant_type", "password");
        form.add("username", username);
        form.add("password", password);

        Instant requestedAt = clock.instant();
        TokenResponse response = tokenClient.post().uri("/token")
                .headers(h -> h.setBearerAuth(staticJwt))
                .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                .body(form)
                .retrieve()
                .body(TokenResponse.class);
        if (response == null || response.accessToken() == null || response.accessToken().isBlank()) {
            throw new IllegalStateException("No access token returned by the CI360 /token endpoint");
        }
        token = response.accessToken();
        expiresAt = requestedAt.plus(response.expiresIn() != null && response.expiresIn() > 0
                ? Duration.ofSeconds(response.expiresIn())
                : DEFAULT_LIFETIME);
    }

    /**
     * Static CI360 JWT: HS256 over {"clientID": tenantId}, keyed with the Base64 encoding of the client secret.
     */
    static String createJwt(String tenantId, String clientSecret) {
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        String header = b64.encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        String payload = b64.encodeToString(("{\"clientID\":\"" + tenantId + "\"}").getBytes(StandardCharsets.UTF_8));
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            byte[] key = Base64.getEncoder().encode(clientSecret.getBytes(StandardCharsets.UTF_8));
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            byte[] signature = mac.doFinal((header + "." + payload).getBytes(StandardCharsets.UTF_8));
            return header + "." + payload + "." + b64.encodeToString(signature);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot create CI360 JWT", e);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record TokenResponse(@JsonProperty("access_token") String accessToken,
                         @JsonProperty("token_type") String tokenType,
                         @JsonProperty("expires_in") Long expiresIn) {
    }
}
