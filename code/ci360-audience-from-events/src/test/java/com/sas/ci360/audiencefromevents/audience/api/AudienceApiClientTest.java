package com.sas.ci360.audiencefromevents.audience.api;

import com.sas.ci360.audiencefromevents.audience.AudienceProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.ExpectedCount.once;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class AudienceApiClientTest {

    private static final String TOKEN_URL = "https://gw.example.com/token";
    private static final String AUDIENCE_URL = "https://gw.example.com/marketingAudience/audiences/id1";
    private static final String AUDIENCE = "{\"audienceId\":\"id1\",\"name\":\"a\"}";

    private final MutableClock clock = new MutableClock(Instant.parse("2026-12-03T10:00:00Z"));
    private MockRestServiceServer server;
    private AudienceApiClient client;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder();
        server = MockRestServiceServer.bindTo(builder).build();
        AudienceProperties properties = new AudienceProperties(Duration.ofHours(1), "Events {eventName}", "d", 30,
                "subject_id", "subject_id", List.of(), List.of(), "yyyy-MM-dd HH:mm:ss", "api-user", "api-secret", null);
        client = new AudienceApiClient(builder, properties, "gw.example.com", "tenant", "secret", clock);
    }

    @Test
    void requestsAccessTokenWithStaticJwtAndApiCredential() {
        server.expect(once(), requestTo(TOKEN_URL)).andExpect(method(HttpMethod.POST))
                .andExpect(header("Authorization", "Bearer " + AccessTokenProvider.createJwt("tenant", "secret")))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_FORM_URLENCODED))
                .andExpect(content().formDataContains(java.util.Map.of(
                        "grant_type", "password", "username", "api-user", "password", "api-secret")))
                .andRespond(token("tok1", 43200));
        expectAudience("tok1");
        expectAudience("tok1");

        client.get("id1");
        client.get("id1");

        server.verify();
    }

    @Test
    void renewsTokenBeforeItExpires() {
        server.expect(once(), requestTo(TOKEN_URL)).andRespond(token("tok1", 3600));
        expectAudience("tok1");
        server.expect(once(), requestTo(TOKEN_URL)).andRespond(token("tok2", 3600));
        expectAudience("tok2");

        client.get("id1");
        clock.advance(Duration.ofMinutes(56));
        client.get("id1");

        server.verify();
    }

    @Test
    void requestsNewTokenAndRepeatsRequestWhenTokenIsRejected() {
        server.expect(once(), requestTo(TOKEN_URL)).andRespond(token("tok1", 43200));
        server.expect(once(), requestTo(AUDIENCE_URL)).andExpect(header("Authorization", "Bearer tok1"))
                .andRespond(withStatus(HttpStatus.UNAUTHORIZED));
        server.expect(once(), requestTo(TOKEN_URL)).andRespond(token("tok2", 43200));
        expectAudience("tok2");

        assertThat(client.get("id1")).isPresent();

        server.verify();
    }

    @Test
    void failsWhenApiCredentialIsRejected() {
        server.expect(once(), requestTo(TOKEN_URL)).andRespond(withStatus(HttpStatus.UNAUTHORIZED));

        assertThatThrownBy(() -> client.get("id1")).isInstanceOf(HttpClientErrorException.Unauthorized.class);
        server.verify();
    }

    private void expectAudience(String token) {
        server.expect(once(), requestTo(AUDIENCE_URL)).andExpect(method(HttpMethod.GET))
                .andExpect(header("Authorization", "Bearer " + token))
                .andRespond(withSuccess(AUDIENCE, MediaType.APPLICATION_JSON));
    }

    private static org.springframework.test.web.client.ResponseCreator token(String token, long expiresIn) {
        return withSuccess("{\"access_token\":\"" + token + "\",\"token_type\":\"bearer\",\"expires_in\":" + expiresIn + "}",
                MediaType.APPLICATION_JSON);
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
