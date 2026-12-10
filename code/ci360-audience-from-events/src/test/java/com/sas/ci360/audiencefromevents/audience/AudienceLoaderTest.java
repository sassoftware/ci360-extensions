package com.sas.ci360.audiencefromevents.audience;

import com.sas.ci360.audiencefromevents.CI360Properties;
import com.sas.ci360.audiencefromevents.audience.api.AudienceApiClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.json.JsonMapper;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.client.ExpectedCount.once;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class AudienceLoaderTest {

    private static final String API = "https://gw.example.com/marketingAudience";
    private static final String SIGNED_URL = "https://upload.example.com/transfers/abc?X-Amz-Signature=x%2By";

    private final AudienceProperties properties = new AudienceProperties(Duration.ofHours(1), "Events {eventName}",
            "desc", 30, "subject_id", "subject_id", List.of("Page"), List.of("Secret"), "yyyy-MM-dd HH:mm:ss", "user", "secret", null);

    private MockRestServiceServer server;
    private EventBuffer buffer;
    private AudienceLoader loader;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder();
        server = MockRestServiceServer.bindTo(builder).build();
        AudienceApiClient client = new AudienceApiClient(builder, properties,
                new CI360Properties("gw.example.com", "tenant", "secret"));
        buffer = new EventBuffer(JdbcClient.create(new SingleConnectionDataSource("jdbc:sqlite::memory:", true)),
                JsonMapper.builder().build());
        loader = new AudienceLoader(buffer, client, properties, Duration.ZERO);
        // first API call of each test requests the access token (cached for the rest of the test)
        server.expect(once(), requestTo("https://gw.example.com/token")).andExpect(method(HttpMethod.POST))
                .andRespond(withSuccess("{\"access_token\":\"tok\",\"token_type\":\"bearer\",\"expires_in\":43200}",
                        MediaType.APPLICATION_JSON));
    }

    @Test
    void createsDefinitionAndUploadsCsv() {
        buffer.add("Events click", attrs("subject_id", "s1", "page", "a,b"));
        buffer.add("Events click", attrs("subject_id", "s2", "channelType", "web"));

        server.expect(once(), requestTo(API + "/audiences?name=Events%20click&start=0&limit=100"))
                .andExpect(header("Authorization", "Bearer tok"))
                .andRespond(withSuccess("{\"start\":0,\"count\":0,\"items\":[]}", MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences")).andExpect(method(HttpMethod.POST))
                .andExpect(jsonPath("$.name").value("Events click"))
                .andExpect(jsonPath("$.identityType").value("subject_id"))
                .andExpect(jsonPath("$.identityColumnName").value("subject_id"))
                .andExpect(jsonPath("$.dataItems[0].name").value("subject_id"))
                .andExpect(jsonPath("$.dataItems[0].columnNumber").value(1))
                .andExpect(jsonPath("$.dataItems[2].name").value("channeltype"))
                .andExpect(jsonPath("$.dataItems[2].label").value("channelType"))
                .andExpect(jsonPath("$.dataItems[0].identifiableInformation").value(false))
                .andExpect(jsonPath("$.dataItems[1].identifiableInformation").value(true))
                .andExpect(jsonPath("$.dataItems[2].identifiableInformation").value(false))
                .andRespond(withStatus(org.springframework.http.HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON)
                        .body(definition("id1", "subject_id", "page", "channeltype")));
        expectUpload("id1", "subject_id,page,channeltype\r\ns1,\"a,b\",\r\ns2,,web\r\n");

        loader.loadBufferedEvents();

        server.verify();
        // uploaded, but kept until the import is confirmed
        assertThat(buffer.findPending()).isEmpty();
        assertThat(buffer.findAll()).hasSize(2);
        assertThat(buffer.findUploads()).containsExactly(new EventBuffer.PendingUpload("Events click", "id1", "h-id1"));
    }

    @Test
    void addsNewColumnsToExistingDefinition() {
        buffer.add("Events click", attrs("subject_id", "s1", "page", "p", "newAttr", "n"));

        server.expect(once(), requestTo(org.hamcrest.Matchers.startsWith(API + "/audiences?name=")))
                .andRespond(withSuccess("{\"start\":0,\"count\":1,\"items\":[{\"audienceId\":\"id1\",\"name\":\"Events click\"}]}",
                        MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences/id1")).andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess(definition("id1", "subject_id", "page"), MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences/id1")).andExpect(method(HttpMethod.PUT))
                .andExpect(jsonPath("$.dataItems.length()").value(3))
                .andExpect(jsonPath("$.dataItems[2].name").value("newattr"))
                .andExpect(jsonPath("$.dataItems[2].columnNumber").value(3))
                .andRespond(withSuccess(definition("id1", "subject_id", "page", "newattr"), MediaType.APPLICATION_JSON));
        expectUpload("id1", "subject_id,page,newattr\r\ns1,p,n\r\n");

        loader.loadBufferedEvents();

        server.verify();
    }

    @Test
    void createsLogicalAndDatetimeColumns() {
        buffer.add("Events click", attrs("subject_id", "s1", "flag", "true", "ts", "2026-12-02T10:31:05Z", "mixed", "true"));
        buffer.add("Events click", attrs("subject_id", "s2", "flag", "False", "ts", "", "mixed", "x"));

        server.expect(once(), requestTo(org.hamcrest.Matchers.startsWith(API + "/audiences?name=")))
                .andRespond(withSuccess("{\"start\":0,\"count\":0,\"items\":[]}", MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences")).andExpect(method(HttpMethod.POST))
                .andExpect(jsonPath("$.dataItems[0].dataType").value("character"))
                .andExpect(jsonPath("$.dataItems[1].dataType").value("logical"))
                .andExpect(jsonPath("$.dataItems[2].dataType").value("datetime"))
                .andExpect(jsonPath("$.dataItems[3].dataType").value("character"))
                .andRespond(withStatus(org.springframework.http.HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON)
                        .body(definition("id1", "subject_id:character", "flag:logical", "ts:datetime", "mixed:character")));
        expectUpload("id1", "subject_id,flag,ts,mixed\r\ns1,true,2026-12-02 10:31:05,true\r\ns2,false,,x\r\n");

        loader.loadBufferedEvents();

        server.verify();
    }

    @Test
    void recreatesAudienceDeletedInCi360() {
        // first run: audience is created, its ID is cached
        buffer.add("Events click", attrs("subject_id", "s1"));
        server.expect(once(), requestTo(org.hamcrest.Matchers.startsWith(API + "/audiences?name=")))
                .andRespond(withSuccess("{\"start\":0,\"count\":0,\"items\":[]}", MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences")).andExpect(method(HttpMethod.POST))
                .andRespond(withStatus(org.springframework.http.HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON)
                        .body(definition("id1", "subject_id")));
        expectUpload("id1", "subject_id\r\ns1\r\n");
        loader.loadBufferedEvents();
        server.verify();
        server.reset();

        // second run: cached audience was deleted in CI360 -> look up by name again and re-create
        buffer.add("Events click", attrs("subject_id", "s2"));
        expectImportStatus("id1", "h-id1", "COMPLETE");
        server.expect(once(), requestTo(API + "/audiences/id1")).andExpect(method(HttpMethod.GET))
                .andRespond(withStatus(org.springframework.http.HttpStatus.NOT_FOUND));
        server.expect(once(), requestTo(org.hamcrest.Matchers.startsWith(API + "/audiences?name=")))
                .andRespond(withSuccess("{\"start\":0,\"count\":0,\"items\":[]}", MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences")).andExpect(method(HttpMethod.POST))
                .andRespond(withStatus(org.springframework.http.HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON)
                        .body(definition("id2", "subject_id")));
        expectUpload("id2", "subject_id\r\ns2\r\n");
        loader.loadBufferedEvents();

        server.verify();
        // first upload confirmed and removed, second one waits for its import
        assertThat(buffer.findUploads()).containsExactly(new EventBuffer.PendingUpload("Events click", "id2", "h-id2"));
        assertThat(buffer.findAll()).hasSize(1);
    }

    @Test
    void deletesEventsWhenImportCompletesRightAfterUpload() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        expectExistingAudience("id1", "subject_id");
        expectUpload("id1", "subject_id\r\ns1\r\n", "h1", "COMPLETE");

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findAll()).isEmpty();
    }

    @Test
    void uploadsAgainWhenImportFailsRightAfterUpload() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        expectExistingAudience("id1", "subject_id");
        expectUpload("id1", "subject_id\r\ns1\r\n", "h1", "FILE_INVALID_FORMAT");

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findUploads()).isEmpty();
        assertThat(buffer.findPending()).hasSize(1);
    }

    @Test
    void checksAgainNextRunWhenUploadIsNotYetKnown() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        expectExistingAudience("id1", "subject_id");
        expectUpload("id1", "subject_id\r\ns1\r\n", "h1", null);

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findUploads()).containsExactly(new EventBuffer.PendingUpload("Events click", "id1", "h1"));
    }

    @Test
    void keepsEventsWhenUploadFails() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        server.expect(once(), requestTo(org.hamcrest.Matchers.startsWith(API + "/audiences?name=")))
                .andRespond(withStatus(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE));

        loader.loadBufferedEvents();

        assertThat(buffer.findPending()).hasSize(1);
    }

    @Test
    void deletesEventsWhenImportSucceeded() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        buffer.markUploaded(buffer.findAll(), "id1", "h1");
        expectImportStatus("id1", "h1", "COMPLETE");

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findAll()).isEmpty();
    }

    @Test
    void uploadsEventsAgainWhenImportFailed() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        buffer.markUploaded(buffer.findAll(), "id1", "h1");
        buffer.add("Events click", attrs("subject_id", "s2"));
        expectImportStatus("id1", "h1", "FILE_INVALID_FORMAT");
        expectExistingAudience("id1", "subject_id");
        // failed events and new events are uploaded together
        expectUpload("id1", "subject_id\r\ns1\r\ns2\r\n", "h2");

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findUploads()).containsExactly(new EventBuffer.PendingUpload("Events click", "id1", "h2"));
        assertThat(buffer.findAll()).hasSize(2);
    }

    @Test
    void uploadsEventsAgainWhenImportIsUnknown() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        buffer.markUploaded(buffer.findAll(), "id1", "h1");
        server.expect(once(), requestTo(API + "/audiences/id1/history/h1"))
                .andRespond(withStatus(org.springframework.http.HttpStatus.NOT_FOUND));
        expectExistingAudience("id1", "subject_id");
        expectUpload("id1", "subject_id\r\ns1\r\n", "h2");

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findUploads()).containsExactly(new EventBuffer.PendingUpload("Events click", "id1", "h2"));
    }

    @Test
    void newEventsWaitWhileImportIsRunning() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        buffer.markUploaded(buffer.findAll(), "id1", "h1");
        buffer.add("Events click", attrs("subject_id", "s2"));
        expectImportStatus("id1", "h1", "IDENTITY_RESOLUTION_STARTED");

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findUploads()).containsExactly(new EventBuffer.PendingUpload("Events click", "id1", "h1"));
        assertThat(buffer.findPending()).hasSize(1);
    }

    @Test
    void deletesEventsWhenNoHistoryIdIsReturned() {
        buffer.add("Events click", attrs("subject_id", "s1"));
        expectExistingAudience("id1", "subject_id");
        expectUpload("id1", "subject_id\r\ns1\r\n", null);

        loader.loadBufferedEvents();

        server.verify();
        assertThat(buffer.findAll()).isEmpty();
    }

    private void expectImportStatus(String audienceId, String historyId, String status) {
        server.expect(once(), requestTo(API + "/audiences/" + audienceId + "/history/" + historyId))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess("{\"audienceId\":\"" + audienceId + "\",\"historyId\":\"" + historyId
                        + "\",\"status\":\"" + status + "\"}", MediaType.APPLICATION_JSON));
    }

    private void expectExistingAudience(String audienceId, String... columns) {
        server.expect(once(), requestTo(org.hamcrest.Matchers.startsWith(API + "/audiences?name=")))
                .andRespond(withSuccess("{\"start\":0,\"count\":1,\"items\":[{\"audienceId\":\"" + audienceId
                        + "\",\"name\":\"Events click\"}]}", MediaType.APPLICATION_JSON));
        server.expect(once(), requestTo(API + "/audiences/" + audienceId)).andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess(definition(audienceId, columns), MediaType.APPLICATION_JSON));
    }

    private void expectUpload(String audienceId, String csv) {
        expectUpload(audienceId, csv, "h-" + audienceId);
    }

    /** Upload whose import is still running when its status is queried right after the upload. */
    private void expectUpload(String audienceId, String csv, String historyId) {
        expectUpload(audienceId, csv, historyId, "IDENTITY_RESOLUTION_STARTED");
    }

    /** Upload followed by the status query of its import ({@code importStatus}; null = upload unknown to CI360). */
    private void expectUpload(String audienceId, String csv, String historyId, String importStatus) {
        server.expect(once(), requestTo(API + "/audiences/fileTransferLocation")).andExpect(method(HttpMethod.POST))
                .andRespond(withStatus(org.springframework.http.HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"signedURL\":\"" + SIGNED_URL + "\"}"));
        server.expect(once(), requestTo(SIGNED_URL)).andExpect(method(HttpMethod.PUT))
                .andExpect(headerDoesNotExist("Authorization"))
                .andExpect(content().string(csv))
                .andRespond(withSuccess());
        server.expect(once(), requestTo(API + "/audiences/" + audienceId + "/data")).andExpect(method(HttpMethod.PUT))
                .andExpect(jsonPath("$.audienceId").value(audienceId))
                .andExpect(jsonPath("$.fileLocation").value(SIGNED_URL))
                .andExpect(jsonPath("$.headerRowIncluded").value(true))
                .andRespond(withStatus(org.springframework.http.HttpStatus.ACCEPTED).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"audienceId\":\"" + audienceId + "\""
                                + (historyId == null ? "" : ",\"historyId\":\"" + historyId + "\"") + "}"));
        if (historyId == null) {
            return;
        }
        if (importStatus == null) {
            server.expect(once(), requestTo(API + "/audiences/" + audienceId + "/history/" + historyId))
                    .andRespond(withStatus(org.springframework.http.HttpStatus.NOT_FOUND));
        } else {
            expectImportStatus(audienceId, historyId, importStatus);
        }
    }

    private static String definition(String id, String... columns) {
        StringBuilder items = new StringBuilder();
        for (String c : columns) {
            if (!items.isEmpty()) items.append(',');
            // "name" or "name:dataType"
            String[] parts = c.split(":");
            String type = parts.length > 1 ? parts[1] : "character";
            items.append("{\"name\":\"").append(parts[0]).append("\",\"label\":\"").append(parts[0])
                    .append("\",\"dataType\":\"").append(type).append("\",\"identifiableInformation\":true}");
        }
        return "{\"audienceId\":\"" + id + "\",\"name\":\"Events click\",\"audienceType\":\"upload\","
                + "\"identityType\":\"subject_id\",\"identityColumnName\":\"subject_id\",\"dataItems\":[" + items + "]}";
    }

    private static Map<String, String> attrs(String... keyValues) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return map;
    }
}
