# audience-from-events

An agent for **SAS Customer Intelligence 360 (CI360)** that consumes events from the CI360 event stream, buffers them locally and periodically loads them into CI360 **upload audiences**.

Spring Boot 4.2 · Java 25 · Maven · SQLite

## How it works

```
CI360 event stream ──► EventCollector ──► EventBuffer (SQLite) ──► AudienceLoader ──► Marketing Audience API
     (websocket)        filter / reduce       persistent          every flush-interval   definition, CSV upload, import
```

### 1. Receiving events

- `stream.AgentStarter` starts the CI360 stream on `ApplicationReadyEvent`, after checking that the SQLite buffer is reachable. Set `ci360.agent-autostart=false` to disable it (done in tests).
- `stream.CI360AgentService` runs the stream in **synchronous mode**: the SDK acknowledges an event only after `processEvent()` has stored it.
  - Buffer error → `false` → the event is redelivered.
  - Unparseable event → dropped (acknowledged with `true`).
- If the stream closes, it reconnects after 15 s.
- Every 10,000 events the throughput is logged (`stream.EventThroughputStats`): events/s and per-event time for collecting, for the whole `processEvent` and idle time waiting for the next event.
- On shutdown the stream is stopped first. The application then waits (max. 30 s) until no database connection is active before the datasource closes.

### 2. Preparing events

`audience.EventCollector`:

- drops attributes listed in `audience.ignored-attributes` (case-insensitive, `*` wildcards; exact names and `prefix*` patterns are matched especially fast),
- drops events without the identity attribute,
- reduces duplicate spellings of an attribute (names equal ignoring case and `_`, e.g. `taskId` / `task_id`) to one: the identity attribute, else the snake_case one, else the first,
- keeps at most `audience.max-attributes` attributes (default 30, first in event order, identity always kept; a warning is logged once per event name and dropped set).

### 3. Buffering

`audience.EventBuffer` stores events in the SQLite file `audience-event-buffer.db` (table `buffered_event`, WAL mode). Buffered events survive restarts.

### 4. Loading into audiences

`audience.AudienceLoader` runs every `audience.flush-interval`:

1. Groups buffered events by audience name (`audience.name-template`, optional `{eventName}` placeholder → one audience per event type).
2. Creates the audience definition if missing, or adds new columns.
3. Uploads a CSV via a signed URL and triggers the import.
4. Checks the import status 3 s after the uploads and again on every following run:
   - **success** → events are deleted from the buffer,
   - **failure** → events are pending again and re-uploaded,
   - **running** → no new upload into that audience in this run.

**Column types** of new columns are derived from the values:

| Values                                                             | Type        |
|--------------------------------------------------------------------|-------------|
| all `true` / `false`                                               | `logical`   |
| all date+time, or 13-digit epoch millis (years 2001–2100)          | `datetime` (written in `audience.datetime-format`, UTC) |
| anything else                                                      | `character` |

Existing column types are never changed. Values that do not fit a `logical` / `datetime` column are written empty.

### Authentication

`audience.api.AudienceApiClient` calls the Marketing Audience API at `https://<gatewayHost>/marketingAudience`. Requests carry a temporary access token from `audience.api.AccessTokenProvider`:

- requested via `POST https://<gatewayHost>/token`, authorized with the static JWT built from `ci360.tenantId` / `ci360.clientSecret`, using `grant_type=password` and the CI360 API credential (`audience.api-username` / `audience.api-secret`),
- cached and renewed 5 minutes before it expires,
- on a `401` renewed once and the request repeated.

## Prerequisites

- JDK 25
- A CI360 tenant with
  - an **access point** (gateway host, tenant ID, client secret) for the event stream,
  - an **API credential** (*Administration > Data and Integrations > API Credentials*) for the Marketing Audience API.

## Build

Use the Maven wrapper (`./mvnw` in Git Bash, `mvnw.cmd` in PowerShell/cmd).

### CI360 agent SDK (one-time)

The dependency `com.sas.mkt.agent:mkt-agent-sdk-jar` is not available in any public Maven repository. Install it into your local `~/.m2` with the `sdk-install` profile:

```bash
./mvnw -Psdk-install initialize
```

This downloads the SDK zip from the CI360 EU gateway, unpacks it to `target/mkt-agent-sdk-temp/` and installs the SDK jar and pom. Run it once before the first build, and again to pick up a newer SDK version. `mvn clean` removes the unpacked files, but the installed artifact stays in `~/.m2`.

Tip: the unpacked SDK (`target/mkt-agent-sdk-temp/<version>/`) also contains `doc/`, `config/` and sample agents, useful as API reference.

### Build and test

```bash
./mvnw clean package                                          # build + run tests
./mvnw test                                                   # run all tests
./mvnw test -Dtest=AudienceLoaderTest                         # single test class
./mvnw test -Dtest=AudienceFromEventsApplicationTests#contextLoads   # single test method
```

## Configuration

All settings live in `src/main/resources/application.yaml`, where each one is commented. Credentials are passed as environment variables. All of them are required: the application does not start if one is missing or blank.

| Environment variable    | Property                 | Description                                   |
|-------------------------|--------------------------|-----------------------------------------------|
| `GATEWAY_HOST`          | `ci360.gatewayHost`      | CI360 gateway host, e.g. `extapigwservice-eu-prod.ci360.sas.com` |
| `TENANT_ID`             | `ci360.tenantId`         | Tenant ID of the access point                 |
| `CLIENT_SECRET`         | `ci360.clientSecret`     | Client secret of the access point             |
| `AUDIENCE_API_USERNAME` | `audience.api-username`  | Username of the API credential                |
| `AUDIENCE_API_SECRET`   | `audience.api-secret`    | Secret of the API credential                  |

Other important settings:

| Property                           | Default               | Description |
|------------------------------------|-----------------------|-------------|
| `ci360.agent-autostart`            | `true`                | Open the event stream on startup |
| `audience.flush-interval`          | `5h`                  | How often buffered events are loaded (e.g. `15m`, `1h`, `1d`) |
| `audience.name-template`           | `CI360 Events`        | Audience name; `{eventName}` creates one audience per event type |
| `audience.description`             | see yaml              | Description of newly created audience definitions |
| `audience.expiration`              | `30`                  | Days until the audience expires |
| `audience.identity-type`           | `subject_id`          | CI360 identity type of the audience |
| `audience.identity-attribute`      | `subject_id`          | Event attribute holding the identity value |
| `audience.identifiable-attributes` | `[]`                  | Attributes whose columns are marked as PII |
| `audience.ignored-attributes`      | see yaml              | Attributes not loaded (`*` wildcards; quote patterns starting with `*`) |
| `audience.max-attributes`          | `30`                  | Maximum number of attributes per event |
| `audience.datetime-format`         | `yyyy-MM-dd HH:mm:ss` | Format of `datetime` values in the CSV (UTC) |

The application does not start if a required `audience.*` value is missing.

> **PII:** Columns without `identifiableInformation` can be previewed via the CI 360 UI. List every attribute containing personal data in `audience.identifiable-attributes` (or exclude it via `audience.ignored-attributes`).

### Profiles

Environment-specific settings can be placed in `src/main/resources/application-<profile>.yaml`. These files are excluded via `.gitignore` so that credentials are not committed.

## Running

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

or as a jar:

```bash
java -jar target/audience-from-events-*.jar --spring.profiles.active=local
```

(`sqlite-jdbc` needs native access; the jar manifest already enables it, so no extra JVM flag is required.)

## Project structure

Base package: `com.sas.ci360.audiencefromevents`

```
stream/          event stream: AgentStarter, CI360AgentService, CI360Config, EventThroughputStats
audience/        preparation, buffer and upload: EventCollector, EventBuffer, AudienceLoader,
│                AttributeNameMatcher, AttributeTypes, ColumnNames, UploadStatus, AudienceProperties
└── api/         Marketing Audience API: AudienceApiClient, AccessTokenProvider, AudienceApiModels
```
