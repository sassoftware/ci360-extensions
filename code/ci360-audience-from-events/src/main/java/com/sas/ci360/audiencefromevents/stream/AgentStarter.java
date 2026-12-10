package com.sas.ci360.audiencefromevents.stream;

import com.sas.ci360.audiencefromevents.audience.EventBuffer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Starts the CI360 event stream once the application is ready and the SQLite event buffer is reachable.
 * If the buffer is not reachable, the exception aborts the application start, so no events are received
 * that could not be stored.
 */
@Slf4j
@Component
public class AgentStarter {

    private final CI360AgentService agentService;
    private final EventBuffer buffer;
    private final boolean autostart;

    public AgentStarter(CI360AgentService agentService, EventBuffer buffer,
                        @Value("${ci360.agent-autostart}") boolean autostart) {
        this.agentService = agentService;
        this.buffer = buffer;
        this.autostart = autostart;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void startAgent() {
        if (!autostart) {
            log.info("CI360 agent autostart disabled (ci360.agent-autostart=false)");
            return;
        }
        buffer.checkConnection();
        log.info("Event buffer available, starting CI360 agent stream");
        agentService.startAgent();
    }
}
