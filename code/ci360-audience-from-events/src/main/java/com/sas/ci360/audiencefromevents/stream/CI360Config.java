package com.sas.ci360.audiencefromevents.stream;

import com.sas.ci360.audiencefromevents.CI360Properties;
import com.sas.mkt.agent.sdk.CI360Agent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CI360Config {

    @Bean
    public CI360Agent ci360Agent(CI360Properties ci360) {
        return new CI360Agent(ci360.gatewayHost(), ci360.tenantId(), ci360.clientSecret());
    }
}
