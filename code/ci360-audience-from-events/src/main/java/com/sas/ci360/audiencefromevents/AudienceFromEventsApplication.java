package com.sas.ci360.audiencefromevents;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class AudienceFromEventsApplication {

	static void main(String[] args) {
		SpringApplication.run(AudienceFromEventsApplication.class, args);
	}

}
