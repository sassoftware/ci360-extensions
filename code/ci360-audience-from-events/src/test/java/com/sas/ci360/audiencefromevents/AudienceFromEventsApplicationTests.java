package com.sas.ci360.audiencefromevents;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
		"ci360.gatewayHost=gw.example.com",
		"ci360.tenantId=tenant",
		"ci360.clientSecret=secret",
		"ci360.agent-autostart=false",
		"audience.api-username=user",
		"audience.api-secret=secret",
		"spring.datasource.url=jdbc:sqlite:file::memory:?cache=shared"
})
class AudienceFromEventsApplicationTests {

	@Test
	void contextLoads() {
	}

}
