package com.sas.ci360.audiencefromevents;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNoException;

class CI360PropertiesTest {

    @Test
    void acceptsCompleteCredentials() {
        assertThatNoException().isThrownBy(() -> new CI360Properties("gw.example.com", "tenant", "secret"));
    }

    @Test
    void rejectsMissingOrBlankValues() {
        assertThatIllegalArgumentException().isThrownBy(() -> new CI360Properties("", "tenant", "secret"))
                .withMessageContaining("ci360.gatewayHost");
        assertThatIllegalArgumentException().isThrownBy(() -> new CI360Properties("gw.example.com", null, "secret"))
                .withMessageContaining("ci360.tenantId");
        assertThatIllegalArgumentException().isThrownBy(() -> new CI360Properties("gw.example.com", "tenant", " "))
                .withMessageContaining("ci360.clientSecret");
    }
}
