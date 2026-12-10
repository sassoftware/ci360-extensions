package com.sas.ci360.audiencefromevents;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Access point credentials of the CI360 tenant, bound from {@code ci360.*} in application.yaml. They are used by the
 * event stream (agent SDK) and for the Marketing Audience API. All values are required; the application does not
 * start if one is missing or blank.
 */
@ConfigurationProperties(prefix = "ci360")
public record CI360Properties(
        String gatewayHost,
        String tenantId,
        String clientSecret
) {

    public CI360Properties {
        require(gatewayHost, "gatewayHost (GATEWAY_HOST)");
        require(tenantId, "tenantId (TENANT_ID)");
        require(clientSecret, "clientSecret (CLIENT_SECRET)");
    }

    private static void require(String value, String property) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing configuration property ci360." + property);
        }
    }
}
