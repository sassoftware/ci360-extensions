package com.sas.ci360.audiencefromevents.audience;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AttributeNameMatcherTest {

    private final AttributeNameMatcher matcher = new AttributeNameMatcher(
            List.of("SessionId", " cookie.* ", "*_ID", "http.*.sec-ch-ua", "meta.Content-Type", ""));

    @Test
    void matchesExactNamesCaseInsensitive() {
        assertThat(matcher.matches("sessionid")).isTrue();
        assertThat(matcher.matches("SESSIONID")).isTrue();
        assertThat(matcher.matches("session")).isFalse();
        assertThat(matcher.matches("meta.content-type")).isTrue();
    }

    @Test
    void matchesPrefixPatterns() {
        assertThat(matcher.matches("cookie._ga")).isTrue();
        assertThat(matcher.matches("Cookie._SI_DID_1.0bf01df3da00013a3a2cacaa")).isTrue();
        assertThat(matcher.matches("cookie.")).isTrue();
        assertThat(matcher.matches("cookie")).isFalse();
        assertThat(matcher.matches("xcookie.a")).isFalse();
    }

    @Test
    void matchesWildcardsElsewhere() {
        assertThat(matcher.matches("datahub_id")).isTrue();
        assertThat(matcher.matches("_id")).isTrue();
        assertThat(matcher.matches("guid")).isFalse();
        assertThat(matcher.matches("http.request.header.sec-ch-ua")).isTrue();
        assertThat(matcher.matches("http.request.header.sec-ch-ua-mobile")).isFalse();
    }

    @Test
    void treatsRegexCharactersLiterally() {
        AttributeNameMatcher dots = new AttributeNameMatcher(List.of("a.b*c"));
        assertThat(dots.matches("a.bxc")).isTrue();
        assertThat(dots.matches("axbxc")).isFalse();
        assertThat(new AttributeNameMatcher(List.of("*")).matches("anything")).isTrue();
        assertThat(new AttributeNameMatcher(List.of()).matches("anything")).isFalse();
    }
}
