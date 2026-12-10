package com.sas.ci360.audiencefromevents.audience;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import static com.sas.ci360.audiencefromevents.audience.AttributeTypes.*;
import static org.assertj.core.api.Assertions.assertThat;

class AttributeTypesTest {

    private final AttributeTypes types = new AttributeTypes("yyyy-MM-dd HH:mm:ss");

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "true                          | logical",
            "FALSE                         | logical",
            "2026-12-02T10:31:05.123Z      | datetime",
            "2026-12-02T11:31:05+01:00     | datetime",
            "2026-12-02T10:31:05           | datetime",
            "2026-12-02 10:31              | datetime",
            "02.12.2026 10:31:05           | datetime",
            "2026-12-02                    | character",
            "1772033279989                 | datetime",
            "9999999999999                 | character",
            "177203327998                  | character",
            "17720332799890                | character",
            "yes                           | character",
    })
    void detectsType(String value, String expected) {
        assertThat(types.detect(value)).isEqualTo(expected);
    }

    @Test
    void mixedValuesBecomeCharacter() {
        assertThat(merge(merge(null, LOGICAL), LOGICAL)).isEqualTo(LOGICAL);
        assertThat(merge(LOGICAL, null)).isEqualTo(LOGICAL);
        assertThat(merge(LOGICAL, DATETIME)).isEqualTo(CHARACTER);
    }

    @Test
    void convertsValuesToColumnType() {
        assertThat(types.toCsvValue(LOGICAL, "TRUE")).isEqualTo("true");
        assertThat(types.toCsvValue(LOGICAL, "x")).isNull();
        assertThat(types.toCsvValue(DATETIME, "2026-12-02T11:31:05+01:00")).isEqualTo("2026-12-02 10:31:05");
        assertThat(types.toCsvValue(DATETIME, "1772033279989")).isEqualTo("2026-02-25 15:27:59");
        assertThat(types.toCsvValue(DATETIME, "x")).isNull();
        assertThat(types.toCsvValue(CHARACTER, "true")).isEqualTo("true");
    }
}
