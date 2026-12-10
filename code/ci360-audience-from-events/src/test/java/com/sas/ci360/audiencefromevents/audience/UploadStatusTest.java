package com.sas.ci360.audiencefromevents.audience;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class UploadStatusTest {

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "COMPLETE, SUCCEEDED",
            "success, SUCCEEDED",
            "FILE_INVALID_FORMAT, FAILED",
            "CANCELED, FAILED",
            "UNKNOWN_EXCEPTION, FAILED",
            "IDENTITY_RESOLUTION_STARTED, RUNNING",
            "NULL, RUNNING",
    })
    void classifiesStatus(String status, UploadStatus expected) {
        assertThat(UploadStatus.of(status)).isEqualTo(expected);
    }
}
