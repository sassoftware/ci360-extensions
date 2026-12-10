package com.sas.ci360.audiencefromevents.audience;

import java.util.Locale;

/**
 * Maps event attribute names to audience column names (lowercase, letters/digits/underscore, no leading digit),
 * as recommended by the Audience API. The original attribute name is used as the column label.
 */
final class ColumnNames {

    private ColumnNames() {
    }

    static String of(String attributeName) {
        String name = attributeName.trim().toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
        if (name.isEmpty() || Character.isDigit(name.charAt(0))) {
            name = "e_" + name;
        }
        return name;
    }
}
