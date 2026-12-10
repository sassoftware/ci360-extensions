package com.sas.ci360.audiencefromevents.audience;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Case-insensitive matcher for attribute names. A pattern is an exact name or contains {@code *} as wildcard
 * for any number of characters (e.g. {@code cookie.*}, {@code *_id}, {@code http.*.sec-ch-ua}).
 * <p>
 * Exact names are looked up in a hash set, {@code prefix*} patterns are checked with {@code startsWith};
 * only patterns with a wildcard elsewhere use a (precompiled) regular expression.
 */
public final class AttributeNameMatcher {

    private final Set<String> names = new HashSet<>();
    private final List<String> prefixes = new ArrayList<>();
    private final List<Pattern> patterns = new ArrayList<>();

    public AttributeNameMatcher(Collection<String> patterns) {
        for (String p : patterns) {
            String pattern = p == null ? "" : p.trim().toLowerCase(Locale.ROOT);
            if (pattern.isEmpty()) {
                continue;
            }
            int wildcard = pattern.indexOf('*');
            if (wildcard < 0) {
                names.add(pattern);
            } else if (wildcard == pattern.length() - 1) {
                prefixes.add(pattern.substring(0, wildcard));
            } else {
                this.patterns.add(toRegex(pattern));
            }
        }
    }

    public boolean matches(String attributeName) {
        String name = attributeName.toLowerCase(Locale.ROOT);
        if (names.contains(name)) {
            return true;
        }
        for (String prefix : prefixes) {
            if (name.startsWith(prefix)) {
                return true;
            }
        }
        for (Pattern pattern : patterns) {
            if (pattern.matcher(name).matches()) {
                return true;
            }
        }
        return false;
    }

    private static Pattern toRegex(String pattern) {
        String[] parts = pattern.split("\\*", -1);
        StringBuilder regex = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                regex.append(".*");
            }
            if (!parts[i].isEmpty()) {
                regex.append(Pattern.quote(parts[i]));
            }
        }
        return Pattern.compile(regex.toString());
    }
}
