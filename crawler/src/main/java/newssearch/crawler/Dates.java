package newssearch.crawler;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

/** Reads the date formats found in feeds and pages. */
final class Dates {

    private Dates() {}

    /** Null if there is no understandable date. */
    static Instant parse(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        String value = text.strip();
        try {
            if (Character.isLetter(value.charAt(0))) {
                return ZonedDateTime.parse(value.replaceFirst("(UTC|UT|Z)$", "GMT"), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            }
            if (value.length() == 10) {
                return LocalDate.parse(value).atStartOfDay(ZoneOffset.UTC).toInstant();
            }
            // Many sites write +0000 where the standard requires +00:00.
            return OffsetDateTime.parse(value.replaceFirst("([+-]\\d{2})(\\d{2})$", "$1:$2")).toInstant();
        } catch (DateTimeException e) {
            return null;
        }
    }
}
