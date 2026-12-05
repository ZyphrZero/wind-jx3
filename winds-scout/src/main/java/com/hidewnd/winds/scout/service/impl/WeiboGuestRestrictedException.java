package com.hidewnd.winds.scout.service.impl;

import java.time.Clock;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/** 上游限制游客访问后，整个游客队列一起等待。 */
final class WeiboGuestRestrictedException extends RuntimeException {
    final Instant retryAfter;

    WeiboGuestRestrictedException(Instant retryAfter) {
        super("微博游客访问受限");
        this.retryAfter = retryAfter;
    }

    static Instant retryAfter(String value, Clock clock) {
        if (value == null) return null;
        try {
            return value.matches("[0-9]{1,10}") ? clock.instant().plusSeconds(Long.parseLong(value))
                    : ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
        } catch (DateTimeParseException ignored) {
            return null;
        }
    }
}
