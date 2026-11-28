package com.kafkacourse.common;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * One click on the website. A Java record is a short way to write a class
 * that only holds data. Jackson turns it into JSON like this:
 * {"user_id":"user-501","event_type":"search","event_time":1.7e9}
 */
public record ClickEvent(
        @JsonProperty("user_id") String userId,
        @JsonProperty("event_type") String eventType,
        @JsonProperty("event_time") double eventTime) {
}