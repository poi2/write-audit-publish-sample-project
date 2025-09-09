package com.pochitto.audit.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.time.LocalDateTime;

public class RequestEvent implements Serializable {
    @JsonProperty("event_id")
    private String eventId;
    
    @JsonProperty("request_id")
    private String requestId;
    
    @JsonProperty("event_type")
    private String eventType;
    
    @JsonProperty("payload")
    private RequestPayload payload;
    
    @JsonProperty("user_id")
    private String userId;
    
    @JsonProperty("created_at")
    private String createdAt;

    // Constructors
    public RequestEvent() {}

    public RequestEvent(String eventId, String requestId, String eventType, 
                       RequestPayload payload, String userId, String createdAt) {
        this.eventId = eventId;
        this.requestId = requestId;
        this.eventType = eventType;
        this.payload = payload;
        this.userId = userId;
        this.createdAt = createdAt;
    }

    // Getters and Setters
    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }

    public String getRequestId() { return requestId; }
    public void setRequestId(String requestId) { this.requestId = requestId; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public RequestPayload getPayload() { return payload; }
    public void setPayload(RequestPayload payload) { this.payload = payload; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getCreatedAt() { return createdAt; }
    public void setCreatedAt(String createdAt) { this.createdAt = createdAt; }

    @Override
    public String toString() {
        return "RequestEvent{" +
                "eventId='" + eventId + '\'' +
                ", requestId='" + requestId + '\'' +
                ", eventType='" + eventType + '\'' +
                ", payload=" + payload +
                ", userId='" + userId + '\'' +
                ", createdAt='" + createdAt + '\'' +
                '}';
    }
}