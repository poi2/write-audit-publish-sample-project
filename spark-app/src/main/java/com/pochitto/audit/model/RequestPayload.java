package com.pochitto.audit.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;

public class RequestPayload implements Serializable {
    @JsonProperty("book_id")
    private String bookId;
    
    @JsonProperty("book_title")
    private String bookTitle;
    
    @JsonProperty("reason")
    private String reason;
    
    @JsonProperty("reason_code")
    private String reasonCode;
    
    @JsonProperty("message")
    private String message;

    // Constructors
    public RequestPayload() {}

    public RequestPayload(String bookId, String bookTitle, String reason) {
        this.bookId = bookId;
        this.bookTitle = bookTitle;
        this.reason = reason;
    }

    public RequestPayload(String reasonCode, String message) {
        this.reasonCode = reasonCode;
        this.message = message;
    }

    // Getters and Setters
    public String getBookId() { return bookId; }
    public void setBookId(String bookId) { this.bookId = bookId; }

    public String getBookTitle() { return bookTitle; }
    public void setBookTitle(String bookTitle) { this.bookTitle = bookTitle; }

    public String getReason() { return reason; }
    public void setReason(String reason) { this.reason = reason; }

    public String getReasonCode() { return reasonCode; }
    public void setReasonCode(String reasonCode) { this.reasonCode = reasonCode; }

    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }

    @Override
    public String toString() {
        return "RequestPayload{" +
                "bookId='" + bookId + '\'' +
                ", bookTitle='" + bookTitle + '\'' +
                ", reason='" + reason + '\'' +
                ", reasonCode='" + reasonCode + '\'' +
                ", message='" + message + '\'' +
                '}';
    }
}