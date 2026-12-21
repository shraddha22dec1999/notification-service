package com.mishcon.portal.notification;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "notifications")
public class Notification {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;
    String recipient;
    String subject;
    @Column(length = 2000)
    String body;
    String requestId;
    boolean approvalRequired;
    Instant createdAt = Instant.now();
    boolean read;
    /** The Kafka event this came from. Unique, so a redelivered event is not stored twice. */
    @Column(unique = true)
    String eventId;

    protected Notification() {}

    Notification(String eventId, String recipient, String subject, String body,
                  String requestId, boolean approvalRequired) {
        this.eventId = eventId;
        this.recipient = recipient;
        this.subject = subject;
        this.body = body;
        this.requestId = requestId;
        this.approvalRequired = approvalRequired;
    }
}
