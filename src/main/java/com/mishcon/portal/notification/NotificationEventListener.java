package com.mishcon.portal.notification;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mishcon.portal.common.events.NotificationEvent;
import com.mishcon.portal.common.events.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Stores each {@link NotificationEvent} from Kafka so the portal can show it. To also send email
 * or chat messages, add a sender here (for example JavaMailSender or a Slack webhook) next to the
 * log line. Failures are retried, then parked on portal.notifications.DLT.
 */
@Component
class NotificationEventListener {
    private static final Logger log = LoggerFactory.getLogger(NotificationEventListener.class);

    private final NotificationRepository repo;
    private final ObjectMapper json;

    NotificationEventListener(NotificationRepository repo, ObjectMapper json) {
        this.repo = repo;
        this.json = json;
    }

    @KafkaListener(topics = Topics.NOTIFICATIONS)
    @Transactional
    void on(String payload) throws JsonProcessingException {
        NotificationEvent e = json.readValue(payload, NotificationEvent.class);
        if (blank(e.recipient()) || blank(e.subject()) || blank(e.body())) {
            log.warn("Dropping notification {} without recipient, subject or body", e.eventId());
            return;
        }
        if (e.eventId() != null && repo.existsByEventId(e.eventId())) {
            log.debug("Notification {} already stored", e.eventId());
            return;
        }
        repo.save(new Notification(e.eventId(), e.recipient(), e.subject(), e.body()));
        log.info("Notification for {}: {}", e.recipient(), e.subject());
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }
}
