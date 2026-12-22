package com.mishcon.portal.notification;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mishcon.portal.common.events.NotificationEvent;
import com.mishcon.portal.common.events.NotificationResolutionEvent;
import com.mishcon.portal.common.events.Topics;
import java.util.List;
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
        JsonNode root = json.readTree(payload);
        String type = root.path("type").asText();
        if (!type.isBlank()) {
            if (!NotificationResolutionEvent.APPROVAL_RESOLVED.equals(type)) {
                log.warn("Dropping notification event with unknown type {}", type);
                return;
            }
            resolve(json.treeToValue(root, NotificationResolutionEvent.class));
            return;
        }

        NotificationEvent e = json.treeToValue(root, NotificationEvent.class);
        if (blank(e.recipient()) || blank(e.subject()) || blank(e.body())) {
            log.warn("Dropping notification {} without recipient, subject or body", e.eventId());
            return;
        }
        boolean approvalRequired = e.kind() == NotificationEvent.Kind.APPROVAL_REQUIRED;
        if (approvalRequired && blank(e.requestId())) {
            log.warn("Dropping approval notification {} without a request ID", e.eventId());
            return;
        }
        if (e.eventId() != null && repo.existsByEventId(e.eventId())) {
            log.debug("Notification {} already stored", e.eventId());
            return;
        }
        repo.save(new Notification(e.eventId(), e.recipient(), e.subject(), e.body(),
                e.requestId(), approvalRequired));
        log.info("Notification for {}: {}", e.recipient(), e.subject());
    }

    private void resolve(NotificationResolutionEvent event) {
        if (blank(event.recipient()) || blank(event.requestId())) {
            log.warn("Dropping approval resolution {} without recipient or request ID", event.eventId());
            return;
        }
        List<Notification> reminders = repo.findByRecipientAndRequestIdAndApprovalRequiredTrueAndReadFalse(
                event.recipient(), event.requestId());
        reminders.forEach(n -> n.read = true);
        repo.saveAll(reminders);
        log.info("Marked {} approval reminders read for {} on {}",
                reminders.size(), event.recipient(), event.requestId());
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }
}
