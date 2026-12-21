package com.mishcon.portal.notification;

import java.time.Instant;
import java.util.List;
import org.springframework.web.bind.annotation.*;

/** What a person sees in the portal. Notifications arrive from Kafka ({@link NotificationEventListener}). */
@RestController
public class NotificationController {
    private final NotificationRepository repo;

    public NotificationController(NotificationRepository repo) {
        this.repo = repo;
    }

    public record View(long id, String subject, String body, Instant createdAt, boolean read,
                       String requestId, boolean approvalRequired) {}

    @GetMapping("/api/v1/notifications")
    public List<View> mine(@RequestHeader("X-User") String user) {
        return repo.findByRecipientOrderByIdDesc(user).stream().map(NotificationController::view).toList();
    }

    @PostMapping("/api/v1/notifications/{id}/read")
    public View markRead(@PathVariable long id, @RequestHeader("X-User") String user) {
        Notification n = repo.findById(id).filter(x -> x.recipient.equals(user))
                .orElseThrow(() -> com.mishcon.portal.common.ApiException.notFound("Notification"));
        n.read = true;
        return view(repo.save(n));
    }

    private static View view(Notification n) {
        return new View(n.id, n.subject, n.body, n.createdAt, n.read, n.requestId, n.approvalRequired);
    }
}
