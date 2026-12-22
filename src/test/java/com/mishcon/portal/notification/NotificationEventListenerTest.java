package com.mishcon.portal.notification;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mishcon.portal.common.events.NotificationEvent;
import com.mishcon.portal.common.events.NotificationResolutionEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers(disabledWithoutDocker = true)
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class NotificationEventListenerTest {
    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired NotificationRepository repo;

    private NotificationEventListener listener;
    private final ObjectMapper json = new ObjectMapper();

    @BeforeEach
    void setUp() {
        listener = new NotificationEventListener(repo, json);
    }

    @Test
    void approvalResolutionReadsOnlyThatRecipientsActionableNotificationsForTheRequest() throws Exception {
        receive(new NotificationEvent("approval-1", null, "request-service", "manpreet",
                "Approval needed", "REQ-1001: access request", "REQ-1001",
                NotificationEvent.Kind.APPROVAL_REQUIRED));
        receive(new NotificationEvent("approval-2", null, "request-service", "manpreet",
                "Approval needed (escalated)", "REQ-1001: access request", "REQ-1001",
                NotificationEvent.Kind.APPROVAL_REQUIRED));
        receive(new NotificationEvent("approval-other-request", null, "request-service", "manpreet",
                "Approval needed", "REQ-1002: access request", "REQ-1002",
                NotificationEvent.Kind.APPROVAL_REQUIRED));
        receive(new NotificationEvent("requester-outcome", null, "request-service", "shraddha",
                "Request approved", "REQ-1001 was approved", "REQ-1001",
                NotificationEvent.Kind.STANDARD));

        receive(new NotificationResolutionEvent(NotificationResolutionEvent.APPROVAL_RESOLVED, "resolved-1",
                null, "request-service", "manpreet", "REQ-1001"));

        assertTrue(notification("approval-1").read);
        assertTrue(notification("approval-2").read);
        assertFalse(notification("approval-other-request").read);
        assertFalse(notification("requester-outcome").read);
    }

    @Test
    void acceptsLegacyNotificationsWithoutApprovalMetadata() throws Exception {
        listener.on("{\"eventId\":\"legacy-1\",\"occurredAt\":null,\"source\":\"provisioning-service\","
                + "\"recipient\":\"shraddha\",\"subject\":\"Access granted\","
                + "\"body\":\"REQ-1001: access granted\"}");

        assertFalse(notification("legacy-1").read);
        assertFalse(notification("legacy-1").approvalRequired);
    }

    private void receive(Object event) throws Exception {
        listener.on(json.writeValueAsString(event));
    }

    private Notification notification(String eventId) {
        return repo.findAll().stream()
                .filter(n -> eventId.equals(n.eventId))
                .findFirst()
                .orElseThrow();
    }
}
