package com.adesk.rtgateway.kafka;

import java.time.OffsetDateTime;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import com.adesk.rtgateway.model.Ticket;
import com.adesk.rtgateway.model.TicketEvent;
import com.adesk.rtgateway.realtime.TenantEventBus;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@AllArgsConstructor
public class TicketEventsListener {

    private final ObjectMapper mapper;
    private final TenantEventBus bus;

    /**
     * Expected Kafka message (JSON), exactly as emitted by adeskticketsvc outbox:
     *
     * { "meta": { "eventId": "...", "occurredAt": "2025-10-22T16:20:00Z", "tenantId": "<uuid>",
     * "domain": "ticket", "name": "ticket.updated", "version": 1, "aggregateId": "<ticket-uuid>",
     * "aggregateType": "Ticket" }, "data": { "ticketId": "<uuid>", "title": "...", "status":
     * "OPEN|IN_PROGRESS|RESOLVED|CLOSED", "assignee": "rep-123" | null } }
     */
    @KafkaListener(topics = "ticket.events.v1")
    public void onMessage(ConsumerRecord<String, String> record) {
        try {
            Envelope env = mapper.readValue(record.value(), Envelope.class);
            if (env == null || env.meta == null || env.data == null) {
                log.warn("Skip malformed event: {}", record.value());
                return;
            }
            log.info("eventId=" + env.meta.eventId + " ticketId=" + env.data.ticketId);

            final String type = env.meta.name;
            final String tenantId = env.meta.tenantId;

            // Map the envelope into our internal Ticket (used by SSE/UI).
            // description is not present in your payload -> set null.
            // use meta.occurredAt for timestamps so UI can display recency.
            Ticket ticket = new Ticket(env.data.ticketId, env.data.title, env.data.description,
                    env.data.status, env.data.assignee, env.data.createdAt, env.data.updatedAt);

            TicketEvent evt = new TicketEvent(type, tenantId, ticket);

            log.debug("Publishing SSE event: {}", evt);
            if (tenantId != null) {
                bus.publish(evt);
            } else {
                log.warn("Missing tenantId in meta: {}", record.value());
            }
        } catch (JsonProcessingException e) {
            log.warn("Failed to parse event: {}", e.getMessage());
            log.debug("Offending record: {}", record.value());
        }
    }

    // --- Minimal DTOs that match the outbox envelope shape ---

    static final class Envelope {
        public Meta meta;
        public Data data;
    }

    static final class Meta {
        public String eventId;
        public String occurredAt;
        public String tenantId;
        public String domain;
        public String name;
        public Integer version;
        public String aggregateId;
        public String aggregateType;
    }

    static final class Data {
        public String ticketId;
        public String title;
        public String description;
        public String status;
        public String assignee;
        public OffsetDateTime createdAt;
        public OffsetDateTime updatedAt;
    }
}
