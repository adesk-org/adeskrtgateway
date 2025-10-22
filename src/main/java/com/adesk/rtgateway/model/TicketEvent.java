package com.adesk.rtgateway.model;

public record TicketEvent(String type, // e.g. "ticket.created", "ticket.updated"
                String tenantId, // required for routing to the right SSE channel
                Ticket ticket // minimal ticket payload
) {
}
