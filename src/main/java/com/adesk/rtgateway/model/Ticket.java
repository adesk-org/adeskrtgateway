package com.adesk.rtgateway.model;

import java.time.OffsetDateTime;

public record Ticket(String id, String title, String description, String status, String assignee,
                OffsetDateTime created_at, OffsetDateTime updated_at) {
}
