package com.adesk.rtgateway.realtime;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import com.adesk.rtgateway.model.TicketEvent;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

public class TenantEventBus {
    // one hot stream per tenant
    private final Map<String, Sinks.Many<TicketEvent>> sinks = new ConcurrentHashMap<>();

    public void publish(TicketEvent event) {
        if (event == null || event.tenantId() == null)
            return;
        var sink = sinks.computeIfAbsent(event.tenantId(),
                __ -> Sinks.many().multicast().onBackpressureBuffer(1024, false));
        sink.tryEmitNext(event);
    }

    public Flux<TicketEvent> streamForTenant(String tenantId) {
        var sink = sinks.computeIfAbsent(tenantId,
                __ -> Sinks.many().multicast().onBackpressureBuffer(1024, false));
        // add a lightweight heartbeat so clients can detect liveness
        var heartbeat = Flux.interval(Duration.ofSeconds(20))
                .map(i -> new TicketEvent("heartbeat", tenantId, null));
        return sink.asFlux().mergeWith(heartbeat);
    }
}
