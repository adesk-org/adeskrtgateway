package com.adesk.rtgateway.http;

import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import com.adesk.rtgateway.model.TicketEvent;
import com.adesk.rtgateway.realtime.TenantEventBus;
import jakarta.validation.constraints.NotBlank;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping
@CrossOrigin // allow your UI origin in prod
public class StreamController {

    private final TenantEventBus bus;

    public StreamController(TenantEventBus bus) {
        this.bus = bus;
    }

    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<TicketEvent>> stream(@RequestParam @NotBlank String tenantId,
            @RequestHeader(value = "Authorization", required = false) String auth // TODO validate
    ) {
        // TODO: validate JWT in Authorization and enforce tenant scoping.
        return bus.streamForTenant(tenantId).map(
                evt -> ServerSentEvent.<TicketEvent>builder().event(evt.type()).data(evt).build())
                .doOnSubscribe(sub -> {
                    // optional: metrics, connection count, rate limits
                });
    }
}
