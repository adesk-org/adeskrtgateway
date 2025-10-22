package com.adesk.rtgateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import com.adesk.rtgateway.realtime.TenantEventBus;

@SpringBootApplication
public class RealtimeGatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(RealtimeGatewayApplication.class, args);
    }

    @Bean
    public TenantEventBus tenantEventBus() {
        return new TenantEventBus();
    }
}
