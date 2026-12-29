package com.gateway_service.security;

import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class GatewaySecurityConfigTest {

    private final GatewaySecurityConfig config = new GatewaySecurityConfig();

    @Test
    void redisRateLimiter_usesUpdatedBurstFriendlyDefaults() {
        RedisRateLimiter limiter = config.redisRateLimiter();
        RedisRateLimiter.Config defaultConfig =
                (RedisRateLimiter.Config) ReflectionTestUtils.getField(limiter, "defaultConfig");

        assertNotNull(defaultConfig);
        assertEquals(20, defaultConfig.getReplenishRate());
        assertEquals(40L, defaultConfig.getBurstCapacity());
        assertEquals(1, defaultConfig.getRequestedTokens());
    }

    @Test
    void userKeyResolver_readsUserHeaderOrFallsBackToAnonymous() {
        KeyResolver resolver = config.userKeyResolver();

        MockServerWebExchange withUser = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/transactions/transfer")
                        .header("user", "alice@bank.com")
                        .build()
        );
        assertEquals("alice@bank.com", resolver.resolve(withUser).block());

        MockServerWebExchange anonymous = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/statements/1234567890").build()
        );
        assertEquals("anonymous", resolver.resolve(anonymous).block());
    }
}
