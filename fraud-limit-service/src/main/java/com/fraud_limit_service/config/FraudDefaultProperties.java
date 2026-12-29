package com.fraud_limit_service.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

// Cau hinh han muc mac dinh cho moi tai khoan khi chua co ban ghi rieng trong bang account_limit_policies
@Getter
@Setter
@Component
@ConfigurationProperties(prefix = "app.fraud.defaults")
public class FraudDefaultProperties {

    private BigDecimal perTransactionLimit = new BigDecimal("50000000");
    private BigDecimal dailyLimit = new BigDecimal("200000000");
    private int maxTxPerWindow = 5;
    private int windowMinutes = 5;
}
