package com.fraud_limit_service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

// Service doc lap chiu trach nhiem kiem tra han muc, tan suat giao dich (velocity) va blacklist trong Transfer Saga
@SpringBootApplication
public class FraudLimitServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(FraudLimitServiceApplication.class, args);
	}
}
