package com.payment.processing.engine.account;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class AccountApplication {

    public static void main(String[] args) {
        // PostgreSQL rejects legacy JVM zone ids such as Asia/Calcutta
        java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("UTC"));
        SpringApplication.run(AccountApplication.class, args);
    }
}
