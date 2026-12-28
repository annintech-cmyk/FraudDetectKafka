package com.intech.FraudDetect.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class HomeController {

    @GetMapping("/")
    public Map<String, String> home() {
        return Map.of(
                "application", "FraudDetect",
                "status", "running",
                "transactionEndpoint", "POST /api/transactions"
        );
    }
}
