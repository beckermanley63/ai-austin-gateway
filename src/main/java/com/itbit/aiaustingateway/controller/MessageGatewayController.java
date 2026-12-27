package com.itbit.aiaustingateway.controller;

import com.itbit.aiaustingateway.util.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/message")
public class MessageGatewayController {

    private static final Logger log = LoggerFactory.getLogger(MessageGatewayController.class);
    private static final String KAFKA_TOPIC = "ai-generate-task";

    private final RateLimiter rateLimiter;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public MessageGatewayController(RateLimiter rateLimiter, KafkaTemplate<String, String> kafkaTemplate) {
        this.rateLimiter = rateLimiter;
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/send")
    public ResponseEntity<String> submitTask(@RequestBody String taskJsonStr) {

        // 1. Redis Lua 限流测试：10 秒内最多放行 2 次
        boolean allowed = rateLimiter.isAllowed("gateway:global:limit", 50, 1);
        if (!allowed) {

            return ResponseEntity.status(429).body("Rate Limit Exceeded");
        }

        // 2. 投递 Kafka：快慢解耦
        kafkaTemplate.send(KAFKA_TOPIC, taskJsonStr);
//        log.info("【投递成功】任务已进入 Kafka，等待 AI 引擎处理");

        return ResponseEntity.ok("Task Submitted Successfully!");
    }
}