package com.itbit.aiaustingateway.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageDispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageDispatchConsumer.class);

    @KafkaListener(topics = "ai-dispatch-result", groupId = "java-dispatch-group")
    public void onResultReceived(String resultJson) {
        log.info("==========================================");
        log.info("【闭环完成 - 准备最终下发】收到 Python AI 决策结果: {}", resultJson);
        log.info("==========================================");
    }
}