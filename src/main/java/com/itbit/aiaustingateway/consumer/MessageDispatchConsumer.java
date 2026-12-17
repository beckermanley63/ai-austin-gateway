package com.itbit.aiaustingateway.consumer;


import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import com.itbit.aiaustingateway.pipeline.DispatchAction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.List;

@Component
public class MessageDispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageDispatchConsumer.class);

    private final ObjectMapper objectMapper;
    private final List<DispatchAction> pipeline;
    // Spring 自动按 @Order 顺序注入所有 DispatchAction
    public MessageDispatchConsumer(ObjectMapper objectMapper, List<DispatchAction> pipeline) {
        this.objectMapper = objectMapper;
        this.pipeline = pipeline;
    }

    @KafkaListener(topics = "ai-dispatch-result", groupId = "java-dispatch-group")
    public void onResultReceived(String resultJson) {
    try {
        DispatchResultDTO dto=objectMapper.readValue(resultJson,DispatchResultDTO.class);
        for(DispatchAction action:pipeline){
            if (!action.process(dto)){
                break;
            }
        }
    } catch (Exception e) {
        log.error("反序列化或执行下发责任链异常: {}", resultJson, e);
    }

    }
}