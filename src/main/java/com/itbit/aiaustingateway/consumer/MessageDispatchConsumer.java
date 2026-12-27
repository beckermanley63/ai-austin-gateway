package com.itbit.aiaustingateway.consumer;


//import com.itbit.aiaustingateway.dto.DispatchResultDTO;
//import com.itbit.aiaustingateway.pipeline.DispatchAction;
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import org.springframework.kafka.annotation.KafkaListener;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.stereotype.Component;
//import tools.jackson.databind.ObjectMapper;
//
//import java.util.List;
import org.apache.kafka.common.network.Send;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import com.itbit.aiaustingateway.pipeline.ActionResult;
import com.itbit.aiaustingateway.pipeline.DispatchAction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public class MessageDispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageDispatchConsumer.class);
    private static final String DLQ_TOPIC = "ai-dispatch-dlq";
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final List<DispatchAction> pipeline;
    // Spring 自动按 @Order 顺序注入所有 DispatchAction
    public MessageDispatchConsumer(ObjectMapper objectMapper, List<DispatchAction> pipeline,KafkaTemplate<String, String> kafkaTemplate) {
        this.objectMapper = objectMapper;
        this.pipeline = pipeline;
        this.kafkaTemplate=kafkaTemplate;
    }

    @KafkaListener(topics = "ai-dispatch-result", groupId = "java-dispatch-group")
    public void onResultReceived(String resultJson) {
        DispatchResultDTO dto;
        try {
            dto=objectMapper.readValue(resultJson,DispatchResultDTO.class);

        } catch (Exception e) {
            log.error("反序列化失败，转入 DLQ: {}", resultJson, e);
            sendToDlq(resultJson, "DESERIALIZE", e.getMessage());
            return;
        }
        try {
            for(DispatchAction action:pipeline){
                ActionResult result=action.process(dto);
                if (result==ActionResult.SKIP_DUPLICATE)
                    return;
                if (result==ActionResult.FAIL){
                    sendToDlq(resultJson, action.getClass().getSimpleName(), "Action returned FAIL");
                    return;
                }

            }
        }catch (Exception e) {
            log.error("执行下发责任链异常，转入 DLQ: {}", resultJson, e);
            sendToDlq(resultJson, "PIPELINE_EXCEPTION", e.getMessage());
        }
    }

    private void sendToDlq(String rawPayload, String stage, String reason) {
        Map<String,String> dlqEvent=new LinkedHashMap<>();
        dlqEvent.put("failedAt", Instant.now().toString());
        dlqEvent.put("stage", stage);
        dlqEvent.put("reason", reason == null ? "unknown" : reason);
        dlqEvent.put("rawPayload", rawPayload == null ? "" : rawPayload);
        String dlqJson;
        try {
            dlqJson = objectMapper.writeValueAsString(dlqEvent);
        } catch (JacksonException e) {
            dlqJson = rawPayload == null ? "" : rawPayload;
        }

        kafkaTemplate.send(DLQ_TOPIC, dlqJson).whenComplete((res, ex) -> {
            if (ex != null) {
                log.error("投递 DLQ 失败 [{}]: {}", DLQ_TOPIC, rawPayload, ex);
            } else {
                log.warn("📮 已转入死信队列 [{}], stage={}, partition={}, offset={}",
                        DLQ_TOPIC, stage, res.getRecordMetadata().partition(), res.getRecordMetadata().offset());
            }
        });
    }
}