package com.itbit.aiaustingateway.pipeline;

import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import com.itbit.aiaustingateway.handler.ChannelHandler;
import com.itbit.aiaustingateway.repository.DispatchRecordRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@Order(3)
public class ChannelSendAction implements DispatchAction {
    private static final Logger log = LoggerFactory.getLogger(ChannelSendAction.class);

    private final Map<String, ChannelHandler> handlerMap;
    private final DispatchRecordRepository repository;

    public ChannelSendAction(Map<String, ChannelHandler> handlerMap, DispatchRecordRepository repository) {
        this.handlerMap = handlerMap;
        this.repository = repository;
    }

    @Override
    public ActionResult process(DispatchResultDTO dto) {
        ChannelHandler handler = handlerMap.get(dto.channel());
        if (handler == null) {
            String msg = "Unknown channel: " + dto.channel();
            repository.markFailed(dto.messageId(), msg);
            log.error("⛔ [责任链 3/3 - 未知渠道] messageId={}, channel={}", dto.messageId(), dto.channel());
            return ActionResult.FAIL;
        }

        try {
            handler.send(dto);
            repository.markSent(dto.messageId());
            log.info("✅ [责任链 3/3 - 下发成功并更新 SENT] messageId={}, channel={}", dto.messageId(), dto.channel());
            return ActionResult.CONTINUE;
        } catch (Exception e) {
            repository.markFailed(dto.messageId(), e.getMessage());
            log.error("⛔ [责任链 3/3 - 下发异常] messageId={}", dto.messageId(), e);
            return ActionResult.FAIL;
        }
    }
}