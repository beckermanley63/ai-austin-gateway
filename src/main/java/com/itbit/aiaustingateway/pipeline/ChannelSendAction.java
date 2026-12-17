package com.itbit.aiaustingateway.pipeline;

import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import com.itbit.aiaustingateway.handler.ChannelHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.Map;


@Component
@Order(2)
public class ChannelSendAction implements DispatchAction{
    private static final Logger log= LoggerFactory.getLogger(ChannelSendAction.class);

    // Spring 自动注入所有 ChannelHandler，Key 为 @Component 指定的渠道名
    private final Map<String,ChannelHandler> handlerMap;

    public  ChannelSendAction( Map<String,ChannelHandler> handlerMap){
        this.handlerMap=handlerMap;
    }

    @Override
    public boolean process(DispatchResultDTO dto) {
        ChannelHandler handler=handlerMap.get(dto.channel());
        if(handler==null){
            log.error("⛔ [责任链中断 - 未知渠道] channel={}", dto.channel());
            return false;
        }
        log.info("✅ [责任链 2/2 - 匹配策略成功] channel={}", dto.channel());
        handler.send(dto);
        return true;

    }
}
