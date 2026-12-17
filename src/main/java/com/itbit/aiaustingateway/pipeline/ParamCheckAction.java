package com.itbit.aiaustingateway.pipeline;

import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
@Order(1)
public class ParamCheckAction implements DispatchAction{
    private static final Logger log=LoggerFactory.getLogger(ParamCheckAction.class);


    @Override
    public boolean process(DispatchResultDTO dto) {
        if (!StringUtils.hasText(dto.receiver())||!StringUtils.hasText(dto.finalCopy())){
            log.warn("⛔ [责任链中断 - 参数校验失败] messageId={}", dto.messageId());
            return false;
        }
        log.info("✅ [责任链 1/2 - 参数校验通过] messageId={}", dto.messageId());
        return true;
    }
}
