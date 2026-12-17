package com.itbit.aiaustingateway.handler;

import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component("EMAIL")
public class EmailHandler implements ChannelHandler {
    private static final Logger log=LoggerFactory.getLogger(EmailHandler.class);

    @Override
    public void send(DispatchResultDTO dto) {
        log.info("📧 [邮件渠道下发] 邮箱={} | 内容={}", dto.receiver(), dto.finalCopy());
    }
}
