package com.itbit.aiaustingateway.handler;

import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component("SMS")
public class SmsHandler implements ChannelHandler{
    private static final Logger log=LoggerFactory.getLogger(SmsHandler.class);

    @Override
    public void send(DispatchResultDTO dto) {
        log.info("\uD83D\uDCF1 [短信渠道下发] 手机号={} | 内容={}",dto.receiver(),dto.finalCopy());
    }
}
