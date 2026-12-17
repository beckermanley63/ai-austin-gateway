package com.itbit.aiaustingateway.handler;
import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
@Component("PUSH")
public class PushHandler implements ChannelHandler{
    private static final  Logger log=LoggerFactory.getLogger(PushHandler.class);

    @Override
    public void send(DispatchResultDTO dto) {
        log.info("🔔 [App Push下发] 设备/用户={} | 内容={}", dto.receiver(), dto.finalCopy());
    }
}
