package com.itbit.aiaustingateway.handler;
import com.itbit.aiaustingateway.dto.DispatchResultDTO;
public interface ChannelHandler {
    void send(DispatchResultDTO dto);
}
