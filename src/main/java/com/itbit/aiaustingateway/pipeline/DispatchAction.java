package com.itbit.aiaustingateway.pipeline;
import com.itbit.aiaustingateway.dto.DispatchResultDTO;

public interface DispatchAction {
    /**
     * @return true 继续执行下一个节点；false 中断责任链
     */
    boolean process(DispatchResultDTO dto);
}
