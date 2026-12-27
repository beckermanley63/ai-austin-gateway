package com.itbit.aiaustingateway.pipeline;

public enum ActionResult {
    CONTINUE,       // 校验通过，继续下一节点
    SKIP_DUPLICATE, // 重复消息，静默跳过（不写 DLQ、不覆盖原记录）
    FAIL            // 校验或发送失败，中断并投递 DLQ
}
