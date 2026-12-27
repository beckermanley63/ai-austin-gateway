package com.itbit.aiaustingateway.pipeline;

import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import com.itbit.aiaustingateway.repository.DispatchRecordRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@Order(2)
public class IdempotentAction implements DispatchAction{
    private static Logger log= LoggerFactory.getLogger(IdempotentAction.class);
    private static final String IDEMPOTENT_PREFIX = "dispatch:idem:";
    private static final Duration KEY_TTL = Duration.ofHours(24);
    private final StringRedisTemplate redisTemplate;
    private final DispatchRecordRepository repository;
    public IdempotentAction(StringRedisTemplate redisTemplate, DispatchRecordRepository repository) {
        this.redisTemplate=redisTemplate;
        this.repository=repository;
    }

    @Override
    public ActionResult process(DispatchResultDTO dto) {
        String key=IDEMPOTENT_PREFIX+dto.messageId();
        Boolean acquired=redisTemplate.opsForValue().setIfAbsent(key,"1",KEY_TTL);
        if (Boolean.FALSE.equals(acquired)){
            log.info("🔁 [责任链 2/3 - Redis 幂等拦截] 跳过重复消息 messageId={}", dto.messageId());
            return ActionResult.SKIP_DUPLICATE;
        }
        try {
            boolean inserted = repository.tryInsertProcessing(dto);
            if (!inserted) {
                log.info("🔁 [责任链 2/3 - MySQL 唯一键兜底拦截] 跳过重复消息 messageId={}", dto.messageId());
                return ActionResult.SKIP_DUPLICATE;
            }
        } catch (RuntimeException e) {
            redisTemplate.delete(key); // 非重复异常，释放占位以便 DLQ 或后续重试
            throw e;
        }

        log.info("✅ [责任链 2/3 - 幂等通过并落库 PROCESSING] messageId={}", dto.messageId());
        return ActionResult.CONTINUE;
    }
}
