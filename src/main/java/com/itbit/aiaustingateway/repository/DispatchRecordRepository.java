package com.itbit.aiaustingateway.repository;
import com.itbit.aiaustingateway.dto.DispatchResultDTO;
import com.itbit.aiaustingateway.mapper.DispatchRecordMapper;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Repository;

@Repository
public class DispatchRecordRepository {
    private final DispatchRecordMapper mapper;
    public DispatchRecordRepository(DispatchRecordMapper mapper){
        this.mapper=mapper;
    }
    public boolean tryInsertProcessing(DispatchResultDTO dto) {
        try {
            mapper.insertProcessing(dto.messageId(), dto.receiver(), dto.channel(), dto.finalCopy());
            return true;
        } catch (DuplicateKeyException e) {
            return false;
        }
    }

    public void markSent(String messageId) {
        mapper.markSent(messageId);
    }

    public void markFailed(String messageId, String errorMsg) {
        String safeError = errorMsg == null ? "unknown"
                : (errorMsg.length() > 255 ? errorMsg.substring(0, 255) : errorMsg);
        mapper.markFailed(messageId, safeError);
    }

}
