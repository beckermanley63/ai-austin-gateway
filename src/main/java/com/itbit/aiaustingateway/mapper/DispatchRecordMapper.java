package com.itbit.aiaustingateway.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface DispatchRecordMapper {

    @Insert("""
            INSERT INTO dispatch_record (message_id, receiver, channel, final_copy, status)
            VALUES (#{messageId}, #{receiver}, #{channel}, #{finalCopy}, 'PROCESSING')
            """)
    int insertProcessing(
            @Param("messageId") String messageId,
            @Param("receiver") String receiver,
            @Param("channel") String channel,
            @Param("finalCopy") String finalCopy
    );

    @Update("""
            UPDATE dispatch_record
            SET status = 'SENT', error_msg = NULL
            WHERE message_id = #{messageId}
            """)
    int markSent(@Param("messageId") String messageId);

    @Update("""
            UPDATE dispatch_record
            SET status = 'FAILED', error_msg = #{errorMsg}
            WHERE message_id = #{messageId}
            """)
    int markFailed(
            @Param("messageId") String messageId,
            @Param("errorMsg") String errorMsg
    );
}