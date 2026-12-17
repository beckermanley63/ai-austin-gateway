package com.itbit.aiaustingateway.dto;

public record DispatchResultDTO (
        String messageId,
        String receiver,
        String channel,
        String finalCopy
){

}
