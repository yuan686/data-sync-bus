package com.datasync.consumer.change;

import java.util.List;

/**
 * 一批消息处理完成后的批次摘要，传给 {@link ConsumeLogCallback#onBatch(ConsumedBatch)}。
 *
 * @param domain 数据域
 * @param topic  Kafka topic
 * @param count  本批消息条数（含因无法解析或写入失败被跳过的消息）
 * @param ids    本批已处理消息的聚合主键列表
 *
 * @author yuan686
 */
public record ConsumedBatch(String domain, String topic, int count, List<Long> ids) {

    public ConsumedBatch {
        ids = ids == null ? List.of() : List.copyOf(ids);
    }
}
