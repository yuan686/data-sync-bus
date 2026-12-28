package com.datasync.consumer.change;

/**
 * 消费到的一条消息，传给 {@link ConsumeLogCallback}。
 *
 * <p>只携带消息元数据与解析后的变更，不携带原始 JSON 文本；自定义日志回调不得把
 * payload 中的 L3/L4 敏感字段原文写进日志。</p>
 *
 * @param domain    数据域
 * @param topic     Kafka topic
 * @param partition 分区
 * @param offset    位点
 * @param key       消息 key
 * @param change    解析后的变更
 *
 * @author yuan686
 */
public record ConsumedMessage(String domain, String topic, int partition, long offset, String key, Change<?> change) {
}
