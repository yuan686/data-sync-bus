/**
 * 跨服务线协议：消息信封、编解码器与随信封传输的枚举。
 *
 * <p>稳定契约是 {@link com.datasync.common.envelope.MessageEnvelope}，
 * 由 {@link com.datasync.common.envelope.EnvelopeCodec} 使用独立 Jackson 配置编解码，
 * 不依赖业务应用的 ObjectMapper。{@link com.datasync.common.envelope.Operation}、
 * {@link com.datasync.common.envelope.ChangeSource} 与
 * {@link com.datasync.common.envelope.PayloadMode} 定义消息语义与投递模式。</p>
 */
package com.datasync.common.envelope;
