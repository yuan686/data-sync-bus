/**
 * 生产端与消费端共享的线协议与重发 DTO。
 *
 * <p>稳定契约是 {@link com.datasync.common.MessageEnvelope}，由
 * {@link com.datasync.common.EnvelopeCodec} 使用独立 Jackson 配置编解码。
 * 数据域标识见 {@link com.datasync.common.DomainKey}。本包类型可被接入方直接使用。</p>
 */
package com.datasync.common;
