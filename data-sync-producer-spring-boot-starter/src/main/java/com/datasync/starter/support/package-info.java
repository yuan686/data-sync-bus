/**
 * 生产端公共支撑类型：发号器与接入方可捕获的异常。
 *
 * <p>{@link com.datasync.starter.support.SnowflakeIdGenerator} 可被自定义 Bean 覆盖。
 * {@link com.datasync.starter.support.BusinessException} 与
 * {@link com.datasync.starter.support.NotFoundException} 由 starter 抛出，
 * HTTP 映射由接入服务负责。</p>
 */
package com.datasync.starter.support;
