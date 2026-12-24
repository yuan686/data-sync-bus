/**
 * 数据域接入点。
 *
 * <p>接入方实现 {@link com.datasync.starter.domain.DataDomain}，
 * 或继承 {@link com.datasync.starter.domain.TenantDataDomain} 并让 Mapper 继承
 * {@link com.datasync.starter.domain.TenantSnapshotReader}。
 * {@link com.datasync.starter.domain.DomainRegistry} 用于按域获取写入器与重发服务。</p>
 */
package com.datasync.starter.domain;
