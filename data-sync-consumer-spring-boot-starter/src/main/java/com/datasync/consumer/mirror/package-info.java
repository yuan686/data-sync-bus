/**
 * 镜像表定义、ID 模式回查与 JDBC 幂等写入。
 *
 * <p>接入方注册 {@link com.datasync.consumer.mirror.MirrorDefinition} 声明镜像表；
 * 仅 ID 模式需要实现 {@link com.datasync.consumer.mirror.SnapshotLoader}。
 * 其余类型属于 starter 内部实现，接入方不要直接依赖。</p>
 */
package com.datasync.consumer.mirror;
