package com.datasync.consumer;

import com.datasync.common.DomainKey;

import java.util.List;

/**
 * 自定义消费处理。某域配置 {@code writer=custom} 后，starter 不再写镜像表，
 * 把解析后的变更交给该域注册的本接口实现。
 *
 * <p>默认 {@code writer=jdbc} 仍按 {@link MirrorDefinition} 写镜像表，不要求本接口。
 * {@code writer=jdbc} 时若同时注册了本域实现，镜像写入成功后再调用，便于落库后做判断或回调。
 * 此时处理失败按写入失败退避重试，镜像写入靠版本条件保持幂等。</p>
 *
 * <p>处理必须同步完成，失败直接抛异常，禁止吞异常或丢进异步线程后返回。
 * 消费线程没有登录上下文，租户一律用 {@link Change#getTenantId()}。
 * 位点提交失败或重平衡后同一批可能再次送达，实现必须幂等。
 * 不要把 payload 中的 L3/L4 敏感字段原文写进日志。</p>
 *
 * @param <P> 整行内容
 *
 * @author yuan686
 */
public interface ChangeHandler<P> {

    /**
     * @return 本处理器负责的数据域
     */
    DomainKey<P> domain();

    /**
     * 从快照读取逻辑删除标记，{@code 1} 表示已删除。
     * 仅当该域 {@code writer=custom} 且未注册 {@link MirrorDefinition} 时使用；默认返回 0。
     *
     * @param payload 整行快照，DELETE 占位时可能是空对象
     * @return 逻辑删除标记
     */
    default int deleted(P payload) {
        return 0;
    }

    /**
     * 处理一批已解析的变更。ID 模式会先回查整行再进入本方法。
     * 按分区内顺序排列，同批同一主键可能出现多次。
     *
     * @param changes 本批变更
     */
    void handle(List<Change<P>> changes);
}
