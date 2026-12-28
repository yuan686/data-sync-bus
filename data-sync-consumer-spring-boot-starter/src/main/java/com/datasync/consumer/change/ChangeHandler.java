package com.datasync.consumer.change;

import com.datasync.common.domain.DomainKey;
import com.datasync.consumer.mirror.MirrorDefinition;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * 自定义消费处理。某域注册本接口后，若没有该域的 {@link MirrorDefinition}，
 * starter 不写镜像表，把解析后的变更交给 {@link #handle(List)}。
 *
 * <p>本接口也是<b>消息通知</b>的接入点：不需要镜像表时，处理器收到业务变更后自行判断条件、
 * 解析收件人，并通过接入方自己的站内信、短信、邮件、IM、App Push 等渠道发送通知。
 * starter 不提供渠道实现；通知的幂等、重放过滤与失败补偿由接入方负责。</p>
 *
 * <p>默认 {@code writer=jdbc} 且注册了 {@link MirrorDefinition} 时仍写镜像表。
 * 此时若同时注册了本域实现，镜像写入成功后再调用，便于落库后做判断或回调。
 * 处理失败按写入失败退避重试，镜像写入靠版本条件保持幂等。</p>
 *
 * <p>最少接入：{@code domains.{domain}.enabled=true}，再注册
 * {@code ChangeHandler.of(domainKey, change -> { ... })}。不必再写 {@code writer=custom}、
 * {@code MirrorDefinition} 或单独的 Writer 类。需要按批处理时用 {@link #batch}。</p>
 *
 * <p>处理必须同步完成，失败直接抛异常，禁止吞异常或丢进异步线程后返回。
 * 消费线程没有登录上下文，租户一律用 {@link Change#getTenantId()}。
 * 位点提交失败或重平衡后同一批可能再次送达，实现必须幂等。
 * 不要把 payload 中的 L3/L4 敏感字段原文写进日志。</p>
 *
 * <p>通知场景特别注意：投递是 at-least-once，处理器可能被重复调用，发送必须按稳定的
 * 业务幂等键防重；全量回填（{@code source=REPUBLISH}、{@code op=SNAPSHOT}）也会进入本方法，
 * 且每次回填都有新的 eventId、版本递增，通常应显式过滤；新建消费组默认从 earliest 开始消费，
 * 首次上线需自行确定通知起点，通知域不要开启 {@code rebuild}。失败重试有上限，消费端无死信，
 * 超出重试后被跳过的通知需接入方自行补偿。</p>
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
     * 未注册 {@link MirrorDefinition} 时使用。默认读取 payload 的 {@code isDeleted}
     *（Map 键、{@code getIsDeleted()} 或字段 {@code isDeleted}）；读不到则为 0。
     *
     * @param payload 整行快照，DELETE 占位时可能是空对象
     * @return 逻辑删除标记
     */
    default int deleted(P payload) {
        return payloadDeleted(payload);
    }

    /**
     * 处理一批已解析的变更。ID 模式会先回查整行再进入本方法。
     * 按分区内顺序排列，同批同一主键可能出现多次。
     *
     * @param changes 本批变更
     */
    void handle(List<Change<P>> changes);

    /**
     * 按条处理。接入方只写单条消费逻辑。
     *
     * @param domain  与配置 {@code domains.{domain}} 一致的数据域
     * @param handler 单条处理；失败抛异常以触发重试
     * @param <P>     整行内容
     * @return 可注册的处理器
     */
    static <P> ChangeHandler<P> of(DomainKey<P> domain, Consumer<Change<P>> handler) {
        return batch(domain, changes -> changes.forEach(handler));
    }

    /**
     * 按批处理。
     *
     * @param domain  与配置 {@code domains.{domain}} 一致的数据域
     * @param handler 整批处理；失败抛异常以触发重试
     * @param <P>     整行内容
     * @return 可注册的处理器
     */
    static <P> ChangeHandler<P> batch(DomainKey<P> domain, Consumer<List<Change<P>>> handler) {
        return new ChangeHandler<>() {
            @Override
            public DomainKey<P> domain() {
                return domain;
            }

            @Override
            public void handle(List<Change<P>> changes) {
                handler.accept(changes);
            }
        };
    }

    private static int payloadDeleted(Object payload) {
        if (payload == null) {
            return 0;
        }
        Object value = deletedValue(payload);
        if (value instanceof Number number) {
            return number.intValue() == 1 ? 1 : 0;
        }
        return Integer.valueOf(1).equals(value) ? 1 : 0;
    }

    private static Object deletedValue(Object payload) {
        if (payload instanceof Map<?, ?> map) {
            return map.get("isDeleted");
        }
        try {
            Method getter = payload.getClass().getMethod("getIsDeleted");
            return getter.invoke(payload);
        } catch (ReflectiveOperationException ignored) {
            try {
                return payload.getClass().getField("isDeleted").get(payload);
            } catch (ReflectiveOperationException ignoredField) {
                return 0;
            }
        }
    }
}
