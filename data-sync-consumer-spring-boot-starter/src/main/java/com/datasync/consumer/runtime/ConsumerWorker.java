package com.datasync.consumer.runtime;

import com.datasync.common.support.Texts;
import com.datasync.consumer.change.Change;
import com.datasync.consumer.change.ChangeWriter;
import com.datasync.consumer.change.ConsumeLogCallback;
import com.datasync.consumer.change.ConsumedBatch;
import com.datasync.consumer.change.ConsumedMessage;
import com.datasync.consumer.change.DefaultConsumeLogCallback;
import com.datasync.consumer.monitoring.SyncMetrics;
import com.datasync.consumer.monitoring.SyncStatus;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * 同步消费线程：单线程拉取、整批写入、成功后提交位点。
 *
 * <p>写入失败停在本批按指数退避重试并 seek 回首条。尝试次数用尽后暂停分区并保留位点，
 * 不逐条跳过，也不提交越过失败记录的位点。恢复由
 * {@link com.datasync.consumer.runtime.DataSyncConsumers#resume(com.datasync.common.domain.DomainKey)} 显式触发。
 * 幂等由写入器的版本条件保证。追平判断是本仓库业务特定设计。</p>
 *
 * @author yuan686
 */
public class ConsumerWorker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ConsumerWorker.class);
    private static final long CHECK_INTERVAL_MS = 1000;
    private static final int LOG_ID_LIMIT = 20;
    private static final long MIN_TOPIC_WAIT_MS = 200L;
    private static final long STOP_WAIT_MS = 10_000L;
    private static final long FORCE_STOP_WAIT_MS = 1_000L;
    private static final long STOP_WAIT_SECONDS = STOP_WAIT_MS / 1000;

    private final ConsumerProperties properties;
    private final String name;
    private final Supplier<Consumer<String, String>> consumerFactory;
    private final Function<String, Change<?>> parser;
    private final ChangeWriter<? extends Change<?>> writer;
    private final SyncStatus status;
    private final SyncMetrics metrics;
    private final ConsumeLogCallback logCallback;
    private final RetryPolicy retryPolicy;

    private volatile boolean running;
    private volatile boolean suspended;
    private volatile boolean resumeRequested;
    private volatile Consumer<String, String> consumer;
    private Thread worker;
    private volatile CountDownLatch stopping = new CountDownLatch(1);
    private boolean initialized;
    private boolean topicWaitLogged;
    /** 追平目标；不需要追平或已追平为空。 */
    private Map<TopicPartition, Long> target;
    private long lastCheckMs;
    /** 当前未成功批次已经失败的次数，成功或人工恢复后归零。 */
    private int failedAttempts;
    /** 已成功写库的位点（offset+1）；commitSync 失败时仍保留，供 revoked 提交。 */
    private final Map<TopicPartition, OffsetAndMetadata> processed = new HashMap<>();

    public ConsumerWorker(ConsumerProperties properties, String name, Supplier<Consumer<String, String>> consumerFactory,
                          Function<String, Change<?>> parser, ChangeWriter<? extends Change<?>> writer,
                          SyncStatus status, SyncMetrics metrics, ConsumeLogCallback logCallback) {
        this.properties = properties;
        this.name = name;
        this.consumerFactory = consumerFactory;
        this.parser = parser;
        this.writer = writer;
        this.status = status;
        this.metrics = metrics == null ? SyncMetrics.NOOP : metrics;
        this.logCallback = logCallback == null ? new DefaultConsumeLogCallback() : logCallback;
        this.retryPolicy = new RetryPolicy(properties.getMaxAttempts(), properties.getRetryBackoffMax());
    }

    private void loop() {
        while (running) {
            try (Consumer<String, String> c = consumerFactory.get()) {
                consumer = c;
                initialized = false;
                target = null;
                topicWaitLogged = false;
                processed.clear();
                c.subscribe(List.of(properties.getTopic()), rebalanceListener(c));
                while (running) {
                    resumeIfRequested(c);
                    if (!initialized && !initCatchUp(c)) {
                        continue;
                    }
                    ConsumerRecords<String, String> records = c.poll(properties.getPollTimeout());
                    if (!records.isEmpty() && !handle(c, records)) {
                        continue;
                    }
                    periodic(c);
                }
            } catch (WakeupException e) {
                if (running) {
                    log.warn("{} → 消费者被意外唤醒，重建消费者", name, e);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                if (!running) {
                    return;
                }
                int failures = status.onFailure(Texts.errorSummary(e));
                log.error("{}告警 消费者异常，重建消费者 consecutiveFailures={}", name, failures, e);
                if (!sleep(retryPolicy.backoffMs(failures))) {
                    return;
                }
            } finally {
                consumer = null;
            }
        }
    }

    /** @return false 表示 topic 尚未就绪，调用方应继续等待，不算消费失败 */
    private boolean initCatchUp(Consumer<String, String> c) throws InterruptedException {
        List<PartitionInfo> infos = c.partitionsFor(properties.getTopic());
        if (infos == null || infos.isEmpty()) {
            if (!topicWaitLogged) {
                log.info("{} → topic {} 尚未就绪，等待创建", name, properties.getTopic());
                topicWaitLogged = true;
            }
            if (!sleep(Math.max(MIN_TOPIC_WAIT_MS, properties.getPollTimeout().toMillis()))) {
                throw new InterruptedException();
            }
            return false;
        }
        topicWaitLogged = false;
        Set<TopicPartition> partitions = infos.stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .collect(Collectors.toSet());
        Map<TopicPartition, OffsetAndMetadata> committed = c.committed(partitions);
        Map<TopicPartition, Long> ends = c.endOffsets(partitions);
        if (properties.isRebuild()) {
            // 重建时必须重置消费组位点，否则旧 committed >= 末尾会导致零消费即宣告追平。
            Map<TopicPartition, OffsetAndMetadata> reset = new HashMap<>();
            c.beginningOffsets(partitions).forEach((tp, offset) -> reset.put(tp, new OffsetAndMetadata(offset)));
            c.commitSync(reset);
            c.seekToBeginning(c.assignment());
            committed = reset;
        }
        if (!status.isCaughtUp() && (CatchUpTracker.needed(properties.isRebuild(), partitions, committed)
                || CatchUpTracker.aheadOfEnd(partitions, committed, ends))) {
            target = ends;
            log.info("{} → 开始追平 rebuild={} group={} target={}", name, properties.isRebuild(),
                    properties.getGroupId(), target);
        } else {
            status.markCaughtUp();
            log.info("{} → 消费组已有位点，视为已追平 group={}", name, properties.getGroupId());
        }
        initialized = true;
        return true;
    }

    /** @return 写入并提交成功 */
    private boolean handle(Consumer<String, String> c, ConsumerRecords<String, String> records)
            throws InterruptedException {
        Map<TopicPartition, Long> firstOffsets = new HashMap<>();
        Map<TopicPartition, OffsetAndMetadata> commit = new HashMap<>();
        for (TopicPartition tp : records.partitions()) {
            List<ConsumerRecord<String, String>> list = records.records(tp);
            firstOffsets.put(tp, list.get(0).offset());
            commit.put(tp, new OffsetAndMetadata(list.get(list.size() - 1).offset() + 1));
        }
        List<Change<?>> changes;
        List<Received> received;
        try {
            received = parse(records);
            List<Change<?>> parsedChanges = new ArrayList<>(received.size());
            for (Received item : received) {
                parsedChanges.add(item.change());
            }
            changes = parsedChanges;
            upsert(changes);
        } catch (RuntimeException e) {
            int failures = status.onFailure(Texts.errorSummary(e));
            failedAttempts++;
            if (!retryPolicy.canRetry(failedAttempts)) {
                suspend(c, firstOffsets, failures, e);
                return false;
            }
            long backoff = retryPolicy.backoffMs(failedAttempts);
            rewind(c, firstOffsets);
            if (failures >= properties.getAlertAfterFailures()) {
                log.error("{}告警 写入连续失败 {} 次，当前批第 {} 次失败，{} 毫秒后重试 offsets={}",
                        name, failures, failedAttempts, backoff, firstOffsets, e);
            } else {
                log.warn("{} → 写入失败 {} 次，当前批第 {} 次尝试，{} 毫秒后重试 offsets={}",
                        name, failures, failedAttempts, backoff, firstOffsets, e);
            }
            metrics.onRetry(failedAttempts, backoff);
            if (!sleep(backoff)) {
                throw new InterruptedException();
            }
            return false;
        }
        notifyReceived(received);
        notifyBatch(records.count(), received.stream().map(item -> item.change().getId()).toList());
        processed.putAll(commit);
        commitOffsets(c, commit);
        status.onSuccess();
        failedAttempts = 0;
        metrics.onWritten(changes);
        if (log.isDebugEnabled()) {
            log.debug("{} → 写入 {} 条 commit={} 前 {} 个主键={}", name, changes.size(), commit, LOG_ID_LIMIT,
                    changes.stream().limit(LOG_ID_LIMIT).map(Change::getId).toList());
        }
        return true;
    }

    private ConsumerRebalanceListener rebalanceListener(Consumer<String, String> c) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                Map<TopicPartition, OffsetAndMetadata> commit = new HashMap<>();
                for (TopicPartition tp : partitions) {
                    OffsetAndMetadata offset = processed.get(tp);
                    if (offset != null) {
                        commit.put(tp, offset);
                    }
                }
                if (!commit.isEmpty()) {
                    try {
                        c.commitSync(commit);
                    } catch (RuntimeException e) {
                        log.warn("{} → 分区收回时提交位点失败 commit={}", name, commit, e);
                    }
                }
                partitions.forEach(processed::remove);
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions) {
                partitions.forEach(processed::remove);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                // 暂停中的消费者收到新分区时也要立即暂停，等待人工恢复，避免越过失败位点。
                if (suspended && !partitions.isEmpty()) {
                    c.pause(partitions);
                }
            }
        };
    }

    private void commitOffsets(Consumer<String, String> c, Map<TopicPartition, OffsetAndMetadata> commit) {
        try {
            c.commitSync(commit);
        } catch (WakeupException e) {
            throw e;
        } catch (RuntimeException e) {
            // 提交失败只告警：消息重投后由写入器的版本条件跳过。
            log.warn("{} → 提交位点失败，消息会被重新投递并由版本条件写入跳过 commit={}", name, commit, e);
        }
    }

    private void rewind(Consumer<String, String> c, Map<TopicPartition, Long> firstOffsets) {
        Set<TopicPartition> assigned = c.assignment();
        firstOffsets.forEach((tp, offset) -> {
            if (assigned.contains(tp)) {
                c.seek(tp, offset);
            }
        });
    }

    /**
     * 保留失败批次的首位点并暂停当前分配的分区。暂停后仍轮询以维持消费组成员身份，
     * 但不接收业务记录、不提交位点，直到人工调用 {@link #requestResume()}。
     */
    private void suspend(Consumer<String, String> c, Map<TopicPartition, Long> firstOffsets,
                         int consecutiveFailures, RuntimeException cause) {
        rewind(c, firstOffsets);
        Set<TopicPartition> assigned = Set.copyOf(c.assignment());
        suspended = true;
        if (!assigned.isEmpty()) {
            c.pause(assigned);
        }
        String reason = Texts.errorSummary(cause);
        status.markSuspended(reason);
        metrics.onSuspended(failedAttempts);
        log.error("{}告警 当前批已尝试 {} 次仍未成功，连续失败 {} 次，已暂停分区并保留位点。"
                        + "排查后通过所属 starter 的恢复入口恢复 offsets={} 原因={}",
                name, failedAttempts, consecutiveFailures, firstOffsets, reason, cause);
    }

    private void resumeIfRequested(Consumer<String, String> c) {
        if (!resumeRequested || !suspended) {
            return;
        }
        resumeRequested = false;
        suspended = false;
        failedAttempts = 0;
        status.onResumed();
        c.resume(c.assignment());
        log.info("{} → 已人工恢复分区消费，将从暂停时保留的位点重试", name);
    }

    /**
     * 请求从暂停时保留的位点恢复。仅对正在运行且已暂停的消费者生效，重复调用是安全的。
     *
     * @return 请求是否被接受
     */
    public synchronized boolean requestResume() {
        if (!running || !suspended) {
            return false;
        }
        resumeRequested = true;
        return true;
    }

    private List<Received> parse(ConsumerRecords<String, String> records) {
        List<Received> parsed = new ArrayList<>();
        for (ConsumerRecord<String, String> record : records) {
            try {
                parsed.add(new Received(record, parser.apply(record.value())
                        .withPosition(record.topic(), record.partition(), record.offset())));
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("消息内容无法解析，partition="
                        + record.partition() + " offset=" + record.offset() + " key=" + record.key(), e);
            }
        }
        return parsed;
    }

    /**
     * 写入成功后通知消息日志回调。回调异常只汇总成一条警告日志，不影响写入与位点提交；
     * 捕获 Throwable 避免用户自定义回调失败导致消费线程退出。
     */
    private void notifyReceived(List<Received> received) {
        int failures = 0;
        Throwable failure = null;
        for (Received item : received) {
            ConsumerRecord<String, String> record = item.record();
            try {
                logCallback.onReceived(new ConsumedMessage(properties.getDomain(), record.topic(),
                        record.partition(), record.offset(), record.key(), item.change()));
            } catch (VirtualMachineError e) {
                throw e;
            } catch (Throwable e) {
                failures++;
                if (failure == null) {
                    failure = e;
                }
            }
        }
        if (failures > 0) {
            log.warn("{} → 消息日志回调异常 {} 条，已忽略", name, failures, failure);
        }
    }

    /** 回调异常只记警告，不能影响写入与位点提交。 */
    private void notifyBatch(int count, List<Long> ids) {
        try {
            logCallback.onBatch(new ConsumedBatch(properties.getDomain(), properties.getTopic(), count, ids));
        } catch (VirtualMachineError e) {
            throw e;
        } catch (Throwable e) {
            log.warn("{} → 消息日志回调异常，本批 {} 条，已忽略", name, count, e);
        }
    }

    private record Received(ConsumerRecord<String, String> record, Change<?> change) {
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void upsert(List<Change<?>> changes) {
        ((ChangeWriter) writer).upsertBatch(changes);
    }

    private void periodic(Consumer<String, String> c) {
        long now = System.currentTimeMillis();
        if (now - lastCheckMs < CHECK_INTERVAL_MS) {
            return;
        }
        lastCheckMs = now;
        long lag = 0;
        boolean known = true;
        Set<TopicPartition> assigned = c.assignment();
        for (TopicPartition tp : assigned) {
            OptionalLong l = c.currentLag(tp);
            if (l.isPresent()) {
                lag += l.getAsLong();
            } else {
                known = false;
            }
        }
        status.setLag(assigned.isEmpty() || known ? lag : -1);
        if (target != null) {
            Map<TopicPartition, OffsetAndMetadata> committed = c.committed(target.keySet());
            Map<TopicPartition, Long> beginning = c.beginningOffsets(target.keySet());
            if (CatchUpTracker.reached(target, committed, beginning)) {
                target = null;
                status.markCaughtUp();
                log.info("{} → 已追平，开放业务查询 group={}", name, properties.getGroupId());
            }
        }
    }

    /** @return false 表示等待期间收到停止通知或被中断 */
    private boolean sleep(long ms) {
        try {
            return !stopping.await(ms, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        stopping = new CountDownLatch(1);
        running = true;
        worker = new Thread(this::loop, "bus-sync-" + properties.getTopic().substring(
                properties.getTopic().lastIndexOf('.') + 1));
        worker.setDaemon(true);
        worker.start();
    }

    /** 先通知并等待线程自行退出，让消费者正常离开消费组；直接中断会使分区等到会话超时才重新分配。 */
    @Override
    public synchronized void stop() {
        running = false;
        stopping.countDown();
        Consumer<String, String> c = consumer;
        if (c != null) {
            c.wakeup();
        }
        Thread current = worker;
        if (current != null) {
            try {
                current.join(STOP_WAIT_MS);
                if (current.isAlive()) {
                    log.warn("{} → {} 秒内未停止，中断消费线程", name, STOP_WAIT_SECONDS);
                    current.interrupt();
                    current.join(FORCE_STOP_WAIT_MS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
