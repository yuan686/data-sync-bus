package com.datasync.starter.delivery;

import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.support.Texts;
import com.datasync.starter.entity.OutboxEntry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * 批量发送消息，按结果区分成功/可重试/不可重试。
 * 不写库、不重试，状态推进交给 RelayWorker，保持职责单一。
 *
 * @author yuan686
 */
@Slf4j
public class MessageDispatcher {

    private static final long WAIT_TIMEOUT_MS = 60_000L;
    private static final long POLL_TIMEOUT_MS = 200L;
    private static final long NANOS_PER_MILLI = 1_000_000L;

    private final Supplier<Producer<String, String>> producers;
    private final String topic;
    private final EnvelopeFactory factory;
    private final int maxMessageBytes;

    public MessageDispatcher(Producer<String, String> producer, String topic, EnvelopeFactory factory,
                             int maxMessageBytes) {
        this(() -> producer, topic, factory, maxMessageBytes);
    }

    /** 装配阶段 Producer Bean 可能尚未创建，发送时再取。 */
    public MessageDispatcher(Supplier<Producer<String, String>> producers, String topic, EnvelopeFactory factory,
                             int maxMessageBytes) {
        this.producers = producers;
        this.topic = topic;
        this.factory = factory;
        this.maxMessageBytes = maxMessageBytes;
    }

    private Producer<String, String> producer() {
        Producer<String, String> producer = producers.get();
        if (producer == null) {
            throw new IllegalStateException("开启 relay 必须提供 Kafka Producer");
        }
        return producer;
    }

    /** 单条发送结果：可重试失败与不可重试失败分开，毒消息不阻塞队列头。 */
    public record Failure(OutboxEntry row, String reason) {
    }

    /**
     * Kafka 批量投递结果：已发送主键、可重试失败与致命失败
     */
    public record SendOutcome(List<Long> sent, List<Failure> retryable, List<Failure> fatal) {
        /**
         * 返回本次投递结果是否没有任何条目
         */
        public boolean isEmpty() {
            return sent.isEmpty() && retryable.isEmpty() && fatal.isEmpty();
        }
    }

    /**
     * 按批次向 Kafka 投递 outbox 行并分类每条结果
     * @param rows 待处理的 outbox 行
     * @return 批量投递分类结果
     */
    public SendOutcome send(List<OutboxEntry> rows) {
        return send(rows, null);
    }

    /**
     * @param onWait 等待 Kafka 确认期间回调，供 relay 穿插续租；可空
     */
    public SendOutcome send(List<OutboxEntry> rows, Runnable onWait) {
        if (rows.isEmpty()) {
            return new SendOutcome(List.of(), List.of(), List.of());
        }
        List<Failure> fatal = new ArrayList<>();
        List<OutboxEntry> sendable = assembleSendable(rows, fatal);
        SyncSubmit submit = submitAsync(sendable, onWait);
        List<Long> sent = new ArrayList<>();
        List<Failure> retryable = new ArrayList<>();
        collectOutcomes(sendable, submit, onWait, sent, retryable, fatal);
        return new SendOutcome(sent, retryable, fatal);
    }

    /** 装配信封与编码值；超过上限或编码失败的行直接判为不可重试。 */
    private List<OutboxEntry> assembleSendable(List<OutboxEntry> rows, List<Failure> fatal) {
        List<OutboxEntry> sendable = new ArrayList<>(rows.size());
        for (OutboxEntry row : rows) {
            try {
                MessageEnvelope<Object> envelope = factory.assemble(row);
                String value = EnvelopeCodec.write(envelope);
                if (Texts.utf8Length(value) > maxMessageBytes) {
                    fatal.add(new Failure(row, "消息超过 " + maxMessageBytes + " 字节"));
                    continue;
                }
                row.setEnvelope(envelope);
                row.setEncodedValue(value);
                sendable.add(row);
            } catch (RuntimeException e) {
                fatal.add(new Failure(row, Texts.errorSummary(e)));
            }
        }
        return sendable;
    }

    /** 异步提交整批并 flush；同步失败后不再提交后续行，保留错误供结果归类。 */
    private SyncSubmit submitAsync(List<OutboxEntry> sendable, Runnable onWait) {
        Producer<String, String> producer = producer();
        List<Future<RecordMetadata>> futures = new ArrayList<>(sendable.size());
        RuntimeException syncError = null;
        for (OutboxEntry row : sendable) {
            if (syncError != null) {
                futures.add(null);
                continue;
            }
            // send/flush 可能阻塞，必须在每个阶段穿插续租，避免误判失租导致已发消息重复投递。
            if (onWait != null) {
                onWait.run();
            }
            try {
                futures.add(producer.send(new ProducerRecord<>(topic, String.valueOf(row.getAggregateId()),
                        row.getEncodedValue())));
            } catch (RuntimeException e) {
                syncError = e;
                futures.add(null);
            }
        }
        if (onWait != null) {
            onWait.run();
        }
        try {
            producer.flush();
        } catch (RuntimeException e) {
            if (syncError == null) {
                syncError = e;
            }
        }
        return new SyncSubmit(futures, syncError);
    }

    /** 逐条等待 Kafka 确认，按错误可重试性归类。 */
    private void collectOutcomes(List<OutboxEntry> sendable, SyncSubmit submit, Runnable onWait,
                                 List<Long> sent, List<Failure> retryable, List<Failure> fatal) {
        for (int i = 0; i < sendable.size(); i++) {
            OutboxEntry row = sendable.get(i);
            Future<RecordMetadata> future = submit.futures().get(i);
            if (future == null) {
                if (submit.syncError() != null && !isFatal(submit.syncError())) {
                    retryable.add(new Failure(row, Texts.errorSummary(submit.syncError())));
                } else {
                    fatal.add(new Failure(row, submit.syncError() == null
                            ? "发送未提交" : Texts.errorSummary(submit.syncError())));
                }
                continue;
            }
            try {
                waitFor(future, onWait);
                sent.add(row.getId());
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                (isFatal(cause) ? fatal : retryable).add(new Failure(row, Texts.errorSummary(cause)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                retryable.add(new Failure(row, "投递线程被中断"));
            } catch (TimeoutException e) {
                retryable.add(new Failure(row, "等待 Kafka 确认超时"));
            }
        }
    }

    private record SyncSubmit(List<Future<RecordMetadata>> futures, RuntimeException syncError) {
    }

    private static void waitFor(Future<RecordMetadata> future, Runnable onWait)
            throws InterruptedException, ExecutionException, TimeoutException {
        if (onWait == null) {
            future.get(WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            return;
        }
        long deadline = System.nanoTime() + WAIT_TIMEOUT_MS * NANOS_PER_MILLI;
        while (true) {
            onWait.run();
            try {
                future.get(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                return;
            } catch (TimeoutException ignored) {
                // 发送未完成，继续等待并给续租机会；超过总时限后由调用方归类为可重试。
                if (System.nanoTime() >= deadline) {
                    throw ignored;
                }
            }
        }
    }

    private static boolean isFatal(Throwable e) {
        return e instanceof RecordTooLargeException || e instanceof SerializationException
                || e instanceof IllegalArgumentException || e instanceof UnknownTopicOrPartitionException
                || e instanceof InvalidTopicException || e instanceof TopicAuthorizationException;
    }
}
