package com.datasync.consumer.mirror;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.LocalMysql;
import com.datasync.consumer.change.Change;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 海量数据 + 并发：单批 2 万条变更一次 UPSERT，以及 4 线程对 2000 个重叠主键并发写入
 * 共 2 万条变更。验证行数、最终版本等于最大已写版本、并发下不出现死锁失败。
 *
 * <p>需要本机 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class JdbcChangeWriterMassBatchTest {

    private static final int SINGLE_BATCH_ROWS = 20_000;
    private static final int OVERLAP_KEYS = 2_000;
    private static final int CONCURRENT_THREADS = 4;
    private static final int CHANGES_PER_THREAD = 5_000;

    private final DataSource dataSource = LocalMysql.openConsumer();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private JdbcChangeWriter<Map, Change<Map>> writer;

    @BeforeEach
    void createTable() {
        jdbc.execute("DROP TABLE IF EXISTS mirror");
        jdbc.execute("CREATE TABLE mirror (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, `rank` VARCHAR(64),"
                + " is_deleted TINYINT NOT NULL, occurred_at DATETIME(3), aggregate_version BIGINT,"
                + " synced_time DATETIME(3))");
        Map<String, Function<Map, Object>> columns = new LinkedHashMap<>();
        columns.put("rank", payload -> payload.get("rank"));
        writer = new JdbcChangeWriter<>(jdbc, "mirror", "id", columns,
                new TransactionTemplate(new DataSourceTransactionManager(dataSource)));
    }

    @Test
    void singleUpsertBatchWritesTwentyThousandRows() {
        List<Change<Map>> changes = new ArrayList<>(SINGLE_BATCH_ROWS);
        for (long id = 1; id <= SINGLE_BATCH_ROWS; id++) {
            changes.add(change(id, id, "r" + id));
        }

        long start = System.currentTimeMillis();
        writer.upsertBatch(changes);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM mirror", Integer.class))
                .as("单批写入行数").isEqualTo(SINGLE_BATCH_ROWS);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM mirror WHERE aggregate_version <> id", Integer.class))
                .as("抽查：版本列应与主键一致").isZero();
        System.out.printf("镜像单批 UPSERT %d 行耗时 %d ms（约 %.0f 行/秒）%n",
                SINGLE_BATCH_ROWS, elapsed, SINGLE_BATCH_ROWS * 1000.0 / Math.max(1, elapsed));
    }

    @Test
    void fourConcurrentWritersOnOverlappingKeysFinishWithoutDeadlockAndMaxVersionWins() throws Exception {
        // 预生成每个线程的写入清单：全部线程覆盖全部 2000 个主键，版本互不相同；
        // 期望最终版本 = 每个主键被写入的最大版本。
        List<List<Change<Map>>> perThread = new ArrayList<>();
        Map<Long, Long> expectedMax = new HashMap<>();
        for (int t = 1; t <= CONCURRENT_THREADS; t++) {
            List<Change<Map>> changes = new ArrayList<>(CHANGES_PER_THREAD);
            for (int i = 0; i < CHANGES_PER_THREAD; i++) {
                long id = i % OVERLAP_KEYS + 1;
                long version = t * 10_000L + i;
                changes.add(change(id, version, "t" + t + "-v" + version));
                expectedMax.merge(id, version, Math::max);
            }
            perThread.add(changes);
        }

        ExecutorService pool = Executors.newFixedThreadPool(CONCURRENT_THREADS);
        CountDownLatch done = new CountDownLatch(CONCURRENT_THREADS);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        long start = System.currentTimeMillis();

        for (List<Change<Map>> changes : perThread) {
            pool.submit(() -> {
                try {
                    for (int from = 0; from < changes.size(); from += 100) {
                        writer.upsertBatch(changes.subList(from, Math.min(from + 100, changes.size())));
                    }
                } catch (Throwable e) {
                    errors.add(e);
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(done.await(120, TimeUnit.SECONDS)).as("并发写入应在时限内完成").isTrue();
        pool.shutdownNow();

        long elapsed = System.currentTimeMillis() - start;
        assertThat(errors).as("并发写入不应出现死锁或写入失败").isEmpty();

        List<Map<String, Object>> rows = jdbc.queryForList("SELECT id, aggregate_version FROM mirror");
        assertThat(rows).as("每个主键都应有镜像行").hasSize(OVERLAP_KEYS);
        int mismatched = 0;
        for (Map<String, Object> row : rows) {
            long id = ((Number) row.get("id")).longValue();
            long version = ((Number) row.get("aggregate_version")).longValue();
            if (version != expectedMax.get(id)) {
                mismatched++;
            }
        }
        assertThat(mismatched).as("所有主键的最终版本都应是最大已写版本").isZero();
        System.out.printf("镜像并发写入：4 线程 × %d 条（%d 个重叠主键，总计 %d 次冲突写）耗时 %d ms，无死锁%n",
                CHANGES_PER_THREAD, OVERLAP_KEYS, CONCURRENT_THREADS * CHANGES_PER_THREAD, elapsed);
    }

    private Change<Map> change(long id, long version, String rank) {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId("event-" + id + "-" + version)
                .domain("mirror-stress")
                .schemaVersion(2)
                .tenantId(1L)
                .aggregateId(String.valueOf(id))
                .aggregateVersion(version)
                .op(Operation.UPDATE)
                .source(ChangeSource.CHANGE)
                .payload(Map.of("rank", rank))
                .build();
        return Change.of(envelope, Map::of, payload -> 0);
    }
}
