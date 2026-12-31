package com.datasync.starter.e2e;

import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.OutboxMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 海量数据：5 万行 outbox（5000 聚合 × 10 版本）在真实 MySQL 索引上分批领取并回写，
 * 验证同聚合版本严格按序出队、全部行收敛为 SENT，并输出吞吐供人工观察。
 *
 * <p>需要本机 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class OutboxMassDataTest {

    private static final int AGGREGATES = 5_000;
    private static final int VERSIONS = 10;
    private static final int TOTAL = AGGREGATES * VERSIONS;
    private static final int SHARDS = 4;
    private static final String DOMAIN = "e2e-mass";

    private final DataSource dataSource = TestBusStores.producerDataSource();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private SqlSessionTemplate template;

    @BeforeEach
    void setUp() throws Exception {
        template = TestBusStores.template(dataSource);
        jdbc.execute("TRUNCATE TABLE bus_outbox");
        jdbc.execute("TRUNCATE TABLE bus_dead_letter");
    }

    @Test
    void claimAndWriteBackDrainsFiftyThousandRowsInAggregateOrder() {
        long insertStart = System.currentTimeMillis();
        insertRows();
        long insertMs = System.currentTimeMillis() - insertStart;

        OutboxStore store = template.getMapper(OutboxMapper.class);
        TransactionTemplate tx = TestBusStores.transactionTemplate(dataSource);
        com.datasync.starter.delivery.RelayStateService state =
                new com.datasync.starter.delivery.RelayStateService(store,
                        template.getMapper(com.datasync.starter.mapper.DeadLetterMapper.class),
                        new SnowflakeIdGenerator(1), tx);

        Map<Long, List<Long>> claimedVersions = new ConcurrentHashMap<>();
        long drainStart = System.currentTimeMillis();
        int claimed = 0;
        while (countPending() > 0) {
            for (int shard = 0; shard < SHARDS; shard++) {
                List<OutboxEntry> rows;
                while (!(rows = state.claim(DOMAIN, shard, 500, 45_000)).isEmpty()) {
                    List<Long> ids = rows.stream().map(OutboxEntry::getId).toList();
                    state.markSent(ids, rows.get(0).getClaimToken());
                    claimed += rows.size();
                    for (OutboxEntry row : rows) {
                        claimedVersions.computeIfAbsent(row.getAggregateId(), key -> new ArrayList<>())
                                .add(row.getAggregateVersion());
                    }
                }
            }
        }
        long drainMs = System.currentTimeMillis() - drainStart;

        assertThat(claimed).as("应恰好领取全部行一次").isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status = 1 AND is_deleted = 1", Integer.class))
                .isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status IN (0, 4, 5) AND is_deleted = 0", Integer.class))
                .as("不应有残留未完成行").isZero();
        assertThat(claimedVersions).hasSize(AGGREGATES);
        for (Map.Entry<Long, List<Long>> entry : claimedVersions.entrySet()) {
            assertThat(entry.getValue()).as("聚合 " + entry.getKey() + " 版本领取顺序")
                    .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        }
        System.out.printf("海量表数据：insert %d 行耗时 %d ms；claim+markSent %d 行耗时 %d ms（约 %.0f 行/秒）%n",
                TOTAL, insertMs, claimed, drainMs, claimed * 1000.0 / Math.max(1, drainMs));
    }

    private void insertRows() {
        SnowflakeIdGenerator ids = new SnowflakeIdGenerator(1);
        OutboxMapper mapper = template.getMapper(OutboxMapper.class);
        List<OutboxEntry> batch = new ArrayList<>(1000);
        for (long aggregateId = 1; aggregateId <= AGGREGATES; aggregateId++) {
            for (long version = 1; version <= VERSIONS; version++) {
                OutboxEntry row = new OutboxEntry();
                row.setId(ids.nextId());
                row.setEventId(UUID.randomUUID().toString());
                row.setTenantId(1L);
                row.setDomain(DOMAIN);
                row.setAggregateId(aggregateId);
                row.setAggregateVersion(version);
                row.setShard((int) Math.floorMod(aggregateId, SHARDS));
                row.setOp("UPDATE");
                row.setSource("CHANGE");
                row.setPayloadJson("{\"aggregateId\":" + aggregateId + ",\"version\":" + version + "}");
                row.setSchemaVersion(2);
                batch.add(row);
                if (batch.size() == 1000) {
                    mapper.insert(batch);
                    batch.clear();
                }
            }
        }
        if (!batch.isEmpty()) {
            mapper.insert(batch);
        }
    }

    private int countPending() {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status IN (0, 4, 5) AND is_deleted = 0", Integer.class);
    }
}
