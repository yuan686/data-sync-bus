package com.datasync.starter.e2e;

import com.datasync.starter.delivery.RelayStateService;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.mapper.OutboxMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 宕机恢复安全：worker 领取后崩溃（不回写），行租约过期后被回收；
 * 僵尸 worker 的旧领取令牌回写必须被 fencing 拒绝且不落库；新 worker 重领后正常发送。
 *
 * <p>需要本机 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class RelayLeaseFencingE2eTest {

    private static final String DOMAIN = "e2e-fencing";
    private static final int TOTAL = 60;

    private final DataSource dataSource = TestBusStores.producerDataSource();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);

    private RelayStateService state;

    @BeforeEach
    void setUp() throws Exception {
        SqlSessionTemplate template = TestBusStores.template(dataSource);
        jdbc.execute("TRUNCATE TABLE bus_outbox");
        jdbc.execute("TRUNCATE TABLE bus_dead_letter");
        OutboxStore outboxStore = template.getMapper(OutboxMapper.class);
        state = new RelayStateService(outboxStore, template.getMapper(DeadLetterMapper.class),
                new SnowflakeIdGenerator(1), TestBusStores.transactionTemplate(dataSource));
        insertRows(template.getMapper(OutboxMapper.class));
    }

    @Test
    void zombieTokenCannotWriteBackAfterLeaseSweepAndNewWorkerConverges() throws Exception {
        List<OutboxEntry> claimed = state.claim(DOMAIN, 0, 50, 400);
        assertThat(claimed).as("首次应领取 50 行").hasSize(50);
        String zombieToken = claimed.get(0).getClaimToken();
        List<Long> zombieIds = claimed.stream().map(OutboxEntry::getId).toList();

        // 模拟 worker 崩溃：不回写，任由租约过期
        Thread.sleep(600);
        int swept = state.sweepExpiredLeases(DOMAIN);
        assertThat(swept).as("过期租约应全部被回收").isEqualTo(50);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE status = 4", Integer.class))
                .as("回收后不应有 INFLIGHT 残留").isZero();

        // 僵尸 worker 携旧令牌回写：租约 fencing 必须拒绝且不落库
        assertThatThrownBy(() -> state.markSent(zombieIds, zombieToken))
                .as("旧令牌回写应被拒")
                .isInstanceOf(IllegalStateException.class);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE status = 1", Integer.class))
                .as("拒绝后不应有行被标记 SENT").isZero();

        // 新 worker 重领（其余 10 行 PENDING 仍在队），正常发送收敛
        List<OutboxEntry> first = state.claim(DOMAIN, 0, 50, 45_000);
        assertThat(first).hasSize(50);
        assertThat(first.get(0).getClaimToken()).isNotEqualTo(zombieToken);
        state.markSent(ids(first), first.get(0).getClaimToken());

        List<OutboxEntry> tail = state.claim(DOMAIN, 0, 50, 45_000);
        assertThat(tail).hasSize(10);
        state.markSent(ids(tail), tail.get(0).getClaimToken());

        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status = 1 AND is_deleted = 1", Integer.class))
                .as("全部行应收敛为 SENT").isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject("SELECT MIN(attempts) FROM bus_outbox", Integer.class))
                .as("租约回收不算失败，attempts 不应被虚增").isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_dead_letter", Integer.class))
                .as("不应产生死信").isZero();
    }

    private static List<Long> ids(List<OutboxEntry> rows) {
        return rows.stream().map(OutboxEntry::getId).toList();
    }

    private void insertRows(OutboxMapper mapper) {
        SnowflakeIdGenerator idGen = new SnowflakeIdGenerator(1);
        List<OutboxEntry> batch = new java.util.ArrayList<>(TOTAL);
        for (long aggregateId = 1; aggregateId <= TOTAL; aggregateId++) {
            OutboxEntry row = new OutboxEntry();
            row.setId(idGen.nextId());
            row.setEventId(UUID.randomUUID().toString());
            row.setTenantId(1L);
            row.setDomain(DOMAIN);
            row.setAggregateId(aggregateId);
            row.setAggregateVersion(1L);
            row.setShard(0);
            row.setOp("UPDATE");
            row.setSource("CHANGE");
            row.setPayloadJson("{\"aggregateId\":" + aggregateId + "}");
            row.setSchemaVersion(2);
            batch.add(row);
        }
        mapper.insert(batch);
    }
}
