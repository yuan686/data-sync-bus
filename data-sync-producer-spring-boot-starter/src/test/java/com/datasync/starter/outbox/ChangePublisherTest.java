package com.datasync.starter.outbox;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.Operation;
import com.datasync.starter.config.DomainComponents;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.domain.TenantDataDomain;
import com.datasync.starter.domain.TenantSnapshotReader;
import com.datasync.starter.support.BusinessException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * 验证 ChangePublisher 的行为。
 * @author yuan686
 */
class ChangePublisherTest {

    record Category(Long id, String name) {
    }

    private static final DomainKey<Category> CATEGORY = DomainKey.of("asset-category", Category.class);

    private final OutboxWriter writer = mock(OutboxWriter.class);
    private final CategoryReader reader = new CategoryReader();
    private final ChangePublisher publisher = new ChangePublisher(registry(new CategoryDomain(reader)));

    @AfterEach
    void clearTransaction() {
        TransactionSynchronizationManager.clear();
    }

    @Test
    void loadsSnapshotsInBatchesAndRemovesDuplicates() {
        beginTransaction();
        List<Long> ids = new ArrayList<>(LongStream.rangeClosed(1, 501).boxed().toList());
        ids.add(1L);

        publisher.publish(CATEGORY, 1L, ids, Operation.UPDATE);
        fireBeforeCommit();

        assertThat(reader.queries).extracting(Collection::size).contains(500, 1);
        List<Map<Long, OutboxWrite>> written = written(Operation.UPDATE, 1);
        assertThat(written.get(0)).hasSize(501);
        assertThat(written.get(0).get(501L).payloadJson()).contains("\"name\":\"分类501\"");
    }

    @Test
    void rejectsWhenAnySnapshotIsMissing() {
        beginTransaction();
        reader.missing = 2L;

        assertThatThrownBy(() -> publisher.publish(CATEGORY, 1L, List.of(1L, 2L), Operation.CREATE))
                .isInstanceOf(BusinessException.class).hasMessageContaining("未查到主键").hasMessageContaining("[2]");
        verifyNoInteractions(writer);
    }

    @Test
    void deletesWithoutReadingBusinessRows() {
        beginTransaction();

        publisher.delete(CATEGORY, 1L, List.of(7L));
        fireBeforeCommit();

        assertThat(reader.queries).isEmpty();
        assertThat(written(Operation.DELETE, 1).get(0).get(7L).payloadJson()).isEqualTo("{}");
    }

    @Test
    void rejectsOutsideTransactionBeforeQuerying() {
        assertThatThrownBy(() -> publisher.publish(CATEGORY, 1L, List.of(1L), Operation.UPDATE))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("必须处于真实事务内");
        assertThatThrownBy(() -> publisher.delete(CATEGORY, 1L, List.of(1L)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("必须处于真实事务内");
        assertThat(reader.queries).isEmpty();
    }

    @Test
    void rejectsDeleteThroughPublishAndNullIds() {
        beginTransaction();

        assertThatThrownBy(() -> publisher.publish(CATEGORY, 1L, List.of(1L), Operation.DELETE))
                .isInstanceOf(BusinessException.class).hasMessageContaining("delete");
        assertThatThrownBy(() -> publisher.delete(CATEGORY, 1L, java.util.Arrays.asList(1L, null)))
                .isInstanceOf(BusinessException.class).hasMessageContaining("聚合主键不能为空");
    }

    @Test
    void idModePublishesIdsWithoutLoadingSnapshots() {
        beginTransaction();
        ChangePublisher idPublisher = new ChangePublisher(registry(new CategoryDomain(reader),
                com.datasync.common.envelope.PayloadMode.ID));

        idPublisher.publish(CATEGORY, 1L, List.of(1L, 2L), Operation.UPDATE);
        fireBeforeCommit();

        assertThat(reader.queries).isEmpty();
        Map<Long, OutboxWrite> items = written(Operation.UPDATE, 1).get(0);
        assertThat(items.get(1L).payloadJson()).isEqualTo("{}");
        assertThat(items.get(2L).payloadJson()).isEqualTo("{}");
    }

    @Test
    void doesNothingWhenDomainIsNotConfigured() {
        publisher.publish(DomainKey.of("asset-type", Category.class), 1L, List.of(1L), Operation.UPDATE);

        assertThat(reader.queries).isEmpty();
        verifyNoInteractions(writer);
    }

    @Test
    void failsClearlyWhenDataDomainIsMissing() {
        beginTransaction();

        assertThatThrownBy(() -> new ChangePublisher(registry(null))
                .publish(CATEGORY, 1L, List.of(1L), Operation.UPDATE))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("DataDomain");
    }

    @Test
    void tenantDomainUsesTenantAsOnlyScope() {
        CategoryDomain domain = new CategoryDomain(reader);

        assertThat(domain.domain()).isEqualTo("asset-category");
        assertThat(domain.nextScope(9L, null, null)).isEqualTo(9L);
        assertThat(domain.nextScope(9L, 9L, null)).isNull();
        assertThatThrownBy(() -> domain.count(9L, List.of(5L))).isInstanceOf(BusinessException.class);
    }

    private DomainRegistry registry(CategoryDomain dataDomain) {
        return registry(dataDomain, com.datasync.common.envelope.PayloadMode.PAYLOAD);
    }

    private DomainRegistry registry(CategoryDomain dataDomain, com.datasync.common.envelope.PayloadMode payloadMode) {
        ChangeRecorder recorder = new ChangeRecorder(writer, mock(OutboxNotification.class), CATEGORY.name(),
                CATEGORY.name(), 204800, dataDomain, payloadMode);
        return new DomainRegistry(CATEGORY.name(), Map.of(CATEGORY.name(), new DomainComponents(CATEGORY.name(),
                dataDomain, null, recorder, null, null, null, null, null)));
    }

    @SuppressWarnings("unchecked")
    private List<Map<Long, OutboxWrite>> written(Operation op, int times) {
        ArgumentCaptor<Map<Long, OutboxWrite>> items = ArgumentCaptor.forClass(Map.class);
        verify(writer, times(times)).write(eq("asset-category"), eq(1L), items.capture(),
                eq(ChangeSource.CHANGE), any());
        items.getAllValues().forEach(batch -> batch.values()
                .forEach(item -> assertThat(item.op()).isEqualTo(op)));
        return items.getAllValues();
    }

    private static void beginTransaction() {
        TransactionSynchronizationManager.setActualTransactionActive(true);
        TransactionSynchronizationManager.initSynchronization();
    }

    private static void fireBeforeCommit() {
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            synchronization.beforeCommit(false);
        }
    }

    private static class CategoryDomain extends TenantDataDomain<Category> {

        CategoryDomain(TenantSnapshotReader<Category> reader) {
            super(CATEGORY, reader, Category::id);
        }
    }

    private static class CategoryReader implements TenantSnapshotReader<Category> {

        private final List<Collection<Long>> queries = new ArrayList<>();
        private Long missing;

        @Override
        public List<Category> selectSnapshots(Collection<Long> ids) {
            queries.add(ids);
            return ids.stream().filter(id -> !id.equals(missing)).map(id -> new Category(id, "分类" + id)).toList();
        }

        @Override
        public Long selectNextTenant(Long afterTenantId) {
            return null;
        }

        @Override
        public List<Long> selectIdPage(Long tenantId, Long afterId, int limit) {
            return List.of();
        }

        @Override
        public long countRows(Long tenantId) {
            return 0;
        }
    }
}
