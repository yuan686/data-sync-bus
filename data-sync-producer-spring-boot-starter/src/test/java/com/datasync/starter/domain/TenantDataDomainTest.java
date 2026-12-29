package com.datasync.starter.domain;

import com.datasync.common.domain.DomainKey;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 验证 TenantDataDomain 的行为。
 * @author yuan686
 */
class TenantDataDomainTest {

    @Test
    void loadSnapshotBatchesInClauses() {
        RecordingReader reader = new RecordingReader();
        SampleDomain domain = new SampleDomain(reader);
        List<Long> ids = LongStream.rangeClosed(1, 501).boxed().toList();

        Map<Long, Sample> loaded = domain.loadSnapshot(ids);

        assertEquals(501, loaded.size());
        assertEquals(2, reader.queries.size());
        assertEquals(500, reader.queries.get(0).size());
        assertEquals(1, reader.queries.get(1).size());
        assertEquals(1L, loaded.get(1L).id());
        assertEquals(501L, loaded.get(501L).id());
    }

    @Test
    void loadSnapshotEmptyDoesNotQuery() {
        RecordingReader reader = new RecordingReader();
        assertEquals(Map.of(), new SampleDomain(reader).loadSnapshot(List.of()));
        assertEquals(0, reader.queries.size());
    }

    private record Sample(long id) {
    }

    private static final class SampleDomain extends TenantDataDomain<Sample> {
        SampleDomain(TenantSnapshotReader<Sample> reader) {
            super(DomainKey.of("sample", Sample.class), reader, Sample::id);
        }
    }

    private static final class RecordingReader implements TenantSnapshotReader<Sample> {
        private final List<Collection<Long>> queries = new ArrayList<>();

        @Override
        public List<Sample> selectSnapshots(Collection<Long> ids) {
            queries.add(List.copyOf(ids));
            return ids.stream().map(Sample::new).toList();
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
