package com.datasync.example.producer.bus;

import com.datasync.common.republish.RepublishBatchView;
import com.datasync.common.republish.RepublishRequest;
import com.datasync.example.common.ApiException;
import com.datasync.example.common.ErrorCode;
import com.datasync.starter.config.DomainComponents;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.republish.RepublishService;
import com.datasync.starter.support.NotFoundException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 ManualRepublishService 的行为。
 * @author yuan686
 */
class ManualRepublishServiceTest {

    private final RepublishService productRepublish = mock(RepublishService.class);
    private final RepublishService detailRepublish = mock(RepublishService.class);
    private final ManualRepublishService service = new ManualRepublishServiceImpl(registry());

    @Test
    void omittedDomainCreatesBatchForEveryConfiguredDomain() {
        when(productRepublish.createManual(eq(1L), any())).thenReturn(view("example-product", 11L));
        when(detailRepublish.createManual(eq(1L), any())).thenReturn(view("example-product-detail", 12L));

        List<RepublishBatchView> batches = service.createRepublishBatches(1L, new RepublishCommand(null, null));

        assertEquals(List.of(11L, 12L), batches.stream().map(RepublishBatchView::getBatchId).toList());
        ArgumentCaptor<RepublishRequest> request = ArgumentCaptor.forClass(RepublishRequest.class);
        verify(productRepublish).createManual(eq(1L), request.capture());
        assertEquals(Boolean.FALSE, request.getValue().getNightOnly());
    }

    @Test
    void singleDomainStillCreatesOnlyThatDomain() {
        when(detailRepublish.createManual(eq(1L), any())).thenReturn(view("example-product-detail", 12L));

        List<RepublishBatchView> batches = service.createRepublishBatches(
                1L, new RepublishCommand("example-product-detail", null));

        assertEquals(List.of("example-product-detail"), batches.stream().map(RepublishBatchView::getDomain).toList());
        verify(productRepublish, never()).createManual(any(), any());
    }

    @Test
    void domainsCreateOneBatchPerDomainAndIgnoreDuplicates() {
        when(productRepublish.createManual(eq(1L), any())).thenReturn(view("example-product", 11L));
        when(detailRepublish.createManual(eq(1L), any())).thenReturn(view("example-product-detail", 12L));

        List<RepublishBatchView> batches = service.createRepublishBatches(1L, new RepublishCommand(
                null, List.of("example-product", "example-product-detail", "example-product")));

        assertEquals(List.of("example-product", "example-product-detail"),
                batches.stream().map(RepublishBatchView::getDomain).toList());
    }

    @Test
    void unknownDomainDoesNotCreateAnyBatch() {
        ApiException error = assertThrows(ApiException.class, () -> service.createRepublishBatches(
                1L, new RepublishCommand(null, List.of("example-product", "unknown-domain"))));

        assertEquals(ErrorCode.INVALID_ARGUMENT, error.code());
        verify(productRepublish, never()).createManual(any(), any());
        verify(detailRepublish, never()).createManual(any(), any());
    }

    @Test
    void rejectsDomainAndDomainsTogether() {
        ApiException error = assertThrows(ApiException.class, () -> service.createRepublishBatches(
                1L, new RepublishCommand("example-product", List.of("example-product-detail"))));

        assertEquals(ErrorCode.INVALID_ARGUMENT, error.code());
        verify(productRepublish, never()).createManual(any(), any());
    }

    @Test
    void getWithoutDomainFindsBatchInLaterDomain() {
        when(productRepublish.get(eq(1L), any())).thenThrow(new NotFoundException("重发批次不存在或不属于当前租户"));
        when(detailRepublish.get(eq(1L), any())).thenReturn(view("example-product-detail", 12L));

        RepublishBatchView view = service.getRepublishBatch(12L, 1L, null);

        assertEquals("example-product-detail", view.getDomain());
        assertEquals(12L, view.getBatchId());
    }

    @Test
    void getMissingBatchReturnsNotFound() {
        when(productRepublish.get(eq(1L), any())).thenThrow(new NotFoundException("重发批次不存在或不属于当前租户"));
        when(detailRepublish.get(eq(1L), any())).thenThrow(new NotFoundException("重发批次不存在或不属于当前租户"));

        ApiException error = assertThrows(ApiException.class, () -> service.getRepublishBatch(99L, 1L, null));
        assertEquals(ErrorCode.NOT_FOUND, error.code());
    }

    private DomainRegistry registry() {
        Map<String, DomainComponents> components = new LinkedHashMap<>();
        components.put("example-product", host("example-product", productRepublish));
        components.put("example-product-detail", host("example-product-detail", detailRepublish));
        return new DomainRegistry("example-product", components);
    }

    private static DomainComponents host(String domain, RepublishService republish) {
        return new DomainComponents(domain, null, null, null, null, null, null, null, republish);
    }

    private static RepublishBatchView view(String domain, long batchId) {
        RepublishBatchView view = new RepublishBatchView();
        view.setDomain(domain);
        view.setBatchId(batchId);
        return view;
    }
}
