package com.datasync.example.producer.bus;

import com.datasync.common.republish.RepublishBatchView;
import com.datasync.common.republish.RepublishQuery;
import com.datasync.common.republish.RepublishRequest;
import com.datasync.example.common.ApiException;
import com.datasync.example.common.ErrorCode;
import com.datasync.starter.config.DomainComponents;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.support.NotFoundException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 手动重发服务实现：按数据域建批并查询进度。批量请求会为每个域各建一个批次。
 *
 * @author yuan686
 */
@Service
public class ManualRepublishServiceImpl implements ManualRepublishService {

    private final DomainRegistry registry;

    public ManualRepublishServiceImpl(DomainRegistry registry) {
        this.registry = registry;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public List<RepublishBatchView> createRepublishBatches(long tenantId, RepublishCommand command) {
        List<String> domains = resolveDomains(command);
        List<RepublishBatchView> batches = new ArrayList<>(domains.size());
        for (String domain : domains) {
            RepublishRequest request = new RepublishRequest();
            request.setDomain(domain);
            request.setNightOnly(false);
            batches.add(registry.republishService(domain).createManual(tenantId, request));
        }
        return batches;
    }

    @Override
    public RepublishBatchView getRepublishBatch(long batchId, long tenantId, String domain) {
        if (StringUtils.hasText(domain)) {
            return lookup(requireKnown(domain.trim()), batchId, tenantId);
        }
        for (String configured : configuredDomains()) {
            try {
                return lookup(configured, batchId, tenantId);
            } catch (ApiException ex) {
                if (ex.code() != ErrorCode.NOT_FOUND) {
                    throw ex;
                }
            }
        }
        throw ApiException.notFound("重发批次不存在或不属于当前租户");
    }

    private RepublishBatchView lookup(String domain, long batchId, long tenantId) {
        RepublishQuery query = new RepublishQuery();
        query.setBatchId(batchId);
        query.setDomain(domain);
        try {
            return registry.republishService(domain).get(tenantId, query);
        } catch (NotFoundException ex) {
            throw ApiException.notFound(ex.getMessage());
        }
    }

    private List<String> resolveDomains(RepublishCommand command) {
        boolean hasDomain = StringUtils.hasText(command.domain());
        boolean hasDomains = command.domains() != null && !command.domains().isEmpty();
        if (hasDomain && hasDomains) {
            throw ApiException.invalid("domain 与 domains 不能同时传入");
        }
        if (hasDomains) {
            Set<String> unique = new LinkedHashSet<>();
            for (String domain : command.domains()) {
                unique.add(requireKnown(domain.trim()));
            }
            return List.copyOf(unique);
        }
        if (hasDomain) {
            return List.of(requireKnown(command.domain().trim()));
        }
        return configuredDomains();
    }

    private String requireKnown(String domain) {
        if (!configuredDomains().contains(domain)) {
            throw ApiException.invalid("不支持的数据域: " + domain);
        }
        return domain;
    }

    private List<String> configuredDomains() {
        return registry.all().stream().map(DomainComponents::domain).toList();
    }
}
