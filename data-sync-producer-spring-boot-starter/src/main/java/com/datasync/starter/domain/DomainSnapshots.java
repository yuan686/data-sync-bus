package com.datasync.starter.domain;

import com.datasync.common.support.Batches;
import com.datasync.common.support.BusConstants;
import com.datasync.starter.support.BusinessException;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 数据域快照读取与缺行校验的共用入口，统一按 {@link BusConstants#CHUNK_SIZE} 分批。
 *
 * @author yuan686
 */
public final class DomainSnapshots {

    private DomainSnapshots() {
    }

    /**
     * 按主键分批读取快照并合并结果。
     *
     * @param dataDomain 数据域
     * @param ids        聚合主键
     * @return 主键到快照的合并结果
     */
    public static Map<Long, ?> load(DataDomain<?> dataDomain, Collection<Long> ids) {
        Map<Long, Object> loaded = new LinkedHashMap<>();
        Batches.forEachChunk(ids, BusConstants.CHUNK_SIZE,
                chunk -> loaded.putAll(dataDomain.loadSnapshot(chunk)));
        return loaded;
    }

    /**
     * 未查到快照时的统一异常文案。
     *
     * @param domain  数据域
     * @param missing 缺失主键
     * @return 异常文案
     */
    public static String missingMessage(String domain, Collection<Long> missing) {
        return "数据域 " + domain + " 未查到主键 " + missing + " 的快照，"
                + "请确认业务数据已写入且快照查询能读到这些记录";
    }

    /**
     * 校验指定主键都能在已加载结果中读到快照。
     *
     * @param domain 数据域
     * @param loaded 已加载快照
     * @param ids    需要校验的主键
     * @throws BusinessException 存在缺失主键
     */
    public static void requirePresent(String domain, Map<Long, ?> loaded, Collection<Long> ids) {
        List<Long> missing = ids.stream().filter(id -> loaded.get(id) == null).toList();
        if (!missing.isEmpty()) {
            throw new BusinessException(missingMessage(domain, missing));
        }
    }

    /**
     * 需要按主键读快照时必须已装配对应 DataDomain。
     *
     * @param domain     数据域
     * @param dataDomain 已装配的数据域，可为空
     * @return 非空数据域
     * @throws IllegalStateException 未装配
     */
    public static DataDomain<?> requireDataDomain(String domain, DataDomain<?> dataDomain) {
        if (dataDomain == null) {
            throw new IllegalStateException(missingDataDomainMessage(domain));
        }
        return dataDomain;
    }

    /**
     * @param domain 数据域
     * @return 缺少 DataDomain 的统一异常文案
     */
    public static String missingDataDomainMessage(String domain) {
        return "数据域 " + domain + " 没有对应的 DataDomain，不能按主键发布";
    }
}
