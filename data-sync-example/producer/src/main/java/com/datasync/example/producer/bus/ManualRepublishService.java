package com.datasync.example.producer.bus;

import com.datasync.common.republish.RepublishBatchView;

import java.util.List;

/**
 * 手动重发服务接口：按数据域建批并查询进度。
 *
 * @author yuan686
 */
public interface ManualRepublishService {

    /**
     * 按认证租户与指定数据域创建手动重发批次。
     *
     * @param tenantId 认证后的租户 ID
     * @param command 数据域选择参数
     * @return 各数据域创建的批次列表
     */
    List<RepublishBatchView> createRepublishBatches(long tenantId, RepublishCommand command);

    /**
     * 查询指定租户下的重发批次进度。
     *
     * @param batchId 批次主键
     * @param tenantId 认证后的租户 ID
     * @param domain 数据域，留空时在已配置域中查找
     * @return 重发批次视图
     */
    RepublishBatchView getRepublishBatch(long batchId, long tenantId, String domain);
}
