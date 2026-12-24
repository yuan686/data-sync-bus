package com.datasync.starter.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/** bus_aggregate_version：同聚合事务内版本计数器。 */
@Data
@TableName("bus_aggregate_version")
public class AggregateVersion {

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    @TableField("domain")
    private String domain;
    @TableField("aggregate_id")
    private Long aggregateId;
    @TableField("version")
    private Long version;
    @TableField("is_deleted")
    private Integer isDeleted;
    @TableField("created_by")
    private Long createdBy;
    @TableField("created_time")
    private LocalDateTime createdTime;
    @TableField("updated_by")
    private Long updatedBy;
    @TableField("updated_time")
    private LocalDateTime updatedTime;
}
