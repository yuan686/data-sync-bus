package com.datasync.example.common;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/**
 * 分页查询条件，供示例服务的列表接口复用。
 *
 * @param pageNo 页码，从 1 开始，默认 1，上限 100000，避免深分页偏移量溢出
 * @param pageSize 每页条数，默认 20，上限 200
 * @author yuan686
 */
public record PageQuery(
        @Min(1) @Max(100000) int pageNo,
        @Min(1) @Max(200) int pageSize
) {

    public PageQuery {
        if (pageNo == 0) {
            pageNo = 1;
        }
        if (pageSize == 0) {
            pageSize = 20;
        }
    }

    /**
     * @return 数据库分页偏移量
     */
    public int offset() {
        return (pageNo - 1) * pageSize;
    }
}
