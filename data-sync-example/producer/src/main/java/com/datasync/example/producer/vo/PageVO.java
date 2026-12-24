package com.datasync.example.producer.vo;

import java.util.List;

/**
 * 分页查询结果。
 *
 * @author yuan686
 */
public record PageVO<T>(long total, int pageNo, int pageSize, List<T> list) {
}
