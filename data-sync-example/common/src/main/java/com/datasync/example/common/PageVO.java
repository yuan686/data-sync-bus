package com.datasync.example.common;

import java.util.List;

/**
 * 分页查询结果。
 *
 * @param total 满足条件的总记录数
 * @param pageNo 当前页码，从 1 开始
 * @param pageSize 每页条数
 * @param list 当前页记录
 * @param <T> 记录类型
 * @author yuan686
 */
public record PageVO<T>(long total, int pageNo, int pageSize, List<T> list) {
}
