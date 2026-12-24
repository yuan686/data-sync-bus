package com.datasync.example.producer.vo;

import java.util.List;

public record PageVO<T>(long total, int pageNo, int pageSize, List<T> list) {
}
