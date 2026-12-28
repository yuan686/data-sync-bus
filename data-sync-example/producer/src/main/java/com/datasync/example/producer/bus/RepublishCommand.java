package com.datasync.example.producer.bus;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.List;

/**
 * 示例重发接口的请求参数。租户由认证上下文提供，不接受客户端传入。
 *
 * @author yuan686
 */
public record RepublishCommand(
        String domain,
        @Size(max = 20) List<@NotBlank String> domains
) {
}
