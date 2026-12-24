package com.datasync.example.producer.bus;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;

/**
 * 示例重发接口的请求参数。
 *
 * @author yuan686
 */
public record RepublishCommand(
        @NotNull Long tenantId,
        String domain,
        @Size(max = 20) List<@NotBlank String> domains
) {
}
