package com.datasync.example.producer.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;

public record RepublishCommand(
        @NotNull Long tenantId,
        String domain,
        @Size(max = 20) List<@NotBlank String> domains
) {
}
