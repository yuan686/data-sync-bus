package com.datasync.example.producer.dto;

import jakarta.validation.constraints.NotNull;

public record RepublishCommand(
        @NotNull Long tenantId
) {
}
