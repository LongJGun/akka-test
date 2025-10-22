package com.example.akkatest.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public final class ResourceLease {
    private final String id;
    private final Instant createdAt;

    public ResourceLease(String id, Instant createdAt) {
        this.id = Objects.requireNonNull(id, "id");
        this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
    }

    public static ResourceLease create() {
        return new ResourceLease(UUID.randomUUID().toString(), Instant.now());
    }

    public String getId() {
        return id;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    @Override
    public String toString() {
        return "ResourceLease{" +
                "id='" + id + '\'' +
                ", createdAt=" + createdAt +
                '}';
    }
}
