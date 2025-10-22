package com.example.akkatest.service;

import akka.actor.AbstractActor;
import akka.actor.Props;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import com.example.akkatest.domain.Job;
import com.example.akkatest.domain.ResourceLease;

import java.util.HashMap;
import java.util.Map;

public class ResourceManagementService extends AbstractActor {
    public static Props props(int capacity) {
        return Props.create(ResourceManagementService.class, capacity);
    }

    public static Props props() {
        return props(4);
    }

    public static final class RequestResources {
        private final Job job;

        public RequestResources(Job job) {
            this.job = job;
        }

        public Job getJob() {
            return job;
        }
    }

    public static final class ResourcesAllocated {
        private final Job job;
        private final ResourceLease lease;

        public ResourcesAllocated(Job job, ResourceLease lease) {
            this.job = job;
            this.lease = lease;
        }

        public Job getJob() {
            return job;
        }

        public ResourceLease getLease() {
            return lease;
        }
    }

    public static final class ResourcesDenied {
        private final Job job;
        private final String reason;

        public ResourcesDenied(Job job, String reason) {
            this.job = job;
            this.reason = reason;
        }

        public Job getJob() {
            return job;
        }

        public String getReason() {
            return reason;
        }
    }

    public static final class ReleaseResources {
        private final Job job;
        private final ResourceLease lease;

        public ReleaseResources(Job job, ResourceLease lease) {
            this.job = job;
            this.lease = lease;
        }

        public Job getJob() {
            return job;
        }

        public ResourceLease getLease() {
            return lease;
        }
    }

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final int capacity;
    private final Map<String, ResourceLease> allocations = new HashMap<>();

    public ResourceManagementService(int capacity) {
        this.capacity = capacity;
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(RequestResources.class, this::onRequestResources)
                .match(ReleaseResources.class, this::onReleaseResources)
                .build();
    }

    private void onRequestResources(RequestResources request) {
        if (allocations.size() >= capacity) {
            log.warning("Resource capacity exhausted for job {}", request.getJob().getId());
            getSender().tell(new ResourcesDenied(request.getJob(), "Capacity exhausted"), getSelf());
            return;
        }
        ResourceLease lease = ResourceLease.create();
        allocations.put(request.getJob().getId(), lease);
        log.info("Allocated resource {} for job {}", lease.getId(), request.getJob().getId());
        getSender().tell(new ResourcesAllocated(request.getJob(), lease), getSelf());
    }

    private void onReleaseResources(ReleaseResources release) {
        ResourceLease lease = allocations.remove(release.getJob().getId());
        if (lease != null) {
            log.info("Released resource {} for job {}", lease.getId(), release.getJob().getId());
        }
    }
}
