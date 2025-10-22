package com.example.akkatest.service;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;
import akka.actor.Terminated;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import com.example.akkatest.domain.Job;
import com.example.akkatest.domain.ResourceLease;

import java.util.HashMap;
import java.util.Map;

public class EngineManagementService extends AbstractActor {
    public static Props props(ActorRef resourceManagementService) {
        return Props.create(EngineManagementService.class, resourceManagementService);
    }

    public static final class RequestEngine {
        private final Job job;
        private final ActorRef jobManagementService;

        public RequestEngine(Job job, ActorRef jobManagementService) {
            this.job = job;
            this.jobManagementService = jobManagementService;
        }

        public Job getJob() {
            return job;
        }

        public ActorRef getJobManagementService() {
            return jobManagementService;
        }
    }

    public static final class EngineProvisioned {
        private final Job job;
        private final ActorRef engineExecutionService;

        public EngineProvisioned(Job job, ActorRef engineExecutionService) {
            this.job = job;
            this.engineExecutionService = engineExecutionService;
        }

        public Job getJob() {
            return job;
        }

        public ActorRef getEngineExecutionService() {
            return engineExecutionService;
        }
    }

    public static final class EngineRejected {
        private final Job job;
        private final String reason;

        public EngineRejected(Job job, String reason) {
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

    private static final class PendingRequest {
        private final Job job;
        private final ActorRef jobManagementService;

        private PendingRequest(Job job, ActorRef jobManagementService) {
            this.job = job;
            this.jobManagementService = jobManagementService;
        }
    }

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final ActorRef resourceManagementService;
    private final Map<String, PendingRequest> jobIdToPendingRequest = new HashMap<>();
    private final Map<String, ResourceLease> jobIdToLease = new HashMap<>();
    private final Map<String, ActorRef> jobIdToExecution = new HashMap<>();
    private final Map<String, Job> jobIdToJob = new HashMap<>();

    public EngineManagementService(ActorRef resourceManagementService) {
        this.resourceManagementService = resourceManagementService;
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(RequestEngine.class, this::onRequestEngine)
                .match(ResourceManagementService.ResourcesAllocated.class, this::onResourcesAllocated)
                .match(ResourceManagementService.ResourcesDenied.class, this::onResourcesDenied)
                .match(EngineExecutionService.ExecutionFinished.class, this::onExecutionFinished)
                .match(Terminated.class, this::onTerminated)
                .build();
    }

    private void onRequestEngine(RequestEngine request) {
        Job job = request.getJob();
        log.info("Requesting engine for job {}", job.getId());
        jobIdToPendingRequest.put(job.getId(), new PendingRequest(job, request.getJobManagementService()));
        resourceManagementService.tell(new ResourceManagementService.RequestResources(job), getSelf());
    }

    private void onResourcesAllocated(ResourceManagementService.ResourcesAllocated allocated) {
        PendingRequest pending = jobIdToPendingRequest.remove(allocated.getJob().getId());
        if (pending == null) {
            log.warning("No pending request found for allocated job {}", allocated.getJob().getId());
            resourceManagementService.tell(new ResourceManagementService.ReleaseResources(allocated.getJob(), allocated.getLease()), getSelf());
            return;
        }
        log.info("Resources allocated for job {}, creating engine execution service", allocated.getJob().getId());
        ActorRef engineExecutionService = getContext().actorOf(
                EngineExecutionService.props(allocated.getJob(), pending.jobManagementService, getSelf(), allocated.getLease()),
                "engine-execution-" + allocated.getJob().getId());
        getContext().watch(engineExecutionService);
        jobIdToLease.put(allocated.getJob().getId(), allocated.getLease());
        jobIdToExecution.put(allocated.getJob().getId(), engineExecutionService);
        jobIdToJob.put(allocated.getJob().getId(), allocated.getJob());
        pending.jobManagementService.tell(new EngineProvisioned(allocated.getJob(), engineExecutionService), getSelf());
    }

    private void onResourcesDenied(ResourceManagementService.ResourcesDenied denied) {
        PendingRequest pending = jobIdToPendingRequest.remove(denied.getJob().getId());
        if (pending != null) {
            log.warning("Resource request denied for job {}: {}", denied.getJob().getId(), denied.getReason());
            pending.jobManagementService.tell(new EngineRejected(denied.getJob(), denied.getReason()), getSelf());
        }
    }

    private void onExecutionFinished(EngineExecutionService.ExecutionFinished finished) {
        String jobId = finished.getJob().getId();
        log.info("Engine execution finished for job {}", jobId);
        jobIdToExecution.remove(jobId);
        ResourceLease lease = jobIdToLease.remove(jobId);
        Job job = jobIdToJob.remove(jobId);
        if (lease != null) {
            resourceManagementService.tell(new ResourceManagementService.ReleaseResources(job != null ? job : finished.getJob(), lease), getSelf());
        }
        getContext().stop(getSender());
    }

    private void onTerminated(Terminated terminated) {
        ActorRef actor = terminated.actor();
        String targetJobId = null;
        for (Map.Entry<String, ActorRef> entry : jobIdToExecution.entrySet()) {
            if (entry.getValue().equals(actor)) {
                targetJobId = entry.getKey();
                break;
            }
        }
        if (targetJobId != null) {
            log.info("Engine execution actor {} terminated for job {}", actor.path(), targetJobId);
            jobIdToExecution.remove(targetJobId);
            ResourceLease lease = jobIdToLease.remove(targetJobId);
            Job job = jobIdToJob.remove(targetJobId);
            if (lease != null && job != null) {
                resourceManagementService.tell(new ResourceManagementService.ReleaseResources(job, lease), getSelf());
            }
        }
    }
}
