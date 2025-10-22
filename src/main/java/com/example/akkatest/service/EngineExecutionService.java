package com.example.akkatest.service;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import com.example.akkatest.domain.Job;
import com.example.akkatest.domain.ResourceLease;
import scala.concurrent.duration.Duration;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class EngineExecutionService extends AbstractActor {
    public static Props props(Job job, ActorRef jobManagementService, ActorRef engineManagementService, ResourceLease lease) {
        return Props.create(EngineExecutionService.class, job, jobManagementService, engineManagementService, lease);
    }

    public static final class ExecuteJob {
        private final Job job;

        public ExecuteJob(Job job) {
            this.job = job;
        }

        public Job getJob() {
            return job;
        }
    }

    public static final class JobCompleted {
        private final Job job;
        private final boolean success;
        private final String resultSummary;

        public JobCompleted(Job job, boolean success, String resultSummary) {
            this.job = job;
            this.success = success;
            this.resultSummary = resultSummary;
        }

        public Job getJob() {
            return job;
        }

        public boolean isSuccess() {
            return success;
        }

        public String getResultSummary() {
            return resultSummary;
        }
    }

    public static final class ExecutionFinished {
        private final Job job;
        private final ResourceLease lease;

        public ExecutionFinished(Job job, ResourceLease lease) {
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

    private static final class CompleteExecution {
    }

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final Job job;
    private final ActorRef jobManagementService;
    private final ActorRef engineManagementService;
    private final ResourceLease resourceLease;
    private boolean running;

    public EngineExecutionService(Job job, ActorRef jobManagementService, ActorRef engineManagementService, ResourceLease lease) {
        this.job = Objects.requireNonNull(job, "job");
        this.jobManagementService = Objects.requireNonNull(jobManagementService, "jobManagementService");
        this.engineManagementService = Objects.requireNonNull(engineManagementService, "engineManagementService");
        this.resourceLease = Objects.requireNonNull(lease, "lease");
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ExecuteJob.class, this::onExecuteJob)
                .match(CompleteExecution.class, this::onCompleteExecution)
                .build();
    }

    private void onExecuteJob(ExecuteJob command) {
        if (!command.getJob().getId().equals(job.getId())) {
            log.warning("Received execution request for mismatched job {} while managing {}", command.getJob().getId(), job.getId());
            return;
        }
        if (running) {
            log.debug("Job {} is already running", job.getId());
            return;
        }
        running = true;
        log.info("Starting execution for job {}", job.getId());
        getContext().getSystem().scheduler().scheduleOnce(
                Duration.create(1, TimeUnit.SECONDS),
                getSelf(),
                new CompleteExecution(),
                getContext().dispatcher(),
                getSelf());
    }

    private void onCompleteExecution(CompleteExecution complete) {
        log.info("Completed execution for job {}", job.getId());
        jobManagementService.tell(new JobCompleted(job, true, "Execution finished"), getSelf());
        engineManagementService.tell(new ExecutionFinished(job, resourceLease), getSelf());
    }
}
