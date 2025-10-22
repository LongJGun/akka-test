package com.example.akkatest.service;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import com.example.akkatest.domain.Job;
import com.example.akkatest.repository.TaskRepository;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import scala.concurrent.duration.Duration;

public class JobManagementService extends AbstractActor {
    public static Props props(TaskRepository repository, ActorRef engineManagementService) {
        return Props.create(JobManagementService.class, repository, engineManagementService);
    }

    public static final class FetchAndDispatchJobs {
    }

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final TaskRepository repository;
    private final ActorRef engineManagementService;
    private final Map<String, Job> runningJobs = new HashMap<>();
    private final Set<String> jobsAwaitingRetry = new HashSet<>();

    public JobManagementService(TaskRepository repository, ActorRef engineManagementService) {
        this.repository = repository;
        this.engineManagementService = engineManagementService;
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(FetchAndDispatchJobs.class, this::onFetchAndDispatchJobs)
                .match(EngineManagementService.EngineProvisioned.class, this::onEngineProvisioned)
                .match(EngineManagementService.EngineRejected.class, this::onEngineRejected)
                .match(EngineExecutionService.JobCompleted.class, this::onJobCompleted)
                .build();
    }

    private void onFetchAndDispatchJobs(FetchAndDispatchJobs command) {
        List<Job> pendingJobs = repository.fetchPendingJobs();
        if (pendingJobs.isEmpty()) {
            log.debug("No pending jobs available");
            return;
        }
        pendingJobs.forEach(job -> {
            log.info("Fetched job {} from repository", job.getId());
            repository.markJobAsRunning(job);
            runningJobs.put(job.getId(), job);
            jobsAwaitingRetry.remove(job.getId());
            engineManagementService.tell(new EngineManagementService.RequestEngine(job, getSelf()), getSelf());
        });
    }

    private void onEngineProvisioned(EngineManagementService.EngineProvisioned provisioned) {
        Job job = runningJobs.get(provisioned.getJob().getId());
        if (job == null) {
            log.warning("Received engine provisioning for unknown job {}", provisioned.getJob().getId());
            return;
        }
        jobsAwaitingRetry.remove(job.getId());
        log.info("Dispatching job {} to engine execution service {}", job.getId(), provisioned.getEngineExecutionService().path());
        provisioned.getEngineExecutionService().tell(new EngineExecutionService.ExecuteJob(job), getSelf());
    }

    private void onEngineRejected(EngineManagementService.EngineRejected rejected) {
        Job job = runningJobs.get(rejected.getJob().getId());
        if (job != null) {
            log.warning("Engine request rejected for job {}: {}", job.getId(), rejected.getReason());
            if (jobsAwaitingRetry.add(job.getId())) {
                scheduleEngineRetry(job);
            }
        }
    }

    private void onJobCompleted(EngineExecutionService.JobCompleted completed) {
        Job job = completed.getJob();
        if (runningJobs.remove(job.getId()) != null) {
            jobsAwaitingRetry.remove(job.getId());
            repository.markJobAsCompleted(job);
            log.info("Job {} completed with result: {}", job.getId(), completed.getResultSummary());
        } else {
            log.debug("Job completion received for unknown job {}", job.getId());
        }
    }

    private void scheduleEngineRetry(Job job) {
        getContext().getSystem().scheduler().scheduleOnce(
                Duration.create(2, TimeUnit.SECONDS),
                engineManagementService,
                new EngineManagementService.RequestEngine(job, getSelf()),
                getContext().dispatcher(),
                getSelf());
    }
}
