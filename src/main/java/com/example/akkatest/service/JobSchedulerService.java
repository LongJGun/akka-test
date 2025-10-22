package com.example.akkatest.service;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;
import akka.event.Logging;
import akka.event.LoggingAdapter;

public class JobSchedulerService extends AbstractActor {
    public static Props props(ActorRef jobManagementService) {
        return Props.create(JobSchedulerService.class, jobManagementService);
    }

    public static final class ScheduleTick {
    }

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final ActorRef jobManagementService;

    public JobSchedulerService(ActorRef jobManagementService) {
        this.jobManagementService = jobManagementService;
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ScheduleTick.class, tick -> {
                    log.info("Scheduler tick received, requesting pending jobs");
                    jobManagementService.tell(new JobManagementService.FetchAndDispatchJobs(), getSelf());
                })
                .build();
    }
}
