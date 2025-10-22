package com.example.akkatest;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import com.example.akkatest.domain.Job;
import com.example.akkatest.repository.InMemoryTaskRepository;
import com.example.akkatest.repository.MySqlTaskRepository;
import com.example.akkatest.repository.TaskRepository;
import com.example.akkatest.service.EngineManagementService;
import com.example.akkatest.service.JobManagementService;
import com.example.akkatest.service.JobSchedulerService;
import com.example.akkatest.service.ResourceManagementService;
import scala.concurrent.Await;
import scala.concurrent.duration.Duration;

import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class Application {
    private Application() {
    }

    public static void main(String[] args) {
        ActorSystem system = ActorSystem.create("distributed-job-platform");
        TaskRepository repository = createRepository();

        ActorRef resourceManager = system.actorOf(ResourceManagementService.props(), "resourceManager");
        ActorRef engineManager = system.actorOf(EngineManagementService.props(resourceManager), "engineManager");
        ActorRef jobManager = system.actorOf(JobManagementService.props(repository, engineManager), "jobManager");
        ActorRef jobScheduler = system.actorOf(JobSchedulerService.props(jobManager), "jobScheduler");

        system.scheduler().schedule(
                Duration.Zero(),
                Duration.create(5, TimeUnit.SECONDS),
                jobScheduler,
                new JobSchedulerService.ScheduleTick(),
                system.dispatcher(),
                ActorRef.noSender());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            system.terminate();
            try {
                Await.result(system.whenTerminated(), Duration.create(10, TimeUnit.SECONDS));
            } catch (Exception ignored) {
            }
        }));
    }

    private static TaskRepository createRepository() {
        String url = System.getenv("MYSQL_URL");
        String user = System.getenv("MYSQL_USER");
        String password = System.getenv("MYSQL_PASSWORD");
        if (url != null && user != null && password != null) {
            return new MySqlTaskRepository(url, user, password);
        }
        return new InMemoryTaskRepository(Arrays.asList(
                new Job(UUID.randomUUID().toString(), "Process daily report"),
                new Job(UUID.randomUUID().toString(), "Sync analytics data"),
                new Job(UUID.randomUUID().toString(), "Generate invoices")
        ));
    }
}
