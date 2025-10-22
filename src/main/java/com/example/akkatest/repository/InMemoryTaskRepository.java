package com.example.akkatest.repository;

import com.example.akkatest.domain.Job;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class InMemoryTaskRepository implements TaskRepository {
    private final Deque<Job> pendingJobs = new ArrayDeque<>();
    private final ConcurrentMap<String, Job> runningJobs = new ConcurrentHashMap<>();

    public InMemoryTaskRepository(List<Job> seedJobs) {
        pendingJobs.addAll(seedJobs);
    }

    @Override
    public synchronized List<Job> fetchPendingJobs() {
        if (pendingJobs.isEmpty()) {
            return new ArrayList<>();
        }
        Job job = pendingJobs.pollFirst();
        if (job == null) {
            return new ArrayList<>();
        }
        List<Job> jobs = new ArrayList<>(1);
        jobs.add(job);
        return jobs;
    }

    @Override
    public void markJobAsRunning(Job job) {
        runningJobs.put(job.getId(), job);
    }

    @Override
    public void markJobAsCompleted(Job job) {
        runningJobs.remove(job.getId());
    }

    public synchronized void addJob(Job job) {
        pendingJobs.addLast(job);
    }
}
