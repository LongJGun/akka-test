package com.example.akkatest.repository;

import com.example.akkatest.domain.Job;

import java.util.List;

public interface TaskRepository {
    List<Job> fetchPendingJobs();

    void markJobAsRunning(Job job);

    void markJobAsCompleted(Job job);
}
