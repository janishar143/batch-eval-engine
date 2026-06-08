package com.batch.eval.job;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public final class JobStore {
    private final ConcurrentHashMap<String, JobRecord> jobs = new ConcurrentHashMap<>();

    public void put(JobRecord job) {
        jobs.put(job.jobId(), job);
    }

    public Optional<JobRecord> find(String jobId) {
        return Optional.ofNullable(jobs.get(jobId));
    }
}
