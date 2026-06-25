package com.compute.engine;

public class ComputeTask {

    private final String id;
    private final int complexity;
    private TaskState state;
    private long startTime;
    private String workerId;

    public ComputeTask(String id, int complexity) {
        this.id = id;
        this.complexity = complexity;
        this.state = TaskState.PENDING;
    }

    public String getId() {
        return id;
    }

    public int getComplexity() {
        return complexity;
    }

    public synchronized TaskState getState() {
        return state;
    }

    public synchronized void setState(TaskState state) {
        this.state = state;
    }

    public synchronized long getStartTime() {
        return startTime;
    }

    public synchronized void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    public synchronized String getWorkerId() {
        return workerId;
    }

    public synchronized void setWorkerId(String workerId) {
        this.workerId = workerId;
    }
}
