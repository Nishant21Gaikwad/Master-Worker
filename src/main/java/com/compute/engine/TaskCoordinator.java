package com.compute.engine;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class TaskCoordinator {

    private final LinkedBlockingQueue<ComputeTask> pendingQueue = new LinkedBlockingQueue<>();
    private final ConcurrentHashMap<String, ComputeTask> activeTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TaskState> taskRegistry = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, WorkerState> workerStates = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Thread> workerThreads = new ConcurrentHashMap<>();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition taskAvailable = lock.newCondition();
    private volatile boolean active = true;

    public void submitTask(ComputeTask task) {
        lock.lock();
        try {
            task.setState(TaskState.PENDING);
            task.setWorkerId(null);
            task.setStartTime(0);
            pendingQueue.offer(task);
            taskRegistry.put(task.getId(), TaskState.PENDING);
            taskAvailable.signal();
        } finally {
            lock.unlock();
        }
    }

    public ComputeTask acquireTask(String workerId) throws InterruptedException {
        lock.lock();
        try {
            while (pendingQueue.isEmpty() && active) {
                taskAvailable.await();
            }
            if (!active && pendingQueue.isEmpty()) {
                return null;
            }
            ComputeTask task = pendingQueue.poll();
            if (task != null) {
                task.setState(TaskState.RUNNING);
                task.setWorkerId(workerId);
                task.setStartTime(System.currentTimeMillis());
                activeTasks.put(task.getId(), task);
                taskRegistry.put(task.getId(), TaskState.RUNNING);
                workerStates.put(workerId, WorkerState.WORKING);
            }
            return task;
        } finally {
            lock.unlock();
        }
    }

    public void completeTask(String taskId) {
        ComputeTask task = activeTasks.remove(taskId);
        if (task != null) {
            task.setState(TaskState.COMPLETED);
            taskRegistry.put(taskId, TaskState.COMPLETED);
            String workerId = task.getWorkerId();
            if (workerId != null) {
                workerStates.put(workerId, WorkerState.IDLE);
            }
        }
    }

    public void failTask(String taskId) {
        ComputeTask task = activeTasks.remove(taskId);
        if (task != null) {
            task.setState(TaskState.FAILED);
            taskRegistry.put(taskId, TaskState.FAILED);
            String workerId = task.getWorkerId();
            if (workerId != null) {
                workerStates.put(workerId, WorkerState.IDLE);
            }
        }
    }

    public void reclaimTask(String taskId) {
        ComputeTask task = activeTasks.remove(taskId);
        if (task != null) {
            submitTask(task);
        }
    }

    public void registerWorker(String workerId, Thread thread) {
        workerStates.put(workerId, WorkerState.IDLE);
        workerThreads.put(workerId, thread);
    }

    public void updateWorkerState(String workerId, WorkerState state) {
        if (workerThreads.containsKey(workerId)) {
            workerStates.put(workerId, state);
        }
    }

    public void removeWorker(String workerId) {
        workerStates.remove(workerId);
        workerThreads.remove(workerId);
    }

    public void shutdown() {
        lock.lock();
        try {
            active = false;
            taskAvailable.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public boolean hasPendingTasks() {
        return !pendingQueue.isEmpty();
    }

    public int getPendingCount() {
        return pendingQueue.size();
    }

    public ConcurrentHashMap<String, ComputeTask> getActiveTasks() {
        return activeTasks;
    }

    public ConcurrentHashMap<String, WorkerState> getWorkerStates() {
        return workerStates;
    }

    public ConcurrentHashMap<String, Thread> getWorkerThreads() {
        return workerThreads;
    }

    public ConcurrentHashMap<String, TaskState> getTaskRegistry() {
        return taskRegistry;
    }

    public boolean isActive() {
        return active;
    }
}
