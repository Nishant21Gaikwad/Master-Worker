package com.compute.engine;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class MasterNode {

    private final TaskCoordinator coordinator;
    private final int workerPoolSize;
    private final long maxTaskDurationMillis;
    private final double workerFailureProbability;
    private final double workerTimeoutProbability;
    private final AtomicInteger workerIdSequence = new AtomicInteger(1);
    private Thread monitorThread;
    private volatile boolean running = true;

    public MasterNode(int workerPoolSize, long maxTaskDurationMillis, double workerFailureProbability, double workerTimeoutProbability) {
        this.coordinator = new TaskCoordinator();
        this.workerPoolSize = workerPoolSize;
        this.maxTaskDurationMillis = maxTaskDurationMillis;
        this.workerFailureProbability = workerFailureProbability;
        this.workerTimeoutProbability = workerTimeoutProbability;
    }

    public void start() {
        for (int i = 0; i < workerPoolSize; i++) {
            spawnWorker();
        }

        monitorThread = new Thread(this::monitorCluster);
        monitorThread.setName("Master-Monitor");
        monitorThread.start();
    }

    public void submitTask(ComputeTask task) {
        coordinator.submitTask(task);
        System.out.printf("[TASK SUBMITTED] Master queued task %s (complexity: %d)%n", task.getId(), task.getComplexity());
    }

    private void spawnWorker() {
        String workerId = "Worker-" + workerIdSequence.getAndIncrement();
        WorkerNode worker = new WorkerNode(workerId, coordinator, workerFailureProbability, workerTimeoutProbability);
        Thread thread = new Thread(worker);
        thread.setName(workerId);
        coordinator.registerWorker(workerId, thread);
        thread.start();
        System.out.printf("[WORKER SPAWNED] Registered and started %s%n", workerId);
    }

    private void monitorCluster() {
        while (running) {
            try {
                Thread.sleep(200);
                checkWorkerHealth();
                checkTaskTimeouts();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void checkWorkerHealth() {
        for (Map.Entry<String, Thread> entry : coordinator.getWorkerThreads().entrySet()) {
            String workerId = entry.getKey();
            Thread thread = entry.getValue();
            WorkerState state = coordinator.getWorkerStates().get(workerId);

            if (!thread.isAlive() || state == WorkerState.CRASHED) {
                System.out.printf("[MONITOR] Detected crashed worker %s. Reclaiming tasks and cleaning up.%n", workerId);
                reclaimTasksForWorker(workerId);
                coordinator.removeWorker(workerId);
                spawnWorker();
            }
        }
    }

    private void checkTaskTimeouts() {
        long now = System.currentTimeMillis();
        for (ComputeTask task : coordinator.getActiveTasks().values()) {
            long duration = now - task.getStartTime();
            if (duration > maxTaskDurationMillis) {
                String workerId = task.getWorkerId();
                System.out.printf("[MONITOR] Task %s has timed out on %s (running for %d ms). Reclaiming.%n", task.getId(), workerId, duration);

                if (workerId != null) {
                    Thread workerThread = coordinator.getWorkerThreads().get(workerId);
                    if (workerThread != null && workerThread.isAlive()) {
                        workerThread.interrupt();
                    }
                    coordinator.removeWorker(workerId);
                    spawnWorker();
                }

                coordinator.reclaimTask(task.getId());
            }
        }
    }

    private void reclaimTasksForWorker(String workerId) {
        for (ComputeTask task : coordinator.getActiveTasks().values()) {
            if (workerId.equals(task.getWorkerId())) {
                System.out.printf("[MONITOR] Reclaiming task %s from crashed worker %s%n", task.getId(), workerId);
                coordinator.reclaimTask(task.getId());
            }
        }
    }

    public void shutdown() {
        running = false;
        if (monitorThread != null) {
            monitorThread.interrupt();
        }
        coordinator.shutdown();
        for (Thread thread : coordinator.getWorkerThreads().values()) {
            thread.interrupt();
        }
        System.out.println("[MASTER SHUTDOWN] Master cluster shut down successfully.");
    }

    public TaskCoordinator getCoordinator() {
        return coordinator;
    }
}
