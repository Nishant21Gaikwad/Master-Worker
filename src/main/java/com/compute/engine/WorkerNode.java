package com.compute.engine;

import java.util.concurrent.ThreadLocalRandom;

public class WorkerNode implements Runnable {

    private final String id;
    private final TaskCoordinator coordinator;
    private final double failureProbability;
    private final double timeoutSimulationProbability;

    public WorkerNode(String id, TaskCoordinator coordinator, double failureProbability, double timeoutSimulationProbability) {
        this.id = id;
        this.coordinator = coordinator;
        this.failureProbability = failureProbability;
        this.timeoutSimulationProbability = timeoutSimulationProbability;
    }

    public String getId() {
        return id;
    }

    @Override
    public void run() {
        try {
            while (coordinator.isActive()) {
                coordinator.updateWorkerState(id, WorkerState.IDLE);
                ComputeTask task = coordinator.acquireTask(id);
                if (task == null) {
                    break;
                }

                try {
                    processTask(task);
                } catch (InterruptedException e) {
                    coordinator.updateWorkerState(id, WorkerState.IDLE);
                    Thread.currentThread().interrupt();
                    break;
                } catch (RuntimeException e) {
                    coordinator.updateWorkerState(id, WorkerState.CRASHED);
                    break;
                }
            }
        } catch (InterruptedException e) {
            coordinator.updateWorkerState(id, WorkerState.IDLE);
            Thread.currentThread().interrupt();
        }
    }

    private void processTask(ComputeTask task) throws InterruptedException {
        double failureRoll = ThreadLocalRandom.current().nextDouble();
        if (failureRoll < failureProbability) {
            System.out.printf("[WORKER FAILURE] %s encountered a critical hardware error while starting task %s%n", id, task.getId());
            throw new RuntimeException("Simulated hardware crash");
        }

        double timeoutRoll = ThreadLocalRandom.current().nextDouble();
        long sleepTime;
        if (timeoutRoll < timeoutSimulationProbability) {
            System.out.printf("[WORKER STRUGGLE] %s running task %s is experiencing high network latency%n", id, task.getId());
            sleepTime = task.getComplexity() * 500L;
        } else {
            sleepTime = task.getComplexity() * 50L;
        }

        long elapsed = 0;
        long interval = 50;
        while (elapsed < sleepTime) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException();
            }
            Thread.sleep(interval);
            elapsed += interval;
        }

        coordinator.completeTask(task.getId());
        System.out.printf("[TASK COMPLETED] %s successfully executed task %s in %d ms%n", id, task.getId(), sleepTime);
    }
}
