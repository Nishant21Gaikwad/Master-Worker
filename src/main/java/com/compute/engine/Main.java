package com.compute.engine;

public class Main {

    public static void main(String[] args) {
        MasterNode master = new MasterNode(5, 1500L, 0.15, 0.10);
        master.start();

        for (int i = 1; i <= 20; i++) {
            int complexity = (i % 5) + 5;
            ComputeTask task = new ComputeTask("Task-" + i, complexity);
            master.submitTask(task);
        }

        TaskCoordinator coordinator = master.getCoordinator();

        try {
            while (true) {
                long completed = coordinator.getTaskRegistry().values().stream()
                        .filter(state -> state == TaskState.COMPLETED)
                        .count();

                long running = coordinator.getTaskRegistry().values().stream()
                        .filter(state -> state == TaskState.RUNNING)
                        .count();

                long pending = coordinator.getPendingCount();

                System.out.printf("[METRICS] Tasks - Pending: %d | Running: %d | Completed: %d/20%n",
                        pending, running, completed);

                if (completed == 20) {
                    break;
                }
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        master.shutdown();
    }
}
