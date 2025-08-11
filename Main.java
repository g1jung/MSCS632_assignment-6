// File: Main.java
// Multi-threaded Data Processing System - Java Implementation
// Concurrency: Executors + custom thread-safe TaskQueue using ReentrantLock/Condition
// Error Handling: try/catch for InterruptedException, IOException; logging via java.util.logging

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;
import java.util.logging.*;

class Task {
    private final int id;
    private final String payload;

    public Task(int id, String payload) {
        this.id = id;
        this.payload = payload;
    }
    public int getId() { return id; }
    public String getPayload() { return payload; }
}

class TaskQueue {
    private final List<Task> queue = new ArrayList<>();
    private final Lock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private boolean closed = false;

    public void addTask(Task t) {
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("Queue closed");
            }
            queue.add(t);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    public Task getTask() throws InterruptedException {
        lock.lock();
        try {
            while (queue.isEmpty() && !closed) {
                notEmpty.await();
            }
            if (queue.isEmpty() && closed) {
                return null; // signal termination
            }
            return queue.remove(0);
        } finally {
            lock.unlock();
        }
    }

    public void close() {
        lock.lock();
        try {
            closed = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }
}

class Worker implements Callable<Integer> {
    private final int workerId;
    private final TaskQueue queue;
    private final BufferedWriter writer;
    private final Logger logger;
    private final long artificialDelayMillis;

    public Worker(int workerId, TaskQueue queue, BufferedWriter writer, Logger logger, long delayMs) {
        this.workerId = workerId;
        this.queue = queue;
        this.writer = writer;
        this.logger = logger;
        this.artificialDelayMillis = delayMs;
    }

    @Override
    public Integer call() {
        int processed = 0;
        logger.info("Worker-" + workerId + " started.");
        try {
            while (true) {
                Task task = queue.getTask();
                if (task == null) {
                    break; // queue closed and empty
                }
                // Simulate processing
                try {
                    Thread.sleep(artificialDelayMillis);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    logger.log(Level.WARNING, "Worker-" + workerId + " interrupted during sleep.", ie);
                    break;
                }

                String result = String.format("Worker-%d processed Task-%d payload='%s' at %s",
                        workerId, task.getId(), task.getPayload(), LocalDateTime.now());

                synchronized (writer) {
                    try {
                        writer.write(result);
                        writer.newLine();
                        writer.flush();
                    } catch (IOException ioe) {
                        logger.log(Level.SEVERE, "I/O error while writing result.", ioe);
                        // continue or break based on policy; we'll continue after logging
                    }
                }
                processed++;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.log(Level.WARNING, "Worker-" + workerId + " interrupted while waiting for task.", e);
        } catch (Exception ex) {
            logger.log(Level.SEVERE, "Worker-" + workerId + " encountered an error.", ex);
        } finally {
            logger.info("Worker-" + workerId + " completed with " + processed + " tasks.");
        }
        return processed;
    }
}

public class Main {
    private static final Logger logger = Logger.getLogger(Main.class.getName());

    public static void main(String[] args) {
        int numWorkers = 4;
        int numTasks = 20;
        long delayMs = 50; // artificial work delay
        String outFile = "results_java.txt";

        // Configure logger
        logger.setUseParentHandlers(true);

        TaskQueue queue = new TaskQueue();
        ExecutorService pool = Executors.newFixedThreadPool(numWorkers);
        List<Future<Integer>> futures = new ArrayList<>();

        try (BufferedWriter writer = new BufferedWriter(new FileWriter(outFile, false))) {
            // Enqueue tasks
            for (int i = 1; i <= numTasks; i++) {
                queue.addTask(new Task(i, "data-" + i));
            }
            // Signal no more tasks
            queue.close();

            // Start workers
            for (int w = 1; w <= numWorkers; w++) {
                futures.add(pool.submit(new Worker(w, queue, writer, logger, delayMs)));
            }

            // Wait for completion
            pool.shutdown();
            try {
                if (!pool.awaitTermination(5, TimeUnit.MINUTES)) {
                    logger.warning("Timeout waiting for workers. Forcing shutdown.");
                    pool.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.log(Level.WARNING, "Main thread interrupted while awaiting termination.", e);
                pool.shutdownNow();
            }

            // Collect totals
            int total = 0;
            for (Future<Integer> f : futures) {
                try {
                    total += f.get();
                } catch (Exception e) {
                    logger.log(Level.WARNING, "Error getting worker result.", e);
                }
            }
            logger.info("All workers finished. Total processed: " + total);
            System.out.println("Done. Output written to " + outFile);
        } catch (IOException ioe) {
            logger.log(Level.SEVERE, "Failed to open results file.", ioe);
        } catch (IllegalStateException ise) {
            logger.log(Level.SEVERE, "Queue state error.", ise);
        }
    }
}
