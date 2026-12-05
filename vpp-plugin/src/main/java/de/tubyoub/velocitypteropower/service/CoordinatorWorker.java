package de.tubyoub.velocitypteropower.service;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Dedicated bounded executor. Never execute rejected HTTP work on the caller. */
public final class CoordinatorWorker implements Executor, AutoCloseable {
    private final ThreadPoolExecutor executor;

    public CoordinatorWorker() {
        this(4, 64);
    }

    public CoordinatorWorker(int threads, int queueCapacity) {
        if (threads < 1 || threads > 16 || queueCapacity < 1 || queueCapacity > 1024) {
            throw new IllegalArgumentException("Invalid coordinator worker capacity");
        }
        AtomicInteger sequence = new AtomicInteger();
        executor = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), task -> {
                    Thread thread = new Thread(task, "vpp-coordinator-" + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    /** Reject new work but allow accepted reservation operations to finish. */
    @Override
    public void close() {
        executor.shutdown();
    }

    public boolean isShutdown() {
        return executor.isShutdown();
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return executor.awaitTermination(timeout, unit);
    }
}
