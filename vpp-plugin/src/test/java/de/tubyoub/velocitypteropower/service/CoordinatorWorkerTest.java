package de.tubyoub.velocitypteropower.service;

import org.junit.jupiter.api.Test;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class CoordinatorWorkerTest {
    @Test void runsOnDedicatedDaemonThread() throws Exception {
        try (var worker = new CoordinatorWorker()) {
            var caller = Thread.currentThread();
            var result = new CompletableFuture<Thread>();
            worker.execute(() -> result.complete(Thread.currentThread()));
            var thread = result.get(5, TimeUnit.SECONDS);
            assertNotSame(caller, thread);
            assertTrue(thread.isDaemon());
            assertTrue(thread.getName().startsWith("vpp-coordinator-"));
        }
    }

    @Test void saturatedQueueRejectsWithoutRunningOnCaller() throws Exception {
        var started = new CountDownLatch(1);
        var unblock = new CountDownLatch(1);
        var rejectedRan = new AtomicBoolean();
        try (var worker = new CoordinatorWorker(1, 1)) {
            try {
                worker.execute(() -> {
                    started.countDown();
                    try {
                        unblock.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(started.await(5, TimeUnit.SECONDS));
                worker.execute(() -> {});
                assertThrows(RejectedExecutionException.class,
                        () -> worker.execute(() -> rejectedRan.set(true)));
                assertFalse(rejectedRan.get());
            } finally {
                unblock.countDown();
            }
            worker.close();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test void shutdownDrainsAcceptedWorkAndRejectsNewWork() throws Exception {
        var started = new CountDownLatch(1);
        var unblock = new CountDownLatch(1);
        var queued = new CompletableFuture<Boolean>();
        try (var worker = new CoordinatorWorker(1, 1)) {
            try {
                worker.execute(() -> {
                    started.countDown();
                    try {
                        unblock.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(started.await(5, TimeUnit.SECONDS));
                worker.execute(() -> queued.complete(true));
                worker.close();
                assertTrue(worker.isShutdown());
                assertThrows(RejectedExecutionException.class, () -> worker.execute(() -> {}));
                assertFalse(queued.isDone());
            } finally {
                unblock.countDown();
            }
            assertTrue(queued.get(5, TimeUnit.SECONDS));
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test void invalidCapacityIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new CoordinatorWorker(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new CoordinatorWorker(17, 1));
        assertThrows(IllegalArgumentException.class, () -> new CoordinatorWorker(1, 0));
        assertThrows(IllegalArgumentException.class, () -> new CoordinatorWorker(1, 1025));
    }
}
