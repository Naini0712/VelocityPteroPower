package de.tubyoub.velocitypteropower.service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.io.IOException;

/**
 * One admission attempt. Keep this object until release is confirmed.
 * An ambiguous acquisition must not authorize a backend connection.
 */
public final class AdmissionReservation {
    public enum State { NEW, ACQUIRING, HELD, DENIED, RELEASING, RELEASED, UNCERTAIN }

    private final PowerCoordinatorClient client;
    private final Executor worker;
    private final UUID server;
    private final UUID requestId = UUID.randomUUID();
    private State state = State.NEW;
    private String token;
    private boolean dispatchClaimed;
    private boolean dispatchPending;
    private CompletableFuture<Boolean> acquisition;
    private CompletableFuture<Boolean> releaseOperation;
    private CompletableFuture<Boolean> cancellation;

    public AdmissionReservation(PowerCoordinatorClient client, Executor worker, UUID server) {
        this.client = java.util.Objects.requireNonNull(client);
        this.worker = java.util.Objects.requireNonNull(worker);
        this.server = java.util.Objects.requireNonNull(server);
    }

    public synchronized State state() {
        return state;
    }

    public synchronized boolean isUsable() {
        return state == State.HELD && cancellation == null;
    }

    /** Claim one dispatch before invoking external connection code.
     * Cleanup is deferred until the caller confirms that the dispatch has settled.
     */
    public synchronized boolean claimDispatch() {
        if (!isUsable() || dispatchClaimed) return false;
        dispatchClaimed = true;
        dispatchPending = true;
        return true;
    }

    /** Call only when the claimed connection attempt can no longer reach the backend. */
    public synchronized void finishDispatch() {
        if (!dispatchPending) return;
        dispatchPending = false;
        if (cancellation != null) finishCancellation(cancellation);
    }

    public UUID requestId() {
        return requestId;
    }

    public synchronized CompletableFuture<Boolean> acquire() {
        if (state != State.NEW) {
            return CompletableFuture.failedFuture(new IllegalStateException("Admission already attempted"));
        }
        state = State.ACQUIRING;
        try {
            acquisition = CompletableFuture.supplyAsync(() -> {
                try {
                    var result = client.acquireAdmission(server, requestId);
                    synchronized (this) {
                        token = result.orElse(null);
                        state = token == null ? State.DENIED : State.HELD;
                        return token != null;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw uncertain(e);
                } catch (IOException | RuntimeException e) {
                    throw uncertain(e);
                }
            }, worker);
            return acquisition.copy();
        } catch (RuntimeException e) {
            state = State.UNCERTAIN;
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Request cleanup after acquisition settles; never cancel the transport future. */
    public synchronized CompletableFuture<Boolean> cancel() {
        if (cancellation != null) return cancellation.copy();
        cancellation = new CompletableFuture<>();
        var result = cancellation;
        if (dispatchPending) return result.copy();
        if (state == State.NEW) {
            state = State.DENIED;
            result.complete(true);
        } else if (state == State.ACQUIRING) {
            acquisition.whenComplete((held, error) -> {
                if (error != null) result.completeExceptionally(error);
                else finishCancellation(result);
            });
        } else {
            finishCancellation(result);
        }
        return result.copy();
    }

    private synchronized void finishCancellation(CompletableFuture<Boolean> result) {
        CompletableFuture<Boolean> cleanup;
        if (state == State.RELEASING) cleanup = releaseOperation;
        else if (state == State.UNCERTAIN) {
            result.complete(false);
            return;
        } else cleanup = release();
        cleanup.whenComplete((released, error) -> {
            if (error != null) result.completeExceptionally(error);
            else result.complete(released);
        });
    }

    public synchronized CompletableFuture<Boolean> release() {
        if (state == State.RELEASED || state == State.DENIED) {
            return CompletableFuture.completedFuture(true);
        }
        if (state != State.HELD || dispatchPending) {
            return CompletableFuture.failedFuture(new IllegalStateException("Admission not releasable"));
        }
        state = State.RELEASING;
        String heldToken = token;
        try {
            releaseOperation = CompletableFuture.supplyAsync(() -> {
                try {
                    boolean released = client.releaseAdmission(server, requestId, heldToken);
                    synchronized (this) {
                        state = released ? State.RELEASED : State.UNCERTAIN;
                        if (released) {
                            token = null;
                        }
                    }
                    return released;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw uncertain(e);
                } catch (IOException | RuntimeException e) {
                    throw uncertain(e);
                }
            }, worker);
            return releaseOperation.copy();
        } catch (RuntimeException e) {
            state = State.UNCERTAIN;
            return CompletableFuture.failedFuture(e);
        }
    }

    private synchronized CompletionException uncertain(Exception error) {
        state = State.UNCERTAIN;
        return new CompletionException(error);
    }
}
