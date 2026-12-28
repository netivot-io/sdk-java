package com.sec.sdk.java;

import com.sec.sdk.java.NetivotModels.PollTaskResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Production-grade pull-based TaskWorker for Java 21 with slot-before-poll backpressure,
 * active lease fencing, full-jitter exponential backoff, and graceful shutdown drain.
 */
public final class NetivotTaskWorker implements AutoCloseable {

    @FunctionalInterface
    public interface TaskHandler {
        Map<String, Object> handle(PollTaskResponse task, AtomicBoolean leaseLost) throws Exception;
    }

    private final NetivotJavaClient client;
    private final String queueName;
    private final String workerId;
    private final String tenantId;
    private final long leaseMs;
    private final long heartbeatIntervalMs;
    private final long pollIntervalMs;
    private final long maxPollIntervalMs;
    private final int concurrency;
    private final Duration shutdownGracePeriod;
    private final TaskHandler handler;
    private final Consumer<Throwable> onError;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Set<Thread> activeThreads = ConcurrentHashMap.newKeySet();
    private ExecutorService executor;
    private Thread pollerThread;

    public NetivotTaskWorker(
        NetivotJavaClient client,
        String queueName,
        String workerId,
        String tenantId,
        long leaseMs,
        long heartbeatIntervalMs,
        long pollIntervalMs,
        int concurrency,
        Duration shutdownGracePeriod,
        TaskHandler handler,
        Consumer<Throwable> onError
    ) {
        this.client = Objects.requireNonNull(client, "client must not be null");
        if (queueName == null || queueName.isBlank()) throw new IllegalArgumentException("queueName must not be blank");
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("workerId must not be blank");
        this.queueName = queueName;
        this.workerId = workerId;
        this.tenantId = tenantId;
        this.leaseMs = leaseMs > 0 ? leaseMs : 30_000L;
        this.heartbeatIntervalMs = heartbeatIntervalMs > 0 ? heartbeatIntervalMs : Math.max(50L, this.leaseMs / 3L);
        this.pollIntervalMs = pollIntervalMs > 0 ? pollIntervalMs : 250L;
        this.maxPollIntervalMs = Math.max(this.pollIntervalMs * 8L, 2_000L);
        this.concurrency = Math.max(1, concurrency);
        this.shutdownGracePeriod = shutdownGracePeriod != null ? shutdownGracePeriod : Duration.ofSeconds(10);
        this.handler = Objects.requireNonNull(handler, "handler must not be null");
        this.onError = onError;
    }

    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        this.pollerThread = Thread.ofVirtual().name("netivot-poller-" + queueName).start(this::pollLoop);
    }

    private void pollLoop() {
        Semaphore sem = new Semaphore(concurrency);
        long currentBackoffMs = pollIntervalMs;

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                sem.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (!running.get()) {
                sem.release();
                break;
            }

            PollTaskResponse polled;
            try {
                polled = client.pollTask(queueName, workerId, leaseMs, tenantId);
            } catch (Throwable ex) {
                sem.release();
                if (!running.get()) break;
                if (onError != null) onError.accept(ex);
                if (!sleepJitter(currentBackoffMs)) break;
                currentBackoffMs = Math.min(maxPollIntervalMs, currentBackoffMs * 2L);
                continue;
            }

            if (polled == null || !polled.found()) {
                sem.release();
                if (!sleepJitter(currentBackoffMs)) break;
                currentBackoffMs = Math.min(maxPollIntervalMs, currentBackoffMs * 2L);
                continue;
            }

            currentBackoffMs = pollIntervalMs;
            executor.submit(() -> {
                try {
                    executeTask(polled);
                } finally {
                    sem.release();
                }
            });
        }
    }

    private void executeTask(PollTaskResponse task) {
        Thread execThread = Thread.currentThread();
        activeThreads.add(execThread);
        AtomicBoolean hbActive = new AtomicBoolean(true);
        AtomicBoolean leaseLost = new AtomicBoolean(false);
        AtomicLong lastRenewedNanos = new AtomicLong(System.nanoTime());
        long leaseWindowMs = Math.max(heartbeatIntervalMs, leaseMs - heartbeatIntervalMs);

        Thread hbThread = Thread.ofVirtual().name("netivot-hb-" + task.taskId()).start(() -> {
            int consecutiveFailures = 0;
            while (hbActive.get() && !Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(heartbeatIntervalMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (!hbActive.get()) break;
                try {
                    boolean renewed = client.heartbeatTask(task.taskId(), task.taskToken(), leaseMs, tenantId, task.traceparent());
                    consecutiveFailures = 0;
                    if (!renewed) {
                        leaseLost.set(true);
                        execThread.interrupt();
                        break;
                    }
                    lastRenewedNanos.set(System.nanoTime());
                } catch (Throwable ex) {
                    if (!hbActive.get()) break;
                    if (onError != null) onError.accept(ex);
                    consecutiveFailures++;
                    long elapsedMs = (System.nanoTime() - lastRenewedNanos.get()) / 1_000_000L;
                    if (consecutiveFailures >= 2 || elapsedMs >= leaseWindowMs) {
                        leaseLost.set(true);
                        execThread.interrupt();
                        break;
                    }
                }
            }
        });

        Map<String, Object> result;
        try {
            result = handler.handle(task, leaseLost);
        } catch (Throwable err) {
            hbActive.set(false);
            hbThread.interrupt();
            activeThreads.remove(execThread);
            if (leaseLost.get()) return;
            try {
                client.failTask(task.taskId(), task.taskToken(), err.getMessage(), tenantId, task.traceparent());
            } catch (Throwable failErr) {
                if (onError != null) onError.accept(failErr);
            }
            return;
        }

        hbActive.set(false);
        hbThread.interrupt();
        activeThreads.remove(execThread);

        if (leaseLost.get()) return;

        try {
            client.completeTask(task.taskId(), task.taskToken(), result, tenantId, task.traceparent());
        } catch (Throwable completeErr) {
            if (onError != null) onError.accept(completeErr);
        }
    }

    private boolean sleepJitter(long maxMs) {
        if (!running.get() || maxMs <= 0) return running.get();
        long delay = ThreadLocalRandom.current().nextLong(maxMs + 1L);
        if (delay == 0L) return running.get();
        try {
            Thread.sleep(delay);
            return running.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) return;
        if (pollerThread != null) {
            pollerThread.interrupt();
            try {
                pollerThread.join(1_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(shutdownGracePeriod.toMillis(), TimeUnit.MILLISECONDS)) {
                    for (Thread t : activeThreads) t.interrupt();
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void close() {
        stop();
    }
}
