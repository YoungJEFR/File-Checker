package org.example.reconciliation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class DirectoryReconciliationService {
    private static final int MAX_RETRIES = 3;
    private final ExecutorService executorService;
    private final DirectoryReconciler directoryReconciler;
    private final Object lifecycleLock = new Object();
    private boolean acceptingRequests = true;
    private final CompletableFuture<Void> terminationFuture
            = new CompletableFuture<>();
    private final ScheduledExecutorService retryScheduler;
    private final long retryDelayNanos;
    private final Map<Path, Retry> retries = new HashMap<>();

    // Both the timer and the reconciliation worker access this state under lifecycleLock.
    private static final class Retry {
        int attempts;
        ScheduledFuture<?> timer;
        boolean ready;
        boolean inProgress;
    }


    private final ConcurrentHashMap<Path, ReconciliationStatus> reconciliationStatusMap
            = new ConcurrentHashMap<>();

    public DirectoryReconciliationService(
            ExecutorService executorService,
            DirectoryReconciler directoryReconciler
    ) {
        this(executorService, directoryReconciler, newRetryScheduler(), Duration.ofMinutes(1));
    }

    private static ScheduledExecutorService newRetryScheduler() {
        var scheduler = new ScheduledThreadPoolExecutor(1, r -> new Thread(r, "DirectoryRetry"));
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    public DirectoryReconciliationService(
            ExecutorService executorService, DirectoryReconciler directoryReconciler,
            ScheduledExecutorService retryScheduler, Duration retryDelay
    ) {
        this.executorService = executorService;
        this.directoryReconciler = directoryReconciler;
        this.retryScheduler = Objects.requireNonNull(retryScheduler);
        retryDelayNanos = retryDelay.toNanos();
        if (retryDelayNanos <= 0) {
            throw new IllegalArgumentException("Retry delay must be positive");
        }
    }

    public void request(Path directory) {
        synchronized (lifecycleLock) {
            if (!acceptingRequests) {
                return;
            }

            AtomicBoolean shouldStart = new AtomicBoolean(false);
            Path normalizedDirectory = directory.toAbsolutePath().normalize();

            reconciliationStatusMap.compute(normalizedDirectory, (path, reconciliationStatus) -> {
                if (reconciliationStatus == null) {
                    shouldStart.set(true);
                    return ReconciliationStatus.RUNNING;
                }

                return ReconciliationStatus.RUNNING_AGAIN;
            });

            if (shouldStart.get()) {
                try {
                    executorService.submit(() -> runReconciliation(normalizedDirectory));
                } catch (RejectedExecutionException e) {
                    reconciliationStatusMap.remove(normalizedDirectory);
                    terminationFuture.completeExceptionally(e);
                }
            }
        }
    }

    public void shutdown() {
        synchronized (lifecycleLock) {
            if (!acceptingRequests) {
                return;
            }

            acceptingRequests = false;
            retries.clear();
            retryScheduler.shutdownNow();
        }
    }

    private void runReconciliation(Path directory) {
        try {
            reconcileUntilIdle(directory);
        } catch (InterruptedException e) {
            finishRetry(directory);
            reconciliationStatusMap.remove(directory);
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            finishRetry(directory);
            reconciliationStatusMap.remove(directory);
            terminationFuture.completeExceptionally(e);
        }
    }

    private void reconcileUntilIdle(Path directory) throws InterruptedException {
        while (true) {
            AtomicBoolean shouldRunAgain = new AtomicBoolean(false);

            synchronized (lifecycleLock) {
                Retry retry = retries.get(directory);
                if (retry != null && retry.ready) {
                    retry.ready = false;
                    retry.inProgress = true;
                    retry.attempts++;
                }
            }
            try {
                var unavailablePaths = directoryReconciler.reconcile(directory);
                finishRetry(directory);
                unavailablePaths.forEach(this::retryUnavailablePath);
            } catch (AccessDeniedException e) {
                synchronized (lifecycleLock) {
                    Retry retry = retries.get(directory);
                    if (retry != null) {
                        retry.inProgress = false;
                    }
                    retryUnavailablePath(directory);
                }
            } catch (IOException | UncheckedIOException e) {
                finishRetry(directory);
                e.printStackTrace();
            }

            reconciliationStatusMap.compute(directory, (path, reconciliationStatus) -> {
                if (reconciliationStatus == ReconciliationStatus.RUNNING_AGAIN) {
                    shouldRunAgain.set(true);
                    return ReconciliationStatus.RUNNING;
                }

                return null;
            });

            if (!shouldRunAgain.get()) {
                return;
            }
        }
    }

    public void retryUnavailablePath(Path path) {
        Path directory = path.toAbsolutePath().normalize();
        synchronized (lifecycleLock) {
            if (!acceptingRequests) {
                return;
            }
            Retry retry = retries.computeIfAbsent(directory, ignored -> new Retry());
            if (retry.timer != null || retry.ready || retry.inProgress) {
                return;
            }
            if (retry.attempts >= MAX_RETRIES) {
                retries.remove(directory);
                System.err.println("Доступ не восстановился после " + MAX_RETRIES + " сверок: " + directory);
                return;
            }
            try {
                retry.timer = retryScheduler.schedule(() -> {
                    synchronized (lifecycleLock) {
                        if (!acceptingRequests || retries.get(directory) != retry) {
                            return;
                        }
                        retry.timer = null;
                        retry.ready = true;
                        request(directory);
                    }
                }, retryDelayNanos, TimeUnit.NANOSECONDS);
            } catch (RejectedExecutionException e) {
                retries.remove(directory);
                terminationFuture.completeExceptionally(e);
            }
        }
    }

    private void finishRetry(Path directory) {
        synchronized (lifecycleLock) {
            Retry retry = retries.remove(directory);
            if (retry != null && retry.timer != null) {
                retry.timer.cancel(false);
            }
        }
    }

    public CompletableFuture<Void> getTerminationFuture() {
        return terminationFuture.copy();
    }
}
