package org.example.service;

import org.example.filescanner.FileScanner;
import org.example.model.*;
import org.example.pipeline.FileProducer;
import org.example.pipeline.FileWorker;
import org.example.processor.FileIndex;
import org.example.processor.FileProcessor;
import org.example.processor.FileTaskProcessor;
import org.example.reconciliation.DirectoryReconciler;
import org.example.reconciliation.DirectoryReconciliationService;
import org.example.reconciliation.DirectoryRecoveryHandler;
import org.example.recovery.FileRecoveryCoordinator;
import org.example.route.TaskRouter;
import org.example.watcher.FileChangeDebounce;
import org.example.watcher.FileWatcher;
import org.example.watcher.WatchRegistrar;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;


public class FileIndexerService implements AutoCloseable {
    /*Класс отвечает за жизненный цикл программы*/
    private final Path root;
    private final List<BlockingQueue<WorkerTask>> queues;
    private final FilesStat filesStat;
    private final FileIndex fileIndex;
    private final TaskRouter taskRouter;
    private final FileScanner fileScanner;
    private final ScheduledExecutorService debounceExecutor;
    private final ExecutorService rescanExecutor;
    private final ScheduledExecutorService recoveryExecutor;
    private final FileChangeDebounce debounce;
    private final Thread[] workers;
    private final Thread watcherThread;
    private static final int QUEUE_CAPACITY = 100;
    private final FileRecoveryCoordinator fileRecoveryCoordinator;
    private final DirectoryReconciliationService reconciliationService;
    private final CountDownLatch watcherReady;
    private final FileWatcher fileWatcher;
    private final Thread producerThread;
    private final FileProducer producer;
    private final Object indexStateLock = new Object();

    private final Thread watcherSupervisorThread;
    private FileIndexerState indexerState = FileIndexerState.NEW;
    private final Object lifecycleLock = new Object();
    private final CompletableFuture<Void> termination =
            new CompletableFuture<>();
    private final AtomicReference<Throwable> terminationFailure =
            new AtomicReference<>();
    private final CompletableFuture<Void> workerFailure =
            new CompletableFuture<>();

    FileIndexerService(
            int workerCount,
            Path root,
            int maxRecoveryAttempts,
            int queueCapacity,
            FileTaskProcessor processor
    ) {
        this(workerCount, root, maxRecoveryAttempts, queueCapacity,
                processor, new FileScanner());
    }

    FileIndexerService(
            int workerCount,
            Path root,
            int maxRecoveryAttempts,
            int queueCapacity,
            FileTaskProcessor processor,
            FileScanner scanner
    ) {
        this(workerCount, root, maxRecoveryAttempts, queueCapacity,
                processor, scanner, new FileIndex());
    }

    FileIndexerService(
            int workerCount,
            Path root,
            int maxRecoveryAttempts,
            int queueCapacity,
            FileTaskProcessor processor,
            FileScanner scanner,
            FileIndex index
    ) {
        this(workerCount, root, maxRecoveryAttempts, queueCapacity,
                processor, scanner, index, new WatchRegistrar(new ConcurrentHashMap<>()));
    }

    FileIndexerService(
            int workerCount,
            Path root,
            int maxRecoveryAttempts,
            int queueCapacity,
            FileTaskProcessor processor,
            FileScanner scanner,
            FileIndex index,
            WatchRegistrar watchRegistrar
    ) {
        java.util.Objects.requireNonNull(watchRegistrar, "watchRegistrar");
        this.root = root.toAbsolutePath().normalize();

        queues = createQueues(workerCount, queueCapacity);

        filesStat = new FilesStat();

        fileIndex = java.util.Objects.requireNonNull(index, "index");
        taskRouter = new TaskRouter(queues);
        fileScanner = java.util.Objects.requireNonNull(scanner, "scanner");

        debounceExecutor =
                Executors.newSingleThreadScheduledExecutor(runnable ->
                        new Thread(runnable, "DebounceWorker")
                );

        rescanExecutor =
                Executors.newSingleThreadExecutor(runnable ->
                        new Thread(runnable, "RescanWorker")
                );

        recoveryExecutor =
                Executors.newSingleThreadScheduledExecutor(runnable ->
                        new Thread(runnable, "RecoveryWorker")
                );

        debounce =
                new FileChangeDebounce(
                        debounceExecutor,
                        taskRouter
                );

        DirectoryReconciler directoryReconciler =
                new DirectoryReconciler(
                        fileScanner,
                        fileIndex,
                        taskRouter,
                        watchRegistrar
                );

        reconciliationService =
                new DirectoryReconciliationService(
                        rescanExecutor,
                        directoryReconciler
                );

        DirectoryRecoveryHandler directoryRecoveryHandler =
                new DirectoryRecoveryHandler(
                        reconciliationService
                );

        fileRecoveryCoordinator =
                new FileRecoveryCoordinator(
                        recoveryExecutor,
                        taskRouter,
                        maxRecoveryAttempts,
                        directoryRecoveryHandler
                );


        workers = new Thread[queues.size()];
        createWorkers(processor);

        watcherReady = new CountDownLatch(1);

        fileWatcher = new FileWatcher(
                this.root,
                debounce,
                taskRouter,
                watchRegistrar,
                reconciliationService,
                watcherReady
        );

        watcherThread =
                new Thread(fileWatcher, "FileWatcher");

        this.producer = new FileProducer(
                this.root,
                taskRouter,
                fileScanner,
                reconciliationService::retryUnavailablePath
        );

        producerThread =
                new Thread(this.producer, "Producer");


        Runnable fileWatcherRunnable = new Runnable() {
            @Override
            public void run() {
                try {
                    CompletableFuture.anyOf(
                            fileWatcher.getTermination(),
                            workerFailure,
                            reconciliationService.getTerminationFuture()
                    ).get();

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    terminationFailure.compareAndSet(null, e);
                } catch (ExecutionException e) {
                    e.getCause().printStackTrace();
                    terminationFailure.compareAndSet(null, e.getCause());

                }

                shutdown();
            }
        };

        watcherSupervisorThread =
                new Thread(fileWatcherRunnable, "WatcherSupervisor");
    }

    public FileIndexerService(
            int workerCount,
            Path root,
            int maxRecoveryAttempts
    ) {
        this(
                workerCount,
                root,
                maxRecoveryAttempts,
                QUEUE_CAPACITY,
                FileProcessor::process
        );
    }


    private void createWorkers(FileTaskProcessor processor) {
        for (int i = 0; i < workers.length; i++) {
            FileWorker fileWorker = new FileWorker(
                    queues.get(i),
                    filesStat,
                    fileIndex,
                    fileRecoveryCoordinator,
                    processor,
                    indexStateLock,
                    workerFailure
            );

            workers[i] = new Thread(
                    fileWorker,
                    "Worker-" + (i + 1)
            );
        }
    }

    public void start()
            throws InterruptedException, IOException {
        synchronized (lifecycleLock) {
            if (indexerState != FileIndexerState.NEW) {
                throw new IllegalStateException("Cannot start again");
            }

            indexerState = FileIndexerState.STARTING;
        }
        try {
            if (Files.isSymbolicLink(root)) {
                throw new IllegalArgumentException("Symbolic links are not supported " + root.toString());
            }

            synchronized (lifecycleLock) {
                if (indexerState != FileIndexerState.STARTING) {
                    return;
                }
                startWorkers();
                watcherThread.start();
            }
            watcherReady.await();

            Exception startupFailure = fileWatcher.getStartupFailure();

            if (startupFailure instanceof IOException) {
                throw (IOException) startupFailure;
            } else if (startupFailure instanceof RuntimeException) {
                throw (RuntimeException) startupFailure;
            }

            synchronized (lifecycleLock) {
                if (indexerState != FileIndexerState.STARTING) {
                    return;
                }
                watcherSupervisorThread.start();
            }

            runInitialScan();

            awaitInitialProcessing();

            synchronized (lifecycleLock) {
                throwIfStartupFailed();

                if (indexerState == FileIndexerState.STARTING) {
                    indexerState = FileIndexerState.RUNNING;
                }
            }
        } catch (InterruptedException | IOException | RuntimeException e) {
            terminationFailure.compareAndSet(null, e);
            shutdown();

            throwIfStartupFailed();
        }
    }

    private void throwIfStartupFailed()
            throws IOException, InterruptedException {
        Throwable cause = terminationFailure.get();

        switch (cause) {
            case null -> {
                return;
            }
            case IOException ioException -> throw ioException;
            case RuntimeException runtimeException -> throw runtimeException;
            case InterruptedException interruptedException -> throw interruptedException;
            default -> {
                throw new IllegalStateException(cause);
            }
        }

    }

    private void startWorkers() {
        for (int i = 0; i < queues.size(); i++) {
            workers[i].start();
        }
    }

    private static List<BlockingQueue<WorkerTask>> createQueues(
            int workerCount,
            int queueCapacity
    ) {
        List<BlockingQueue<WorkerTask>> queues =
                new ArrayList<>(workerCount);

        for (int i = 0; i < workerCount; i++) {
            queues.add(
                    new ArrayBlockingQueue<>(queueCapacity)
            );
        }

        return queues;
    }

    private void runInitialScan() throws
            InterruptedException, IOException {
        synchronized (lifecycleLock) {
            if (indexerState != FileIndexerState.STARTING) {
                return;
            }
            producerThread.start();
        }

        try {
            CompletableFuture.anyOf(
                    producer.getCompletionFuture(),
                    workerFailure
            ).get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();

            if (cause instanceof IOException ioException) {
                throw ioException;
            }
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof InterruptedException interruptedException) {
                throw interruptedException;
            }

            throw new IllegalStateException("Initial sсan failed", cause);
        }
    }

    private void awaitInitialProcessing()
            throws InterruptedException {
        BarrierTask barrier = new BarrierTask(workers.length);
        try {
            for (int i = 0; i < workers.length; i++) {

                boolean barrierSent = false;
                while (!barrierSent) {
                    if (workerFailure.isDone()) {
                        workerFailure.get();

                    }
                    synchronized (lifecycleLock) {
                        if (indexerState != FileIndexerState.STARTING) {
                            return;
                        }
                        barrierSent = queues.get(i).offer(barrier);
                    }
                    if (!barrierSent) {
                        Thread.sleep(50);
                    }
                }
            }

            CompletableFuture.anyOf(
                    barrier.getCompletionFuture(),
                    workerFailure
            ).get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();

            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }

            throw new IllegalStateException("worker failed", cause);
        }

    }

    private void stopWatcher()
            throws InterruptedException {
        interruptAndJoin(watcherThread);
    }

    private void stopWorkers()
            throws InterruptedException {
        boolean wasInterrupted = false;

        for (int i = 0; i < queues.size(); i++) {
            BlockingQueue<WorkerTask> queue = queues.get(i);
            boolean stopSent = false;

            while (workers[i].isAlive() && !stopSent) {
                try {
                    stopSent = queue.offer(new StopTask(), 2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    wasInterrupted = true;
                }

            }
        }

        for (Thread thread : workers) {
            boolean workedJoin = false;

            while (!workedJoin) {
                try {
                    thread.join();
                    workedJoin = true;
                } catch (InterruptedException e) {
                    wasInterrupted = true;
                }
            }
        }

        if (wasInterrupted) {
            throw new InterruptedException();
        }
    }

    private void stopProducer() throws InterruptedException {
        interruptAndJoin(producerThread);
    }

    private void cancelScheduledRecoveries()
            throws InterruptedException {
        recoveryExecutor.shutdownNow();

        if (!recoveryExecutor.awaitTermination(1, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Scheduled не смог завершится");
        }
    }

    public void shutdown() {
        boolean wasInterrupted = false;
        boolean performCleanup = false;

        synchronized (lifecycleLock) {
            while (indexerState == FileIndexerState.STOPPING) {
                try {
                    lifecycleLock.wait();
                } catch (InterruptedException e) {
                    wasInterrupted = true;
                }
            }

            if (indexerState != FileIndexerState.STOPPED) {
                indexerState = FileIndexerState.STOPPING;
                performCleanup = true;
            }
        }

        try {
            if (performCleanup) {
                try {
                    System.out.println("Начинаем остановку");

                    try {
                        stopWatcher();
                    } catch (InterruptedException e) {
                        wasInterrupted = true;
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        stopProducer();
                    } catch (InterruptedException e) {
                        wasInterrupted = true;
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        reconciliationService.shutdown();
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        fileRecoveryCoordinator.shutdown();
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        debounce.shutdown();
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        stopExecutor(debounceExecutor);
                    } catch (InterruptedException e) {
                        wasInterrupted = true;
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        stopExecutor(rescanExecutor);
                    } catch (InterruptedException e) {
                        wasInterrupted = true;
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        cancelScheduledRecoveries();
                    } catch (InterruptedException e) {
                        wasInterrupted = true;
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                    try {
                        stopWorkers();
                    } catch (InterruptedException e) {
                        wasInterrupted = true;
                    } catch (RuntimeException e) {
                        recordTerminationFailure(e);
                    }

                } finally {
                    synchronized (lifecycleLock) {
                        indexerState = FileIndexerState.STOPPED;
                        lifecycleLock.notifyAll();
                    }
                }
            }
        } finally {
            try {
                awaitSupervisorTermination();
            } catch (InterruptedException e) {
                wasInterrupted = true;
            } catch (RuntimeException e) {
                recordTerminationFailure(e);
            }

            if (performCleanup) {
                var terminationResult = terminationFailure.get();
                if (terminationResult == null) {
                    termination.complete(null);
                } else {
                    termination.completeExceptionally(terminationResult);
                }
            }

            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void recordTerminationFailure(RuntimeException e) {
        boolean terminationFlag = terminationFailure.compareAndSet(null, e);
        if (!terminationFlag) {
            Throwable cause = terminationFailure.get();
            if (cause != e) {
                cause.addSuppressed(e);
            }
        }
    }

    private void awaitSupervisorTermination() throws InterruptedException {
        if (Thread.currentThread() == watcherSupervisorThread) {
            return;
        }
        boolean wasInterrupted = false;
        while (watcherSupervisorThread.isAlive()) {
            try {
                watcherSupervisorThread.join();
            } catch (InterruptedException e) {
                wasInterrupted = true;
            }
        }

        if (wasInterrupted) {
            throw new InterruptedException();
        }
    }

    private void interruptAndJoin(Thread thread)
            throws InterruptedException {
        if (!thread.isAlive()) {
            return;
        }

        thread.interrupt();
        boolean wasInterrupted = false;

        while (thread.isAlive()) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                wasInterrupted = true;
            }
        }

        if (wasInterrupted) {
            throw new InterruptedException();
        }
    }

    private void stopExecutor(
            ExecutorService executor
    )
            throws InterruptedException {
        executor.shutdown();
        boolean wasInterrupted = false;
        boolean termination;

        while (true) {
            try {
                termination = executor.awaitTermination(30, TimeUnit.SECONDS);
                break;
            } catch (InterruptedException e) {
                wasInterrupted = true;
            }
        }

        if (!termination) {
            executor.shutdownNow();
            while (true) {
                try {
                    termination = executor.awaitTermination(30, TimeUnit.SECONDS);
                    break;
                } catch (InterruptedException e) {
                    wasInterrupted = true;
                }
            }
        }

        if (!termination) {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("Executor не может завершится");
        }

        if (wasInterrupted) {
            throw new InterruptedException();
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    public CompletableFuture<Void> getTermination() {
        return termination.copy();
    }

    public FileIndexerSnapshot snapshot() {
        synchronized (indexStateLock) {
            return new FileIndexerSnapshot(
                    fileIndex.snapshotMap(),
                    filesStat.countFiles(),
                    filesStat.totalBytes(),
                    filesStat.countError()
            );
        }
    }
}
