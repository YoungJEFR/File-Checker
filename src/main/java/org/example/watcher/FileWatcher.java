package org.example.watcher;

import org.example.model.ChangeType;
import org.example.model.FileTask;
import org.example.model.RootWatchLostException;
import org.example.reconciliation.DirectoryReconciliationService;
import org.example.route.TaskRouter;

import java.io.IOException;
import java.nio.file.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

public class FileWatcher implements Runnable {
    private final CountDownLatch watcherReady;
    private final Path path;
    private final FileChangeDebounce debounce;
    private final TaskRouter taskRouter;
    private final WatchRegistrar watchRegistrar;
    private final DirectoryReconciliationService reconciliationService;
    private Exception startupFailure;

    private final CompletableFuture<Void> termination =
            new CompletableFuture<>();

    public FileWatcher(
            Path path,
            FileChangeDebounce debounce,
            TaskRouter taskRouter,
            WatchRegistrar watchRegistrar,
            DirectoryReconciliationService reconciliationService,
            CountDownLatch watcherReady
    ) {
        this.path = path.toAbsolutePath().normalize();
        this.debounce = debounce;
        this.taskRouter = taskRouter;
        this.watchRegistrar = watchRegistrar;
        this.reconciliationService = reconciliationService;
        this.watcherReady = watcherReady;
    }

    public void watch()
            throws IOException, InterruptedException {
        try (WatchService watcher = FileSystems.getDefault().newWatchService()) {
            registerRoot(watcher);
            watchRegistrar.unavailableDirectories().forEach(reconciliationService::retryUnavailablePath);

            watcherReady.countDown();
            System.out.println("Directory watcher started, all directory is registered");

            while (true) {
                WatchKey key = watcher.take();
                Path directory = watchRegistrar.directoryFor(key);

                if (directory == null) {
                    key.reset();
                    continue;
                }

                directory = directory.toAbsolutePath().normalize();

                for (WatchEvent<?> event : key.pollEvents()) {
                    WatchEvent.Kind<?> kind = event.kind();

                    if (kind == StandardWatchEventKinds.OVERFLOW) {
                        handleOverflow(directory);
                        continue;
                    }

                    Path changedPath = (Path) event.context();
                    Path fullPath = directory.resolve(changedPath);

                    if (Files.isSymbolicLink(fullPath)) {
                        if (kind == StandardWatchEventKinds.ENTRY_MODIFY ||
                                kind == StandardWatchEventKinds.ENTRY_CREATE) {
                            debounce.debounceCancel(fullPath);
                            taskRouter.route(new FileTask(fullPath, ChangeType.DELETED));
                            continue;
                        }
                    }

                    if (kind == StandardWatchEventKinds.ENTRY_CREATE
                            && Files.isDirectory(fullPath)) {
                        try {
                            watchRegistrar.registerRecursively(fullPath, watcher);
                            requestRescan(fullPath);
                        } catch (NoSuchFileException e) {
                            reconciliationService.request(directory);
                        } catch (AccessDeniedException e) {
                            watchRegistrar.deferRegistration(fullPath);
                        }
                        watchRegistrar.unavailableDirectories().stream()
                                .filter(candidate -> candidate.startsWith(fullPath))
                                .forEach(reconciliationService::retryUnavailablePath);
                        continue;
                    } else if (kind == StandardWatchEventKinds.ENTRY_DELETE) {
                        reconciliationService.request(directory);
                    }


                    if (fullPath.toString().endsWith(".md")) {
                        if (kind == StandardWatchEventKinds.ENTRY_MODIFY) {
                            handleModify(fullPath);
                            continue;
                        }

                        System.out.println(
                                String.format("File changed: %s", changedPath.toString())
                        );

                        ChangeType changeType;
                        if (kind == StandardWatchEventKinds.ENTRY_CREATE) {
                            changeType = ChangeType.CREATED;
                        } else if (kind == StandardWatchEventKinds.ENTRY_DELETE) {
                            changeType = ChangeType.DELETED;
                            debounce.debounceCancel(fullPath);
                        } else {
                            continue;
                        }

                        taskRouter.route(new FileTask(fullPath, changeType));
                    }
                }

                if (!key.reset()) {
                    watchRegistrar.remove(key);

                    if (directory.equals(path)) {
                        throw new RootWatchLostException("Root directory lost " + path.toString());
                    }

                    if (watchRegistrar.isEmpty()) {
                        break;
                    }
                }
            }
        }
    }

    private void requestRescan(Path path) {
        reconciliationService.request(path);
    }

    private void registerRoot(WatchService watcher) throws IOException, InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                watchRegistrar.registerRecursively(path, watcher);
                if (watchRegistrar.isEmpty()) {
                    throw new NotDirectoryException(path.toString());
                }
                return;
            } catch (AccessDeniedException e) {
                if (attempt == 3) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
    }

    void handleModify(Path fullPath) {
        if (!fullPath.toString().endsWith(".md") || Files.isDirectory(fullPath)) {
            return;
        }
        debounce.debounceOnModify(new FileTask(fullPath, ChangeType.MODIFIED));
    }

    void handleOverflow(Path directory) {
        System.err.println(
                "WatchService OVERFLOW, запускается сверка: " + directory
        );
        requestRescan(directory);
    }

    public Exception getStartupFailure() {
        return startupFailure;
    }

    public CompletableFuture<Void> getTermination() {
        return termination.copy();
    }

    @Override
    public void run() {
        try {
            watch();
            termination.complete(null);
        } catch (InterruptedException t) {
            Thread.currentThread().interrupt();
            termination.complete(null);
        } catch (RootWatchLostException e) {
            startupFailure = e;
            termination.completeExceptionally(e);
        } catch (java.io.IOException e) {
            e.printStackTrace();
            startupFailure = e;
            termination.completeExceptionally(e);
        } catch (RuntimeException e) {
            startupFailure = e;
            termination.completeExceptionally(e);
        } finally {
            watcherReady.countDown();
            termination.complete(null);
        }
    }
}
