package org.example.pipeline;

import org.example.filescanner.FileScanner;
import org.example.model.ChangeType;
import org.example.model.FileTask;
import org.example.route.TaskRouter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

public class FileProducer implements Runnable {
    private static final int MAX_SCAN_ATTEMPTS = 3;
    private static final long RETRY_DELAY_MILLIS = 200;
    private final Path path;
    private final TaskRouter taskRouter;
    private final FileScanner scanner;
    private final Consumer<Path> unavailablePathHandler;
    private IOException scanFailure;
    private final CompletableFuture<Void> completionFuture;


    public FileProducer(Path path, TaskRouter taskRouter, FileScanner scanner) {
        this(path, taskRouter, scanner, ignored -> { });
    }

    public FileProducer(Path path, TaskRouter taskRouter, FileScanner scanner,
                        Consumer<Path> unavailablePathHandler) {
        this.path = path;
        this.taskRouter = taskRouter;
        this.scanner = scanner;
        this.unavailablePathHandler = unavailablePathHandler;
        completionFuture = new CompletableFuture<>();
    }

    @Override
    public void run() {
        try {
            for (int attempt = 1; attempt <= MAX_SCAN_ATTEMPTS; attempt++) {
                try {
                    var unavailablePaths = scanner.scanFile(
                            path,
                            path1 -> taskRouter.route(
                                    new FileTask(path1, ChangeType.CREATED)
                            )
                    );
                    unavailablePaths.forEach(unavailablePathHandler);
                    completionFuture.complete(null);
                    return;
                } catch (AccessDeniedException e) {
                    if (attempt == MAX_SCAN_ATTEMPTS) {
                        throw e;
                    }
                    Thread.sleep(RETRY_DELAY_MILLIS);
                }
            }
        } catch (InterruptedException e) {
            completionFuture.completeExceptionally(e);
            Thread.currentThread().interrupt();
            return;
        } catch (IOException e) {
            e.printStackTrace();
            scanFailure = e;
            completionFuture.completeExceptionally(e);
        } catch (UncheckedIOException e) {
            scanFailure = e.getCause();
            completionFuture.completeExceptionally(e.getCause());
        } catch (RuntimeException e) {
            completionFuture.completeExceptionally(e);
        }
    }

    public CompletableFuture<Void> getCompletionFuture() {
        return completionFuture.copy();
    }

    public IOException getScanFailure() {
        return scanFailure;
    }
}
