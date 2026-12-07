package org.example.reconciliation;

import org.example.filescanner.FileScanner;
import org.example.model.ChangeType;
import org.example.model.FileTask;
import org.example.model.TaskSource;
import org.example.processor.FileIndex;
import org.example.route.TaskRouter;
import org.example.watcher.WatchRegistrar;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

public class DirectoryReconciler {
    private final FileScanner scanner;
    private final FileIndex index;
    private final TaskRouter router;
    private final WatchRegistrar registrar;

    public DirectoryReconciler(
            FileScanner scanner,
            FileIndex index,
            TaskRouter router
    ) {
        this(scanner, index, router, null);
    }

    public DirectoryReconciler(FileScanner scanner, FileIndex index, TaskRouter router,
                               WatchRegistrar registrar) {
        this.scanner = scanner;
        this.index = index;
        this.router = router;
        this.registrar = registrar;
    }

    public Set<Path> reconcile(Path directory)
            throws IOException, InterruptedException {
        Set<Path> pathsToReconcile = new HashSet<>();
        Set<Path> unavailablePaths;
        try {
            if (registrar != null) {
                registrar.retryRegistration(directory);
            }
            unavailablePaths = scanner.scanFile(directory, pathsToReconcile::add);
        } catch (NoSuchFileException e) {
            if (!Files.notExists(directory, LinkOption.NOFOLLOW_LINKS)) {
                throw e;
            }
            pathsToReconcile.clear();
            unavailablePaths = Set.of();
        }
        Set<Path> indexedPaths = index.snapshotPaths();

        for (Path indexedPath : indexedPaths) {
            if (indexedPath.startsWith(directory)) {
                pathsToReconcile.add(indexedPath);
            }
        }
        for (Path newSnapshotPath : pathsToReconcile) {
            if (unavailablePaths.stream().anyMatch(newSnapshotPath::startsWith)) {
                continue;
            }

            router.route(new FileTask(
                    newSnapshotPath,
                    ChangeType.MODIFIED,
                    TaskSource.RECONCILIATION
            ));
        }
        if (registrar == null) {
            return Set.copyOf(unavailablePaths);
        }
        Set<Path> retries = new HashSet<>(unavailablePaths);
        registrar.unavailableDirectories().stream()
                .filter(path -> path.startsWith(directory))
                .forEach(retries::add);
        return Set.copyOf(retries);

    }

}
