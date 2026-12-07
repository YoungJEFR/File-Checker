package example;

import org.example.filescanner.FileScanner;
import org.example.model.ChangeType;
import org.example.model.FileInfo;
import org.example.model.FileTask;
import org.example.model.TaskSource;
import org.example.model.WorkerTask;
import org.example.processor.FileIndex;
import org.example.reconciliation.DirectoryReconciler;
import org.example.route.TaskRouter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DirectoryReconcilerTest {

    @TempDir
    Path tempDir;

    @Test
    void shouldRouteUnionOfDiskAndIndexedPathsInsideDirectory()
            throws Exception {
        Path directory = Files.createDirectory(tempDir.resolve("target"));
        Path nestedDirectory = Files.createDirectory(
                directory.resolve("nested")
        );
        Path commonPath = Files.write(
                directory.resolve("common.md"),
                new byte[10]
        );
        Path diskOnlyPath = Files.write(
                nestedDirectory.resolve("disk-only.md"),
                new byte[20]
        );
        Path indexOnlyPath = directory.resolve("index-only.md");
        Path outsidePath = tempDir.resolve("outside.md");

        FileIndex fileIndex = new FileIndex();
        fileIndex.addToMap(fileInfo(commonPath));
        fileIndex.addToMap(fileInfo(indexOnlyPath));
        fileIndex.addToMap(fileInfo(outsidePath));

        BlockingQueue<WorkerTask> queue = new ArrayBlockingQueue<>(20);
        TaskRouter router = new TaskRouter(List.of(queue));
        DirectoryReconciler reconciler = new DirectoryReconciler(
                new FileScanner(),
                fileIndex,
                router
        );

        reconciler.reconcile(directory);

        List<WorkerTask> workerTasks = new ArrayList<>();
        queue.drainTo(workerTasks);
        List<FileTask> routedTasks = workerTasks.stream()
                .map(FileTask.class::cast)
                .toList();
        Set<Path> routedPaths = routedTasks.stream()
                .map(FileTask::path)
                .collect(Collectors.toSet());

        assertEquals(
                Set.of(commonPath, diskOnlyPath, indexOnlyPath),
                routedPaths
        );
        assertEquals(3, routedTasks.size(), "Один путь отправлен дважды");
        assertTrue(routedTasks.stream().allMatch(task ->
                task.changeType() == ChangeType.MODIFIED
                        && task.taskSource() == TaskSource.RECONCILIATION
        ));
    }

    @Test
    void shouldSkipUnavailablePathsAndTheirDescendants() throws Exception {
        Path directory = tempDir;
        Path unavailableDirectory = directory.resolve("docs");
        Path unavailableFile = directory.resolve("unreadable.md");
        Path indexedDescendant = unavailableDirectory.resolve("archive/a.md");
        Path indexedNeighbor = directory.resolve("docs-old/b.md");
        Path scannedDescendant = unavailableDirectory.resolve("found-before-failure.md");
        Path scannedNeighbor = directory.resolve("notes/new.md");

        FileIndex index = new FileIndex();
        index.addToMap(fileInfo(indexedDescendant));
        index.addToMap(fileInfo(unavailableFile));
        index.addToMap(fileInfo(indexedNeighbor));
        FileScanner scanner = new FileScanner() {
            @Override
            public Set<Path> scanFile(Path root, FileHandler handler) throws InterruptedException {
                handler.handle(scannedDescendant);
                handler.handle(scannedNeighbor);
                return Set.of(unavailableDirectory, unavailableFile);
            }
        };
        BlockingQueue<WorkerTask> queue = new ArrayBlockingQueue<>(10);
        DirectoryReconciler reconciler = new DirectoryReconciler(
                scanner, index, new TaskRouter(List.of(queue))
        );

        Set<Path> unavailablePaths = reconciler.reconcile(directory);

        assertEquals(Set.of(unavailableDirectory, unavailableFile), unavailablePaths);
        Set<Path> routedPaths = queue.stream()
                .map(FileTask.class::cast)
                .map(FileTask::path)
                .collect(Collectors.toSet());
        assertEquals(Set.of(indexedNeighbor, scannedNeighbor), routedPaths);
    }

    private FileInfo fileInfo(Path path) {
        return new FileInfo(
                FileTime.fromMillis(0),
                path.getFileName().toString(),
                10,
                path
        );
    }
}
