package example;

import example.support.SymbolicLinks;
import org.example.filescanner.FileScanner;
import org.example.model.*;
import org.example.pipeline.FileWorker;
import org.example.processor.FileIndex;
import org.example.processor.FileProcessor;
import org.example.processor.FileTaskProcessor;
import org.example.recovery.FileRecoveryCoordinator;
import org.example.route.TaskRouter;
import org.example.watcher.WatchRegistrar;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.*;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class SymbolicLinkPolicyTest {
    @TempDir
    Path tempDir;

    @Test
    void scannerShouldKeepRegularFilesAndSkipInternalExternalBrokenAndDirectoryLinks() throws Exception {
        Path root = Files.createDirectory(tempDir.resolve("watched"));
        Path normal = Files.writeString(root.resolve("normal.md"), "inside");
        Path outside = Files.createDirectory(tempDir.resolve("outside"));
        Path external = Files.writeString(outside.resolve("external.md"), "outside");
        SymbolicLinks.create(root.resolve("internal-link.md"), normal);
        SymbolicLinks.create(root.resolve("external-link.md"), external);
        SymbolicLinks.create(root.resolve("broken.md"), tempDir.resolve("missing.md"));
        SymbolicLinks.create(root.resolve("external-directory"), outside);
        SymbolicLinks.create(root.resolve("cycle"), root);
        Set<Path> found = new HashSet<>();

        new FileScanner().scanFile(root, found::add);

        assertEquals(Set.of(normal), found);
        assertEquals("outside", Files.readString(external));
    }

    @Test
    void processorShouldRejectLinkToRegularFileWithoutReadingTargetMetadata() throws Exception {
        Path target = Files.write(tempDir.resolve("target.md"), new byte[80]);
        Path link = SymbolicLinks.create(tempDir.resolve("link.md"), target);

        assertThrows(NotRegularFileException.class,
                () -> FileProcessor.process(new FileTask(link)));
        assertEquals(80, Files.size(target));
    }

    @Test
    void processorShouldTreatBrokenLinkAsNonRegularFile() throws Exception {
        Path link = SymbolicLinks.create(tempDir.resolve("broken.md"), tempDir.resolve("missing.md"));

        assertTrue(Files.isSymbolicLink(link));
        assertThrows(NotRegularFileException.class,
                () -> FileProcessor.process(new FileTask(link)));
    }

    @Test
    void registrarShouldRejectDirectoryLinksEvenWhenWalkerReturnsThem() throws Exception {
        Path root = Files.createDirectory(tempDir.resolve("watched"));
        Path regular = Files.createDirectory(root.resolve("regular"));
        Path outside = Files.createDirectory(tempDir.resolve("outside"));
        Path externalLink = SymbolicLinks.create(root.resolve("external"), outside);
        Path internalLink = SymbolicLinks.create(root.resolve("internal"), regular);
        Map<WatchKey, Path> registered = new ConcurrentHashMap<>();
        WatchRegistrar registrar = new WatchRegistrar(registered,
                path -> Stream.of(root, regular, externalLink, internalLink));

        try (WatchService watchService = FileSystems.getDefault().newWatchService()) {
            registrar.registerRecursively(root, watchService);
            assertEquals(Set.of(root, regular), Set.copyOf(registered.values()));
        }
        assertTrue(registered.keySet().stream().noneMatch(WatchKey::isValid));
    }

    @Test
    void symbolicDirectoryPassedDirectlyToRegistrarShouldNotBeRegistered() throws Exception {
        Path target = Files.createDirectory(tempDir.resolve("target"));
        Path link = SymbolicLinks.create(tempDir.resolve("link"), target);
        Map<WatchKey, Path> registered = new ConcurrentHashMap<>();

        try (WatchService watchService = FileSystems.getDefault().newWatchService()) {
            new WatchRegistrar(registered).registerRecursively(link, watchService);
            assertTrue(registered.isEmpty());
        }
    }

    @Test
    void replacingQueuedRegularFileWithLinkShouldRemoveStaleEntryWithoutRecovery() throws Exception {
        Path file = Files.write(tempDir.resolve("notes.md"), new byte[10]);
        Path target = Files.write(tempDir.resolve("target.md"), new byte[80]);
        // Проверка возможности создания ссылок выполняется до запуска потоков.
        Path probe = SymbolicLinks.create(tempDir.resolve("probe"), target);
        Files.delete(probe);
        FilesStat statistics = new FilesStat();
        FileIndex index = new FileIndex();
        index.addToMap(FileProcessor.process(new FileTask(file)));
        statistics.fileAdded(10);
        BlockingQueue<WorkerTask> queue = new ArrayBlockingQueue<>(3);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        AtomicInteger recoveryCalls = new AtomicInteger();
        FileRecoveryCoordinator recovery = new FileRecoveryCoordinator(
                scheduler, new TaskRouter(List.of(queue)), 3, (task, cause) -> { }
        ) {
            @Override
            public boolean onFailure(FileTask task, IOException cause) {
                recoveryCalls.incrementAndGet();
                return super.onFailure(task, cause);
            }
        };
        CountDownLatch processorEntered = new CountDownLatch(1);
        CountDownLatch allowRead = new CountDownLatch(1);
        FileTaskProcessor processor = task -> {
            processorEntered.countDown();
            allowRead.await();
            return FileProcessor.process(task);
        };
        CompletableFuture<Void> workerFailure = new CompletableFuture<>();
        Thread worker = new Thread(new FileWorker(
                queue, statistics, index, recovery, processor, new Object(), workerFailure
        ), "SymbolicLinkReplacementTest");
        BarrierTask processed = new BarrierTask(1);

        try {
            queue.put(new FileTask(file, ChangeType.MODIFIED));
            worker.start();
            assertTrue(processorEntered.await(2, TimeUnit.SECONDS));
            Files.delete(file);
            SymbolicLinks.create(file, target);
            queue.put(processed);
            allowRead.countDown();
            processed.getCompletionFuture().get(2, TimeUnit.SECONDS);

            assertTrue(index.snapshotMap().isEmpty());
            assertEquals(0, statistics.countFiles());
            assertEquals(0, statistics.totalBytes());
            assertEquals(0, statistics.countError());
            assertEquals(0, recoveryCalls.get());
            assertFalse(workerFailure.isDone());
            assertTrue(worker.isAlive(), "Обнаружение ссылки не должно останавливать Worker");
            assertEquals(80, Files.size(target));
            queue.put(new StopTask());
            worker.join(2_000);
            assertFalse(worker.isAlive());
        } finally {
            allowRead.countDown();
            worker.interrupt();
            worker.join(2_000);
            recovery.shutdown();
            scheduler.shutdownNow();
            assertTrue(scheduler.awaitTermination(2, TimeUnit.SECONDS));
        }
    }
}
