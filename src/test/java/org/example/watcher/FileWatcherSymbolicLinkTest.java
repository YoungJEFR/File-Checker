package org.example.watcher;

import example.support.SymbolicLinks;
import org.example.filescanner.FileScanner;
import org.example.model.ChangeType;
import org.example.model.FileTask;
import org.example.model.WorkerTask;
import org.example.processor.FileIndex;
import org.example.reconciliation.DirectoryReconciler;
import org.example.reconciliation.DirectoryReconciliationService;
import org.example.route.TaskRouter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.WatchKey;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class FileWatcherSymbolicLinkTest {
    @TempDir
    Path tempDir;

    @Test
    void createdFileLinkShouldCancelDebounceAndRouteDeletionBeforeNextEvent() throws Exception {
        assertLinkIsRejected(Files.writeString(tempDir.resolve("target.md"), "outside"));
    }

    @Test
    void createdDirectoryLinkShouldNotBeRegisteredOrRescanned() throws Exception {
        Path target = Files.createDirectory(tempDir.resolve("outside"));
        Files.writeString(target.resolve("outside.md"), "outside");
        assertLinkIsRejected(target);
    }

    @Test
    void createdBrokenLinkShouldAlsoBeExcluded() throws Exception {
        assertLinkIsRejected(tempDir.resolve("missing.md"));
    }

    private void assertLinkIsRejected(Path target) throws Exception {
        // Проверяем право создания ссылок до выделения ресурсов и запуска watcher.
        Path probe = SymbolicLinks.create(tempDir.resolve("probe"), target);
        Files.delete(probe);
        Path root = Files.createDirectory(tempDir.resolve("watched"));
        Path link = root.resolve("link.md");
        BlockingQueue<WorkerTask> tasks = new LinkedBlockingQueue<>();
        List<String> operations = new CopyOnWriteArrayList<>();
        List<Path> rescanRequests = new CopyOnWriteArrayList<>();
        Map<WatchKey, Path> registrations = new ConcurrentHashMap<>();
        ScheduledExecutorService debounceExecutor = Executors.newSingleThreadScheduledExecutor();
        ExecutorService rescanExecutor = Executors.newSingleThreadExecutor();
        TaskRouter router = new TaskRouter(List.of(tasks)) {
            @Override
            public void route(FileTask task) throws InterruptedException {
                if (task.path().equals(link)) {
                    operations.add("route:" + task.changeType());
                }
                super.route(task);
            }
        };
        FileChangeDebounce debounce = new FileChangeDebounce(debounceExecutor, router) {
            @Override
            public void debounceCancel(Path path) {
                if (path.equals(link)) {
                    operations.add("cancel");
                }
                super.debounceCancel(path);
            }

            @Override
            public void debounceOnModify(FileTask task) {
                // Записываем вызов вместо таймера: предмет теста — маршрутизация watcher.
                if (task.path().equals(link)) {
                    operations.add("debounce");
                }
            }
        };
        DirectoryReconciliationService reconciliation = new DirectoryReconciliationService(
                rescanExecutor, new DirectoryReconciler(new FileScanner(), new FileIndex(), router)
        ) {
            @Override
            public void request(Path directory) {
                rescanRequests.add(directory);
            }
        };
        CountDownLatch ready = new CountDownLatch(1);
        FileWatcher watcher = new FileWatcher(root, debounce, router,
                new WatchRegistrar(registrations), reconciliation, ready);
        Thread thread = new Thread(watcher, "SymbolicLinkWatcherTest");

        try {
            thread.start();
            assertTrue(ready.await(2, TimeUnit.SECONDS));
            assertFalse(watcher.getTermination().isDone());

            SymbolicLinks.create(link, target);
            assertEquals(new FileTask(link, ChangeType.DELETED), tasks.poll(2, TimeUnit.SECONDS));
            assertTrue(operations.size() >= 2);
            assertEquals(List.of("cancel", "route:DELETED"), operations.subList(0, 2));

            // Дождёмся следующего CREATE, чтобы проверить продолжение цикла
            // и отсутствие обычного CREATE ссылки после её специальной обработки.
            Path marker = Files.writeString(root.resolve("next.md"), "normal");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (true) {
                long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "Watcher не обработал следующий обычный файл");
                WorkerTask task = tasks.poll(remaining, TimeUnit.NANOSECONDS);
                assertNotNull(task);
                if (task instanceof FileTask fileTask) {
                    assertFalse(fileTask.path().equals(link)
                                    && fileTask.changeType() != ChangeType.DELETED,
                            "Ссылка попала в обычную файловую обработку");
                    if (fileTask.path().equals(marker) && fileTask.changeType() == ChangeType.CREATED) {
                        break;
                    }
                }
            }
            assertFalse(operations.contains("debounce"));
            assertEquals(List.of(root), List.copyOf(registrations.values()),
                    "Watcher не должен регистрировать цель ссылки");
            assertTrue(rescanRequests.isEmpty(), "Ссылка не должна запускать rescan");
            assertFalse(watcher.getTermination().isDone());
            assertTrue(thread.isAlive());
        } finally {
            thread.interrupt();
            thread.join(2_000);
            debounce.shutdown();
            reconciliation.shutdown();
            debounceExecutor.shutdownNow();
            rescanExecutor.shutdownNow();
            assertTrue(debounceExecutor.awaitTermination(2, TimeUnit.SECONDS));
            assertTrue(rescanExecutor.awaitTermination(2, TimeUnit.SECONDS));
            assertFalse(thread.isAlive());
        }
    }
}
