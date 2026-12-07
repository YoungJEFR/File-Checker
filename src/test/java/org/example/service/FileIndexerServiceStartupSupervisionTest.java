package org.example.service;

import org.example.filescanner.FileScanner;
import org.example.model.BarrierTask;
import org.example.pipeline.FileProducer;
import org.example.processor.FileIndex;
import org.example.processor.FileProcessor;
import org.example.reconciliation.DirectoryReconciliationService;
import org.example.watcher.WatchRegistrar;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class FileIndexerServiceStartupSupervisionTest {
    @TempDir
    Path tempDir;

    @Test
    void watcherFailureWhileAwaitingBarrierShouldFailStartWithOriginalCause() throws Exception {
        assertFailureWhileAwaitingBarrier(false);
    }

    @Test
    void reconciliationFailureWhileAwaitingBarrierShouldFailStartWithOriginalCause() throws Exception {
        assertFailureWhileAwaitingBarrier(true);
    }

    @Test
    void watcherFailureDuringInitialScanShouldCancelProducerAndPreserveStartupCause() throws Exception {
        assertEarlyFailureStopsStartup(false);
    }

    @Test
    void reconciliationFailureDuringInitialScanShouldCancelProducerAndPreserveStartupCause() throws Exception {
        assertEarlyFailureStopsStartup(true);
    }

    private void assertEarlyFailureStopsStartup(boolean failReconciliation) throws Exception {
        Path root = tempDir.toAbsolutePath().normalize();
        Path newDirectory = root.resolve("new-directory");
        IOException watcherFailure = new IOException("Registration failed after watcher became ready");
        IllegalStateException reconciliationFailure = new IllegalStateException("Early reconciliation failed");
        Throwable expected = failReconciliation ? reconciliationFailure : watcherFailure;
        CountDownLatch initialScanEntered = new CountDownLatch(1);
        CountDownLatch releaseScan = new CountDownLatch(1);
        CountDownLatch producerInterrupted = new CountDownLatch(1);
        AtomicInteger scanCalls = new AtomicInteger();
        FileScanner scanner = new FileScanner() {
            @Override
            public Set<Path> scanFile(Path directory, FileHandler handler) throws InterruptedException {
                if (scanCalls.incrementAndGet() == 1) {
                    initialScanEntered.countDown();
                    try {
                        releaseScan.await();
                    } catch (InterruptedException e) {
                        producerInterrupted.countDown();
                        throw e;
                    }
                } else {
                    throw reconciliationFailure;
                }
                return Set.of();
            }
        };
        WatchRegistrar registrar = new WatchRegistrar(new ConcurrentHashMap<>(), directory -> {
            if (directory.toAbsolutePath().normalize().equals(newDirectory)) {
                throw watcherFailure;
            }
            return Files.walk(directory);
        });
        FileIndexerService service = new FileIndexerService(
                2, root, 3, 10, FileProcessor::process, scanner, new FileIndex(), registrar
        );
        AtomicReference<Throwable> startFailure = new AtomicReference<>();
        Thread starter = new Thread(() -> {
            try {
                service.start();
            } catch (Throwable cause) {
                startFailure.set(cause);
            }
        }, "EarlyFailureStarterTest");

        try {
            starter.start();
            assertTrue(initialScanEntered.await(3, TimeUnit.SECONDS), "Producer не начал обход");
            assertEquals(FileIndexerState.STARTING, stateOf(service));
            assertTrue(((Thread) value(service, "watcherSupervisorThread")).isAlive(),
                    "Supervisor должен наблюдать за компонентами до завершения initial scan");

            if (failReconciliation) {
                ((DirectoryReconciliationService) value(service, "reconciliationService")).request(root);
            } else {
                Files.createDirectory(newDirectory);
            }

            assertTrue(producerInterrupted.await(3, TimeUnit.SECONDS),
                    "Авария должна отменить initial scan без освобождения latch из теста");
            starter.join(3_000);
            assertFalse(starter.isAlive(), "start() остался ждать initial scan");
            assertEquals(1, releaseScan.getCount(), "Тест не должен вручную завершать initial scan");

            ExecutionException terminationFailure = assertThrows(ExecutionException.class,
                    () -> service.getTermination().get(3, TimeUnit.SECONDS));
            assertSame(expected, terminationFailure.getCause(),
                    "Общий termination должен сохранить исходную причину аварии");
            assertEquals(FileIndexerState.STOPPED, stateOf(service));
            for (Thread worker : (Thread[]) value(service, "workers")) {
                assertFalse(worker.isAlive(), worker.getName() + " остался работать");
            }
            for (String name : List.of("watcherThread", "producerThread", "watcherSupervisorThread")) {
                Thread thread = (Thread) value(service, name);
                thread.join(2_000);
                assertFalse(thread.isAlive(), name + " остался работать");
            }
            for (String name : List.of("debounceExecutor", "rescanExecutor", "recoveryExecutor")) {
                assertTrue(((ExecutorService) value(service, name)).isTerminated(), name + " не завершён");
            }
            assertSame(expected, startFailure.get(),
                    "start() должен сообщать исходную ошибку компонента, а не прерывание Producer");
        } finally {
            releaseScan.countDown();
            service.shutdown();
            starter.interrupt();
            starter.join(3_000);
        }
    }

    private void assertFailureWhileAwaitingBarrier(boolean failReconciliation) throws Exception {
        Path root = Files.createDirectory(tempDir.resolve("watched")).toAbsolutePath().normalize();
        // Задачу передаёт тестовый scanner: реальные события по этому файлу исключены.
        Path file = Files.writeString(tempDir.resolve("initial.md"), "content");
        Path newDirectory = root.resolve("new-directory");
        IOException watcherFailure = new IOException("Watcher failed while awaiting barrier");
        IllegalStateException reconciliationFailure = new IllegalStateException("Reconciliation failed before RUNNING");
        Throwable expected = failReconciliation ? reconciliationFailure : watcherFailure;
        AtomicInteger scans = new AtomicInteger();
        CountDownLatch processorEntered = new CountDownLatch(1);
        CountDownLatch allowProcessing = new CountDownLatch(1);
        FileScanner scanner = new FileScanner() {
            @Override
            public Set<Path> scanFile(Path directory, FileHandler handler) throws InterruptedException {
                if (scans.incrementAndGet() == 1) {
                    handler.handle(file);
                } else {
                    throw reconciliationFailure;
                }
                return Set.of();
            }
        };
        WatchRegistrar registrar = new WatchRegistrar(new ConcurrentHashMap<>(), directory -> {
            if (directory.toAbsolutePath().normalize().equals(newDirectory)) {
                throw watcherFailure;
            }
            return Files.walk(directory);
        });
        FileIndexerService service = new FileIndexerService(1, root, 3, 10, task -> {
            processorEntered.countDown();
            allowProcessing.await();
            return FileProcessor.process(task);
        }, scanner, new FileIndex(), registrar);
        AtomicReference<Throwable> startFailure = new AtomicReference<>();
        Thread starter = new Thread(() -> {
            try {
                service.start();
            } catch (Throwable cause) {
                startFailure.set(cause);
            }
        }, "BarrierFailureStarterTest");

        try {
            starter.start();
            assertTrue(processorEntered.await(3, TimeUnit.SECONDS));
            ((FileProducer) value(service, "producer")).getCompletionFuture().get(3, TimeUnit.SECONDS);
            assertEquals(FileIndexerState.STARTING, stateOf(service));
            BlockingQueue<?> queue = (BlockingQueue<?>) ((List<?>) value(service, "queues")).get(0);
            awaitCondition(() -> queue.peek() instanceof BarrierTask,
                    "Барьер не поставлен после завершения Producer");

            if (failReconciliation) {
                ((DirectoryReconciliationService) value(service, "reconciliationService")).request(root);
            } else {
                Files.createDirectory(newDirectory);
            }
            awaitCondition(() -> stateOf(service) == FileIndexerState.STOPPING,
                    "Supervisor не начал остановку после аварии");
            // Worker заканчивает принятую задачу, затем может дойти до barrier и StopTask.
            allowProcessing.countDown();
            starter.join(3_000);
            assertFalse(starter.isAlive(), "start() не вышел из ожидания барьера");

            ExecutionException terminationFailure = assertThrows(ExecutionException.class,
                    () -> service.getTermination().get(3, TimeUnit.SECONDS));
            assertSame(expected, terminationFailure.getCause());
            assertEquals(FileIndexerState.STOPPED, stateOf(service));
            for (Thread worker : (Thread[]) value(service, "workers")) {
                assertFalse(worker.isAlive());
            }
            for (String name : List.of("watcherThread", "producerThread", "watcherSupervisorThread")) {
                Thread thread = (Thread) value(service, name);
                thread.join(2_000);
                assertFalse(thread.isAlive(), name + " остался работать");
            }
            for (String name : List.of("debounceExecutor", "rescanExecutor", "recoveryExecutor")) {
                assertTrue(((ExecutorService) value(service, name)).isTerminated());
            }
            assertSame(expected, startFailure.get(),
                    "Отмена запуска из-за аварии не должна выглядеть как успешный возврат start()");
        } finally {
            allowProcessing.countDown();
            service.shutdown();
            starter.interrupt();
            starter.join(3_000);
        }
    }

    private static void awaitCondition(Callable<Boolean> condition, String message) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.call()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.yield();
        }
    }

    private static FileIndexerState stateOf(FileIndexerService service) throws Exception {
        synchronized (value(service, "lifecycleLock")) {
            return (FileIndexerState) value(service, "indexerState");
        }
    }

    private static Object value(FileIndexerService service, String name) throws Exception {
        Field field = FileIndexerService.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(service);
    }
}
