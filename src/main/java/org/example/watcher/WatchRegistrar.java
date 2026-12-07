package org.example.watcher;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

public final class WatchRegistrar {

    @FunctionalInterface
    public interface DirectoryWalker {
        Stream<Path> walk(Path root) throws IOException;
    }

    private final Map<WatchKey, Path> registeredDirectories;
    private final DirectoryWalker directoryWalker;
    private final Set<Path> unavailableDirectories = ConcurrentHashMap.newKeySet();
    private WatchService activeWatcher;

    public WatchRegistrar(Map<WatchKey, Path> registeredDirectories) {
        this.registeredDirectories = registeredDirectories;
        this.directoryWalker = null;
    }

    public WatchRegistrar(Map<WatchKey, Path> registeredDirectories,
                          DirectoryWalker directoryWalker) {
        this.registeredDirectories = registeredDirectories;
        this.directoryWalker = java.util.Objects.requireNonNull(directoryWalker, "directoryWalker");
    }

    public synchronized void registerRecursively(
            Path root,
            WatchService watchService
    ) throws IOException {
        activeWatcher = watchService;
        if (directoryWalker == null) {
            registerTree(root, watchService);
            return;
        }

        try (Stream<Path> paths = directoryWalker.walk(root)) {
            Iterator<Path> directories = paths
                    .filter(path -> !Files.isSymbolicLink(path))
                    .filter(Files::isDirectory)
                    .iterator();

            while (directories.hasNext()) {
                register(directories.next(), watchService);
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    public Set<Path> unavailableDirectories() {
        return Set.copyOf(unavailableDirectories);
    }

    void deferRegistration(Path directory) {
        unavailableDirectories.add(directory.toAbsolutePath().normalize());
    }

    public synchronized void retryRegistration(Path path) throws IOException {
        Path directory = path.toAbsolutePath().normalize();
        if (activeWatcher != null && unavailableDirectories.contains(directory)) {
            try {
                registerTree(directory, activeWatcher);
                unavailableDirectories.remove(directory);
            } catch (NoSuchFileException e) {
                unavailableDirectories.remove(directory);
            } catch (ClosedWatchServiceException ignored) {
                // The watcher closes before the reconciliation executor is drained.
            }
        }
    }

    private void registerTree(Path root, WatchService watcher) throws IOException {
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attrs)
                    throws IOException {
                try {
                    register(directory, watcher);
                    unavailableDirectories.remove(directory.toAbsolutePath().normalize());
                    return FileVisitResult.CONTINUE;
                } catch (IOException e) {
                    handleFailure(directory, e);
                    return FileVisitResult.SKIP_SUBTREE;
                }
            }

            @Override
            public FileVisitResult visitFileFailed(Path path, IOException error) throws IOException {
                return handleFailure(path, error);
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException error) throws IOException {
                return error == null ? FileVisitResult.CONTINUE : handleFailure(directory, error);
            }

            private FileVisitResult handleFailure(Path path, IOException error) throws IOException {
                if (!path.equals(root)) {
                    if (error instanceof AccessDeniedException) {
                        deferRegistration(path);
                        return FileVisitResult.CONTINUE;
                    }
                    if (error instanceof NoSuchFileException) {
                        unavailableDirectories.remove(path.toAbsolutePath().normalize());
                        return FileVisitResult.CONTINUE;
                    }
                }
                throw error;
            }
        });
    }

    private void register(
            Path directory,
            WatchService watchService
    ) throws IOException {

        WatchKey key = directory.register(
                watchService,
                StandardWatchEventKinds.ENTRY_CREATE,
                StandardWatchEventKinds.ENTRY_DELETE,
                StandardWatchEventKinds.ENTRY_MODIFY
        );

        registeredDirectories.put(key, directory);
    }

    public Path directoryFor(WatchKey key) {
        return registeredDirectories.get(key);
    }

    public void remove(WatchKey key) {
        registeredDirectories.remove(key);
    }

    public boolean isEmpty() {
        return registeredDirectories.isEmpty();
    }
}
