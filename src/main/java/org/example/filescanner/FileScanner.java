package org.example.filescanner;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HashSet;
import java.util.Set;

public class FileScanner {


    @FunctionalInterface
    public interface FileHandler {
        void handle(Path path) throws InterruptedException;
    }

    public Set<Path> scanFile(Path root, FileHandler handler)
            throws InterruptedException, IOException {
        Set<Path> unavailablePaths = new HashSet<>();

        try {
            Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attrs)
                        throws IOException {
                    checkInterrupted();
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
                    checkInterrupted();
                    return handleFailure(file, exc);
                }

                @Override
                public FileVisitResult postVisitDirectory(Path directory, IOException exc) throws IOException {
                    checkInterrupted();
                    return exc == null ? FileVisitResult.CONTINUE : handleFailure(directory, exc);
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                        throws IOException {
                    checkInterrupted();
                    if (!attrs.isRegularFile() || !isMarkdown(file)) {
                        return FileVisitResult.CONTINUE;
                    }

                    try {
                        handler.handle(file);
                    } catch (InterruptedException ex) {
                        throw interruptedWalk(ex);
                    }
                    return FileVisitResult.CONTINUE;
                }

                private FileVisitResult handleFailure(Path path, IOException failure) throws IOException {
                    if (!path.equals(root)) {
                        if (failure instanceof AccessDeniedException) {
                            unavailablePaths.add(path);
                            return FileVisitResult.CONTINUE;
                        }
                        if (failure instanceof NoSuchFileException) {
                            return FileVisitResult.CONTINUE;
                        }
                    }
                    throw failure;
                }
            });

            return Set.copyOf(unavailablePaths);
        } catch (InterruptedIOException e) {
            if (e.getCause() instanceof InterruptedException interruptedException) {
                throw interruptedException;
            }
            throw e;
        }

    }

    private static void checkInterrupted() throws InterruptedIOException {
        if (Thread.currentThread().isInterrupted()) {
            throw interruptedWalk(new InterruptedException("File scan interrupted"));
        }
    }

    private static InterruptedIOException interruptedWalk(InterruptedException cause) {
        var wrapper = new InterruptedIOException(cause.getMessage());
        wrapper.initCause(cause);
        return wrapper;
    }

    private boolean isMarkdown(Path path) {
        return path
                .getFileName()
                .toString()
                .endsWith(".md");
    }
}
