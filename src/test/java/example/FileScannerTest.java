package example;

import org.example.filescanner.FileScanner;
import org.example.watcher.WatchRegistrar;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.WatchKey;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

class FileScannerTest {
    @TempDir
    Path root;

    @Test
    void shouldScanMarkdownOnly() throws Exception {
        Path markdown = Files.createFile(root.resolve("note.md"));
        Files.createDirectory(root.resolve("folder.md"));
        Files.createFile(root.resolve("notes.txt"));
        var files = new ArrayList<Path>();

        assertTrue(new FileScanner().scanFile(root, files::add).isEmpty());
        assertEquals(List.of(markdown), files);
    }

    @Test
    void shouldPropagateOriginalInterruptionFromHandler() throws Exception {
        Files.createFile(root.resolve("note.md"));
        InterruptedException expected = new InterruptedException("Cancelled");
        assertSame(expected, assertThrows(InterruptedException.class,
                () -> new FileScanner().scanFile(root, file -> { throw expected; })));
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void shouldSkipDeniedSubtreeAndRegisterItWhenAccessReturns() throws Exception {
        Path denied = Files.createDirectory(root.resolve("blocked"));
        Path visible = Files.createFile(root.resolve("visible.md"));
        Files.createFile(denied.resolve("hidden.md"));
        var originalPermissions = Files.getPosixFilePermissions(denied);
        var files = new ArrayList<Path>();
        var registered = new HashMap<WatchKey, Path>();
        var registrar = new WatchRegistrar(registered);
        try (var watcher = FileSystems.getDefault().newWatchService()) {
            try {
                Files.setPosixFilePermissions(denied, PosixFilePermissions.fromString("---------"));
                assumeFalse(Files.isReadable(denied), "Test process can bypass file permissions");
                assertEquals(Set.of(denied), new FileScanner().scanFile(root, files::add));
                assertEquals(List.of(visible), files);
                assertThrows(AccessDeniedException.class, () -> new FileScanner().scanFile(denied, p -> { }));
                registrar.registerRecursively(root, watcher);
                assertEquals(Set.of(root), Set.copyOf(registered.values()));
                assertEquals(Set.of(denied), registrar.unavailableDirectories());
            } finally {
                Files.setPosixFilePermissions(denied, originalPermissions);
            }
            registrar.retryRegistration(denied);
            assertEquals(Set.of(root, denied), Set.copyOf(registered.values()));
            assertTrue(registrar.unavailableDirectories().isEmpty());
        }
    }
}
