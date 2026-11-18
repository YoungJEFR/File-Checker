package example.support;

import java.io.IOException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

import static org.junit.jupiter.api.Assumptions.abort;

public final class SymbolicLinks {
    private SymbolicLinks() { }

    public static Path create(Path link, Path target) throws IOException {
        try {
            return Files.createSymbolicLink(link, target);
        } catch (UnsupportedOperationException e) {
            return abort("Файловая система не поддерживает символические ссылки: " + e);
        } catch (FileSystemException e) {
            String reason = String.valueOf(e.getReason()).toLowerCase(Locale.ROOT);
            if (reason.contains("privilege") || reason.contains("привилег")
                    || reason.contains("1314") || reason.contains("требуемыми правами")) {
                return abort("Нет системного права на создание символических ссылок: " + e);
            }
            throw e;
        }
    }
}
