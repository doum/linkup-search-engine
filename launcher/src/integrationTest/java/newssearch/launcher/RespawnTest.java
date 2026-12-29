package newssearch.launcher;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs the argument file as the manager does. */
class RespawnTest {

    @TempDir Path folder;

    private int respawn(String crawler) throws Exception {
        Path arguments = new Stack(folder).respawnArguments();
        Path output = folder.resolve("output.txt");
        Process launcher = new ProcessBuilder(Processes.java(), "@" + arguments, crawler).directory(folder.toFile())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        assertThat(launcher.waitFor(30, TimeUnit.SECONDS)).isTrue();
        assertThat(Files.readString(output)).doesNotContain("Exception");
        return launcher.exitValue();
    }

    @Test
    void leavesStoppedCrawlersAndOtherProcessesAlone() throws Exception {
        assertThat(respawn("crawler-1")).isEqualTo(3);

        Files.writeString(folder.resolve("runtime/run/kafka.pid"), "0 ?");
        assertThat(respawn("kafka")).isEqualTo(3);
    }

    @Test
    void startsACrashedCrawler() throws Exception {
        Files.createDirectories(folder.resolve("runtime/run"));
        Files.writeString(folder.resolve("runtime/run/crawler-1.pid"), "0 ?"); // no such process

        // There is no program in this folder, so the new process ends at once, but it was started.
        assertThat(respawn("crawler-1")).isZero();

        assertThat(Files.readString(folder.resolve("runtime/run/crawler-1.pid"))).doesNotStartWith("0 ");
        assertThat(folder.resolve("runtime/logs/crawler-1.log")).exists();
    }
}
