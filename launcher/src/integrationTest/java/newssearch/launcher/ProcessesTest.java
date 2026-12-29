package newssearch.launcher;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.FileOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ProcessesTest {

    /** A process that says when it runs and when it closes cleanly. Its main is not public, which Java 25 allows. */
    static final class Sample {
        static void main(String[] args) throws Exception {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> System.out.println("closed")));
            System.out.println("running");
            if (args[0].equals("crash")) {
                System.exit(3);
            }
            Thread.sleep(Duration.ofMinutes(1));
        }
    }

    @TempDir Path folder;
    private Processes processes;

    @BeforeEach
    void create() throws Exception {
        processes = open();
    }

    @AfterEach
    void stopAll() throws Exception {
        processes.stop(processes.names(), Duration.ofSeconds(5));
    }

    private Processes open() throws Exception {
        return new Processes(folder.resolve("run"), folder.resolve("logs"));
    }

    @Test
    void stopsCleanlyEvenFromAnotherLauncher() throws Exception {
        start("a", "wait");
        waitFor(() -> log("a").contains("running"));
        assertThat(processes.state("a")).isEqualTo(Processes.State.RUNNING);

        assertThat(open().stop(List.of("a"), Duration.ofSeconds(10))).isEmpty();

        assertThat(log("a")).contains("closed");
        assertThat(processes.state("a")).isEqualTo(Processes.State.STOPPED);
    }

    @Test
    void stopsOnlyTheNamedProcess() throws Exception {
        start("a", "wait");
        start("b", "wait");
        waitFor(() -> log("a").contains("running") && log("b").contains("running"));

        processes.stop(List.of("a"), Duration.ofSeconds(10));

        assertThat(processes.state("b")).isEqualTo(Processes.State.RUNNING);
        assertThat(processes.names()).containsExactly("b");
    }

    @Test
    void tellsACrashFromAStop() throws Exception {
        start("a", "crash");

        waitFor(() -> processes.state("a") == Processes.State.CRASHED);

        start("a", "wait"); // a crashed process can be started again
        assertThat(processes.state("a")).isEqualTo(Processes.State.RUNNING);
    }

    @Test
    void waitsForWindowsToReleaseTheOldLog() throws Exception {
        Path log = Files.writeString(folder.resolve("logs/a.log"), "old");
        FileOutputStream lock = new FileOutputStream(log.toFile(), true); // can't be renamed while this is open
        Thread release = Thread.ofPlatform().start(() -> {
            try (lock) {
                Thread.sleep(500);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        start("a", "wait");

        release.join();
        assertThat(processes.state("a")).isEqualTo(Processes.State.RUNNING);
        assertThat(log("a.previous")).isEqualTo("old");
    }

    private void start(String name, String behavior) throws Exception {
        String classes = Path.of(Sample.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        processes.startJava(name, folder, Map.of(), List.of("-Xmx32m"), classes, Sample.class.getName(), List.of(behavior));
    }

    private String log(String name) throws Exception {
        return Files.readString(folder.resolve("logs/" + name + ".log"));
    }

    private static void waitFor(Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.call()) {
            assertThat(System.nanoTime()).as("timed out").isLessThan(deadline);
            Thread.sleep(50);
        }
    }
}
