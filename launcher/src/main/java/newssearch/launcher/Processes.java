package newssearch.launcher;

import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URISyntaxException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Background processes known by name. They outlive the launcher, which finds them again by their .pid files. */
final class Processes {

    enum State { STOPPED, RUNNING, CRASHED }

    private static final Duration RELEASE_LIMIT = Duration.ofSeconds(5);

    private final Path run;
    private final Path logs;

    Processes(Path run, Path logs) throws IOException {
        this.run = Files.createDirectories(run);
        this.logs = Files.createDirectories(logs);
    }

    State state(String name) throws IOException {
        if (!Files.exists(pidFile(name))) {
            return State.STOPPED;
        }
        return find(name).isPresent() ? State.RUNNING : State.CRASHED;
    }

    /** Every name that was started and not stopped since, whether it still runs or has crashed. */
    List<String> names() throws IOException {
        try (var files = Files.list(run)) {
            return files.map(f -> f.getFileName().toString()).filter(f -> f.endsWith(".pid"))
                    .map(f -> f.substring(0, f.length() - 4)).sorted().toList();
        }
    }

    /** Runs a main class in its own JVM. */
    void startJava(String name, Path folder, Map<String, String> env, List<String> jvmOptions, String classpath,
            String mainClass, List<String> args) throws IOException {
        var program = new ArrayList<>(List.of("java", mainClass));
        program.addAll(args);
        start(name, folder, env, jvmOptions, ownClasses() + File.pathSeparator + classpath, program);
    }

    void startExe(String name, Path folder, Map<String, String> env, List<String> command) throws IOException {
        var program = new ArrayList<>(List.of("exe"));
        program.addAll(command);
        start(name, folder, env, List.of("-Xmx32m", "-XX:+UseSerialGC"), ownClasses(), program);
    }

    private void start(String name, Path folder, Map<String, String> env, List<String> jvmOptions, String classpath,
            List<String> program) throws IOException {
        Files.deleteIfExists(stopFile(name));
        var command = new ArrayList<>(List.of(java(), "-XX:+ExitOnOutOfMemoryError", "--enable-native-access=ALL-UNNAMED"));
        command.addAll(jvmOptions);
        command.addAll(List.of("-cp", classpath, Hosted.class.getName(), stopFile(name).toString()));
        command.addAll(program);

        Path log = logs.resolve(name + ".log");
        if (Files.exists(log)) {
            moveWhenReleased(log, logs.resolve(name + ".previous.log"));
        }
        var builder = new ProcessBuilder(command).directory(folder.toFile())
                .redirectInput(new File("NUL")) // no pipe to the launcher, which exits before the process does
                .redirectErrorStream(true).redirectOutput(log.toFile());
        builder.environment().putAll(env);
        Files.writeString(pidFile(name), identity(builder.start().toHandle()));
    }

    /** Windows can keep a file locked for a moment after the process that wrote it has ended. */
    private static void moveWhenReleased(Path from, Path to) throws IOException {
        long deadline = System.nanoTime() + RELEASE_LIMIT.toNanos();
        while (true) {
            try {
                Files.move(from, to, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (FileSystemException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException();
            }
        }
    }

    /** Asks all of them to stop at once, and kills those still running after the limit. Returns the killed ones. */
    List<String> stop(List<String> names, Duration limit) throws IOException, InterruptedException {
        for (String name : names) {
            if (find(name).isPresent()) {
                Files.writeString(stopFile(name), "");
            }
        }
        var killed = new ArrayList<String>();
        long deadline = System.nanoTime() + limit.toNanos();
        for (String name : names) {
            var process = find(name);
            if (process.isPresent() && !exits(process.get(), deadline - System.nanoTime())) {
                process.get().descendants().forEach(ProcessHandle::destroyForcibly);
                process.get().destroyForcibly();
                exits(process.get(), Duration.ofSeconds(5).toNanos());
                killed.add(name);
            }
            Files.deleteIfExists(pidFile(name));
            Files.deleteIfExists(stopFile(name));
        }
        return killed;
    }

    private static boolean exits(ProcessHandle process, long nanos) throws InterruptedException {
        try {
            process.onExit().get(Math.max(nanos, 0), TimeUnit.NANOSECONDS);
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The start time is compared too, because Windows reuses process IDs. */
    private Optional<ProcessHandle> find(String name) throws IOException {
        if (!Files.exists(pidFile(name))) {
            return Optional.empty();
        }
        String saved = Files.readString(pidFile(name));
        return ProcessHandle.of(Long.parseLong(saved.split(" ")[0]))
                .filter(process -> process.isAlive() && identity(process).equals(saved));
    }

    private static String identity(ProcessHandle process) {
        return process.pid() + " " + process.info().startInstant().map(Object::toString).orElse("?");
    }

    private Path pidFile(String name) {
        return run.resolve(name + ".pid");
    }

    private Path stopFile(String name) {
        return run.resolve(name + ".stop");
    }

    static String java() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    private static String ownClasses() {
        try {
            return Path.of(Hosted.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
