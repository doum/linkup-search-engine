package newssearch.manager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** Asks the launcher, which knows how processes are started and which ones were stopped on purpose. */
public final class LauncherRespawner implements CrawlerRespawner {

    /** The launcher's answer when the crawler isn't supposed to run. */
    private static final int STOPPED = 3;
    private static final int LIMIT_SECONDS = 30;

    private final Path arguments;

    /** @param arguments a java argument file that runs the launcher's respawn command */
    public LauncherRespawner(Path arguments) {
        this.arguments = arguments;
    }

    @Override
    public Outcome respawn(String crawler) throws IOException, InterruptedException {
        Process launcher = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@" + arguments, crawler).redirectErrorStream(true).start();
        launcher.getOutputStream().close();
        if (!launcher.waitFor(LIMIT_SECONDS, TimeUnit.SECONDS)) {
            launcher.destroyForcibly();
            throw new IOException("The launcher did not answer in time");
        }
        // It prints a few lines at most, which fit in the pipe while waiting.
        String output = new String(launcher.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
        return switch (launcher.exitValue()) {
            case 0 -> Outcome.RESPAWNED;
            case STOPPED -> Outcome.STOPPED_ON_PURPOSE;
            default -> throw new IOException("The launcher failed: " + output);
        };
    }
}
