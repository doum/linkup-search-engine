package newssearch.launcher;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * Runs a program that stops cleanly when a file appears. Windows can only kill background processes,
 * not ask them to stop, and Kafka in particular restarts slowly after being killed.
 *
 * <p>Uses only the JDK, because it runs on Kafka's class path too.
 */
public final class Hosted {

    private Hosted() {}

    /**
     * {@code <stop file> java <main class> <args>} runs in this JVM; {@code <stop file> exe <path> <args>}
     * runs as a child process.
     */
    public static void main(String[] args) throws Exception {
        Path stopFile = Path.of(args[0]);
        switch (args[1]) {
            case "java" -> {
                exitWhenPresent(stopFile);
                // As with the java command, main doesn't have to be public.
                Method main = Class.forName(args[2]).getDeclaredMethod("main", String[].class);
                main.setAccessible(true);
                main.invoke(null, (Object) Arrays.copyOfRange(args, 3, args.length));
            }
            case "exe" -> {
                Process child = new ProcessBuilder(Arrays.copyOfRange(args, 2, args.length)).inheritIO().start();
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    child.descendants().forEach(ProcessHandle::destroyForcibly);
                    child.destroyForcibly();
                }));
                exitWhenPresent(stopFile);
                System.exit(child.waitFor());
            }
            default -> throw new IllegalArgumentException(args[1]);
        }
    }

    private static void exitWhenPresent(Path stopFile) {
        Thread.ofPlatform().daemon().name("stop-watch").start(() -> {
            while (!Files.exists(stopFile)) {
                try {
                    Thread.sleep(250);
                } catch (InterruptedException e) {
                    break;
                }
            }
            System.exit(0);
        });
    }
}
