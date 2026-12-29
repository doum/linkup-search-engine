package newssearch.launcher;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

/**
 * {@code start <component|all> <crawlers>}, {@code stop <component|all>}, {@code status}, or
 * {@code respawn <crawler>}, which the manager uses. That exits with 3 if the crawler was stopped on purpose.
 */
public final class Main {

    private Main() {}

    public static void main(String[] args) throws Exception {
        try {
            var stack = new Stack(Path.of("").toAbsolutePath());
            switch (args[0]) {
                case "start" -> stack.start(components(args[1]), crawlers(args[2]));
                case "stop" -> stack.stop(components(args[1]));
                case "status" -> stack.status();
                case "respawn" -> System.exit(stack.respawn(args[1]) ? 0 : 3);
                default -> throw new IllegalArgumentException("Unknown command: " + args[0]);
            }
        } catch (IllegalStateException | IllegalArgumentException e) {
            System.err.println("ERROR: " + e.getMessage());
            System.exit(1);
        }
    }

    private static List<String> components(String name) {
        var all = Stream.concat(Stack.INFRASTRUCTURE.stream(), Stack.SERVICES.stream()).toList();
        if (name.equals("all")) {
            return all;
        }
        if (!all.contains(name)) {
            throw new IllegalArgumentException("Unknown component: " + name);
        }
        return List.of(name);
    }

    private static int crawlers(String value) {
        if (!value.matches("[1-9]")) {
            throw new IllegalArgumentException("crawlers must be from 1 to 9");
        }
        return Integer.parseInt(value);
    }
}
