package newssearch.launcher;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import newssearch.common.Topic;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Uuid;

/** Starts, checks and stops the components of the local stack, together or one by one. */
final class Stack {

    static final List<String> INFRASTRUCTURE = List.of("kafka", "prometheus", "grafana");
    static final List<String> SERVICES = List.of("manager", "crawler", "indexer", "search");

    private static final String KAFKA = "localhost:9092";
    private static final Duration START_LIMIT = Duration.ofMinutes(3);
    private static final Duration STOP_LIMIT = Duration.ofSeconds(20);
    private static final int FIRST_CRAWLER_PORT = 8101;

    /** One JVM. @param apiPort 0 if it has no API
     *  @param jvmOptions its own heap limit and garbage collector */
    private record Service(String name, String module, int opsPort, int apiPort, List<String> jvmOptions) {}

    private final Path root;
    private final Path runtime;
    private final Path targets;
    private final Processes processes;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    Stack(Path root) throws IOException {
        this.root = root;
        this.runtime = root.resolve("runtime");
        this.targets = Files.createDirectories(runtime.resolve("run/targets"));
        this.processes = new Processes(runtime.resolve("run"), runtime.resolve("logs"));
    }

    /** Low pauses (G1) where a user is waiting; the small serial collector elsewhere. The index files
     *  are read through the operating system's cache, not the heap, so heaps can stay modest. */
    private static Service service(String name) {
        return switch (name) {
            case "manager" -> new Service(name, name, 8091, 8081, List.of("-Xmx256m", "-XX:+UseSerialGC",
                    "--enable-native-access=ALL-UNNAMED")); // for SQLite
            case "indexer" -> new Service(name, name, 8093, 0, List.of("-Xmx512m", "-XX:+UseSerialGC"));
            case "search" -> new Service(name, name, 8092, 8080, List.of("-Xmx512m", "-XX:+UseG1GC"));
            default -> {
                int number = Integer.parseInt(name.substring("crawler-".length()));
                yield new Service(name, "crawler", FIRST_CRAWLER_PORT + number - 1, 0,
                        List.of("-Xmx384m", "-XX:+UseSerialGC"));
            }
        };
    }

    // ---------- commands ----------

    /** Starts what isn't running yet. {@code crawlers} is how many crawlers there should be at least. */
    void start(List<String> components, int crawlers) throws Exception {
        for (String name : INFRASTRUCTURE) {
            if (components.contains(name) && needsStart(name, ports(name))) {
                switch (name) {
                    case "kafka" -> startKafka();
                    case "prometheus" -> startPrometheus();
                    default -> startGrafana();
                }
            }
        }
        if (components.contains("kafka")) {
            waitUntilReady("kafka");
            createTopics();
        }

        var services = new ArrayList<Service>();
        for (String component : SERVICES) {
            if (components.contains(component)) {
                for (int i = 1; i <= (component.equals("crawler") ? crawlers : 1); i++) {
                    services.add(service(component.equals("crawler") ? "crawler-" + i : component));
                }
            }
        }
        for (Service service : services) {
            if (needsStart(service.name(), ports(service.name()))) {
                startService(service);
            }
        }
        for (Service service : services) {
            waitUntilReady(service.name());
        }
        for (String name : List.of("prometheus", "grafana")) {
            if (components.contains(name)) {
                waitUntilReady(name);
            }
        }
    }

    /**
     * Replaces a crawler that crashed or hangs, without waiting until it is ready.
     *
     * @return false if it isn't supposed to run
     */
    boolean respawn(String name) throws Exception {
        if (!name.matches("crawler-[1-9]") || processes.state(name) == Processes.State.STOPPED) {
            return false;
        }
        // No clean stop: it had its chance while the manager was waiting for its heartbeats.
        processes.stop(List.of(name), Duration.ofSeconds(2));
        // The manager that asked for this passes on its own environment.
        run(service(name), System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", KAFKA));
        System.out.println("  " + name + " was started again");
        return true;
    }

    /** Services stop before the infrastructure, so they can still reach Kafka while closing. */
    void stop(List<String> components) throws Exception {
        var names = processes.names().stream().filter(name -> components.contains(component(name))).toList();
        if (names.isEmpty()) {
            System.out.println("  nothing to stop");
            return;
        }
        for (boolean infrastructure : new boolean[] {false, true}) {
            var group = names.stream().filter(name -> INFRASTRUCTURE.contains(name) == infrastructure).toList();
            var killed = processes.stop(group, STOP_LIMIT);
            for (String name : group) {
                // Removed so that Prometheus doesn't report an intended stop as an outage.
                Files.deleteIfExists(targetFile(name));
                System.out.println("  " + name + (killed.contains(name) ? " did not stop in time and was killed" : " stopped"));
            }
        }
    }

    void status() throws Exception {
        var names = new ArrayList<>(INFRASTRUCTURE);
        names.addAll(List.of("manager", "crawler-1", "indexer", "search"));
        processes.names().stream().filter(name -> !names.contains(name)).forEach(names::add);
        for (String name : names) {
            String state = switch (processes.state(name)) {
                case STOPPED -> "stopped";
                case CRASHED -> "CRASHED, see runtime/logs/" + name + ".log";
                case RUNNING -> switch (health(name)) {
                    case UP -> "up          " + address(name);
                    case DEGRADED -> "UNHEALTHY   see " + healthUri(name);
                    case NONE -> "NOT ANSWERING, see runtime/logs/" + name + ".log";
                };
            };
            System.out.printf("  %-11s %s%n", name, state);
        }
    }

    private static String component(String name) {
        return name.startsWith("crawler-") ? "crawler" : name;
    }

    private static String address(String name) {
        return switch (name) {
            case "kafka" -> KAFKA;
            case "prometheus" -> "http://localhost:9090";
            case "grafana" -> "http://localhost:3000";
            case "search" -> "http://localhost:8080/api/v1/search?q=news";
            case "manager" -> "http://localhost:8081/api/v1/jobs (this machine only)";
            default -> healthUri(name);
        };
    }

    // ---------- starting ----------

    private boolean needsStart(String name, List<Integer> ports) throws IOException {
        if (processes.state(name) == Processes.State.RUNNING) {
            System.out.println("  " + name + " is already running");
            return false;
        }
        for (int port : ports) {
            try (var socket = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
                socket.getLocalPort();
            } catch (IOException e) {
                throw new IllegalStateException(name + " needs port " + port + ", which another program is using", e);
            }
        }
        return true;
    }

    private static List<Integer> ports(String name) {
        return switch (name) {
            case "kafka" -> List.of(9092, 9093);
            case "prometheus" -> List.of(9090);
            case "grafana" -> List.of(3000);
            default -> {
                var service = service(name);
                yield service.apiPort() == 0 ? List.of(service.opsPort()) : List.of(service.opsPort(), service.apiPort());
            }
        };
    }

    private void startService(Service service) throws IOException {
        // Runs from a copy: Windows locks jars in use, which would make the next build fail.
        Path app = runtime.resolve("apps/" + service.name());
        replaceFolder(root.resolve(service.module() + "/build/install/" + service.module() + "/lib"), app);
        run(service, KAFKA);
    }

    private void run(Service service, String kafka) throws IOException {
        Files.writeString(targetFile(service.name()),
                "[{\"targets\":[\"127.0.0.1:%d\"],\"labels\":{\"instance\":\"%s\"}}]%n"
                        .formatted(service.opsPort(), service.name()));
        var env = new HashMap<>(Map.of("OPS_PORT", "" + service.opsPort(), "API_PORT", "" + service.apiPort(),
                "KAFKA_BOOTSTRAP_SERVERS", kafka));
        if (service.name().equals("manager")) {
            env.put("RESPAWN_ARGUMENTS", respawnArguments().toString());
        } else if (service.module().equals("crawler")) {
            env.put("CRAWLER_NAME", service.name());
        }
        processes.startJava(service.name(), root, env,
                service.jvmOptions(), runtime.resolve("apps/" + service.name()) + "/*", "newssearch." + service.module() + ".Main", List.of());
    }

    /** Lets the manager run this launcher with "java @file crawler-1", because it can't start processes itself. */
    Path respawnArguments() throws IOException {
        Path file = runtime.resolve("run/respawn.args");
        Files.writeString(file, "-Xmx64m -XX:+UseSerialGC -cp \"%s\" %s respawn%n".formatted(
                System.getProperty("java.class.path").replace("\\", "\\\\"), Main.class.getName()));
        return file;
    }

    private static void replaceFolder(Path from, Path to) throws IOException {
        Files.createDirectories(to);
        try (var old = Files.list(to)) {
            for (Path file : old.toList()) {
                Files.delete(file);
            }
        }
        try (var files = Files.list(from)) {
            for (Path file : files.toList()) {
                Files.copy(file, to.resolve(file.getFileName()));
            }
        }
    }

    private Path targetFile(String name) {
        return targets.resolve(name + ".json");
    }

    private void startKafka() throws Exception {
        Path home = binary("kafka_");
        Path data = runtime.resolve("data/kafka");
        Path config = runtime.resolve("run/kafka.properties");
        Files.writeString(config, Files.readString(root.resolve("config/kafka/server.properties"))
                .replace("${dataDir}", data.toString().replace('\\', '/')));
        var options = List.of("-Xmx512m", "-XX:+UseSerialGC", "-Dkafka.logs.dir=" + runtime.resolve("logs/kafka"),
                "-Dlog4j2.configurationFile=" + home.resolve("config/log4j2.yaml").toUri());
        // Started directly: Kafka's .bat files can exceed the Windows command length limit.
        String libs = home.resolve("libs") + "/*";
        if (!Files.exists(data.resolve("meta.properties"))) {
            var command = new ArrayList<>(List.of(Processes.java()));
            command.addAll(options);
            command.addAll(List.of("-cp", libs, "kafka.tools.StorageTool", "format", "--standalone",
                    "-t", Uuid.randomUuid().toString(), "-c", config.toString()));
            Process format = new ProcessBuilder(command).redirectErrorStream(true)
                    .redirectOutput(runtime.resolve("logs/kafka-format.log").toFile()).start();
            if (!format.waitFor(60, TimeUnit.SECONDS) || format.exitValue() != 0) {
                format.destroyForcibly();
                throw new IllegalStateException("Could not prepare Kafka storage, see runtime/logs/kafka-format.log");
            }
        }
        processes.startJava("kafka", root, Map.of(), options, libs, "kafka.Kafka", List.of(config.toString()));
    }

    private static Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", KAFKA,
                "request.timeout.ms", 2000, "default.api.timeout.ms", 10000));
    }

    private void createTopics() throws Exception {
        try (var admin = admin()) {
            var existing = admin.listTopics().names().get();
            // No retention settings here: see the warning in config/kafka/server.properties.
            var missing = Topic.ALL.stream()
                    .flatMap(topic -> Stream.of(new NewTopic(topic.name(), topic.partitions(), (short) 1),
                            new NewTopic(topic.deadLetterName(), 1, (short) 1)))
                    .filter(topic -> !existing.contains(topic.name()))
                    .toList();
            admin.createTopics(missing).all().get();
        }
    }

    private void startPrometheus() throws IOException {
        processes.startExe("prometheus", root, Map.of(), List.of(
                binary("prometheus-").resolve("prometheus.exe").toString(),
                "--web.listen-address=127.0.0.1:9090",
                "--config.file=" + root.resolve("config/prometheus/prometheus.yml"),
                "--storage.tsdb.path=" + runtime.resolve("data/prometheus")));
    }

    private void startGrafana() throws IOException {
        Path home = binary("grafana-");
        processes.startExe("grafana", home, Map.of(
                "GF_PATHS_DATA", Files.createDirectories(runtime.resolve("data/grafana")).toString(),
                "GF_PATHS_LOGS", runtime.resolve("logs/grafana").toString(),
                "GF_PATHS_PROVISIONING", root.resolve("config/grafana/provisioning").toString(),
                "DASHBOARDS_FOLDER", root.resolve("config/grafana/dashboards").toString()),
                List.of(home.resolve("bin/grafana.exe").toString(), "server", "--homepath", home.toString(),
                        "--config", root.resolve("config/grafana/grafana.ini").toString()));
    }

    private Path binary(String prefix) throws IOException {
        try (var folders = Files.list(runtime.resolve("bin"))) {
            return folders.filter(f -> f.getFileName().toString().startsWith(prefix)).max(Path::compareTo)
                    .orElseThrow(() -> new IllegalStateException(prefix + "* is not installed, run: gradlew setup"));
        }
    }

    // ---------- health ----------

    /** DEGRADED: it answers, but reports that something it needs is missing. */
    private enum Health { UP, DEGRADED, NONE }

    private Health health(String name) throws InterruptedException {
        if (name.equals("kafka")) {
            return kafkaAnswers() ? Health.UP : Health.NONE;
        }
        var request = HttpRequest.newBuilder(URI.create(healthUri(name))).timeout(Duration.ofSeconds(3)).build();
        try {
            int status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            return status == 200 ? Health.UP : Health.DEGRADED;
        } catch (IOException e) {
            return Health.NONE;
        }
    }

    private static String healthUri(String name) {
        return switch (name) {
            case "prometheus" -> "http://127.0.0.1:9090/-/ready";
            case "grafana" -> "http://127.0.0.1:3000/api/health";
            default -> "http://127.0.0.1:" + service(name).opsPort() + "/health";
        };
    }

    private static boolean kafkaAnswers() throws InterruptedException {
        // A plain connection first: the Kafka client logs noisily while nothing is listening.
        try (var socket = new Socket("localhost", 9092); var admin = admin()) {
            return socket.isConnected() && !admin.describeCluster().nodes().get().isEmpty();
        } catch (IOException | java.util.concurrent.ExecutionException e) {
            return false;
        }
    }

    private void waitUntilReady(String name) throws Exception {
        boolean needsKafka = !INFRASTRUCTURE.contains(name) && !name.equals("search");
        boolean kafkaMissing = needsKafka && processes.state("kafka") != Processes.State.RUNNING;
        long deadline = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (processes.state(name) != Processes.State.RUNNING) {
                throw new IllegalStateException(name + " stopped while starting, see runtime/logs/" + name + ".log");
            }
            Health health = health(name);
            if (health == Health.UP) {
                System.out.println("  " + name + " is ready: " + address(name));
                return;
            }
            if (health == Health.DEGRADED && kafkaMissing) {
                System.out.println("  " + name + " is running, but needs Kafka: gradlew startKafka");
                return;
            }
            Thread.sleep(250);
        }
        throw new IllegalStateException(name + " was not ready in time, see runtime/logs/" + name + ".log");
    }
}
