package newssearch.manager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import newssearch.common.ApiServer;
import newssearch.manager.CrawlAdmin.AlreadyRunningException;
import newssearch.manager.CrawlAdmin.Job;
import newssearch.manager.CrawlAdmin.JobState;
import newssearch.manager.CrawlAdmin.Mode;
import newssearch.manager.CrawlAdmin.NoFeedsException;
import newssearch.manager.CrawlAdmin.Source;
import newssearch.manager.CrawlAdmin.UnknownSourceException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The HTTP API on its own: no scheduler or database, only a mocked {@link CrawlAdmin}. */
class ManagerApiTest {

    private static final Job JOB = new Job("j1", "bbc", Mode.INITIAL, JobState.RUNNING,
            Instant.parse("2026-12-29T10:00:00Z"), null, 3, 1, 0, null);

    private final CrawlAdmin admin = mock(CrawlAdmin.class);
    private final ApiServer server = new ApiServer(ApiServer.LOCALHOST, 0, new ManagerApi(admin)::register);
    private final HttpClient client = HttpClient.newHttpClient();

    @AfterEach
    void stop() {
        client.close();
        server.close();
    }

    @Test
    void listsSources() throws Exception {
        when(admin.sources()).thenReturn(List.of(new Source("bbc", "BBC", true, Instant.parse("2026-12-29T10:15:00Z"))));

        assertThat(send("GET", "/sources").body()).isEqualTo(
                "{\"sources\":[{\"id\":\"bbc\",\"name\":\"BBC\",\"enabled\":true,\"next_run_at\":\"2026-12-29T10:15:00Z\"}]}");
    }

    @Test
    void enablesAndDisablesSources() throws Exception {
        assertThat(send("POST", "/sources/bbc/disable").statusCode()).isEqualTo(204);
        verify(admin).setEnabled("bbc", false);
        assertThat(send("POST", "/sources/bbc/enable").statusCode()).isEqualTo(204);
        verify(admin).setEnabled("bbc", true);
    }

    @Test
    void startsJobs() throws Exception {
        when(admin.startJob("bbc", Mode.INITIAL)).thenReturn(JOB);

        var response = send("POST", "/sources/bbc/jobs?mode=initial");

        assertThat(response.statusCode()).isEqualTo(202);
        assertThat(response.body()).contains("\"id\":\"j1\"", "\"state\":\"RUNNING\"", "\"finished_at\":null");
    }

    @Test
    void reportsWhyAJobCannotStart() throws Exception {
        when(admin.startJob("nope", Mode.INCREMENTAL)).thenThrow(new UnknownSourceException());
        when(admin.startJob("bbc", Mode.INCREMENTAL)).thenThrow(new AlreadyRunningException());
        when(admin.startJob("bbc", Mode.INITIAL)).thenThrow(new NoFeedsException());

        assertThat(send("POST", "/sources/nope/jobs").statusCode()).isEqualTo(404);
        assertThat(send("POST", "/sources/bbc/jobs").statusCode()).isEqualTo(409);
        assertThat(send("POST", "/sources/bbc/jobs?mode=initial").statusCode()).isEqualTo(409);
        assertThat(send("POST", "/sources/bbc/jobs?mode=x").statusCode()).isEqualTo(400);
    }

    @Test
    void listsAndShowsJobs() throws Exception {
        when(admin.jobs("bbc", 5)).thenReturn(List.of(JOB));
        when(admin.job("j1")).thenReturn(Optional.of(JOB));
        when(admin.job("j2")).thenReturn(Optional.empty());

        assertThat(send("GET", "/jobs?source=bbc&limit=5").body()).contains("\"urls_fetched\":3");
        assertThat(send("GET", "/jobs/j1").statusCode()).isEqualTo(200);
        assertThat(send("GET", "/jobs/j2").statusCode()).isEqualTo(404);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "201", "x", ""})
    void rejectsInvalidLimits(String limit) throws Exception {
        assertThat(send("GET", "/jobs?limit=" + limit).statusCode()).isEqualTo(400);
        verifyNoInteractions(admin);
    }

    @Test
    void refusesRequestsFromWebPages() throws Exception {
        var request = HttpRequest.newBuilder(uri("/sources/bbc/disable"))
                .header("Origin", "https://evil.example").POST(HttpRequest.BodyPublishers.noBody()).build();

        assertThat(client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(403);
        assertThat(statusForHost("evil.example:" + server.port())).contains(" 403 ");
        verifyNoInteractions(admin);
        assertThat(statusForHost("localhost:" + server.port())).contains(" 200 ");
    }

    /** The JDK client doesn't allow a custom Host header, so write the request by hand. */
    private String statusForHost(String host) throws Exception {
        try (var socket = new Socket("127.0.0.1", server.port())) {
            socket.getOutputStream().write(("GET /api/v1/sources HTTP/1.1\r\nHost: " + host
                    + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII)).readLine();
        }
    }

    private HttpResponse<String> send(String method, String path) throws Exception {
        var request = HttpRequest.newBuilder(uri(path)).method(method, HttpRequest.BodyPublishers.noBody()).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + server.port() + "/api/v1" + path);
    }
}
