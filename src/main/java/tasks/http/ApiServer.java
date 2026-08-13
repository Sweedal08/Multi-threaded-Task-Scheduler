package tasks.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import tasks.DeadLetterQueue;
import tasks.Scheduler;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * Lightweight HTTP API + static dashboard hosting using only the JDK
 * {@code com.sun.net.httpserver} facility -- no framework.
 *
 *   GET  /api/stats          scheduler snapshot (JSON)
 *   GET  /api/dlq            list dead-lettered jobs
 *   POST /api/dlq/replay     re-submit every dead-lettered job
 *   GET  /api/events         Server-Sent Events stream of live stats
 *   GET  /api/health         liveness probe
 *   GET  /                   static dashboard from dashboard/dist
 *
 * <p>Monitor-only: jobs are submitted by your own program via the
 * {@link Scheduler} API, not through this HTTP endpoint.</p>
 */
public final class ApiServer implements AutoCloseable {

    private final Scheduler scheduler;
    private final HttpServer server;
    private final Path dashboardDist;
    private final ExecutorService executor;

    public ApiServer(Scheduler scheduler, int port) throws IOException {
        this(scheduler, port, Path.of("dashboard", "dist"));
    }

    public ApiServer(Scheduler scheduler, int port, Path dashboardDist) throws IOException {
        this.scheduler = scheduler;
        this.dashboardDist = dashboardDist;
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "http-worker");
            t.setDaemon(true);
            return t;
        });
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(executor);
        register();
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }

    private void register() {
        server.createContext("/api/health", this::health);
        server.createContext("/api/stats", this::stats);
        server.createContext("/api/dlq/replay", this::replayDlq);
        server.createContext("/api/dlq", this::dlqList);
        server.createContext("/api/events", this::events);
        server.createContext("/", this::staticFiles);
    }

    // ---------- handlers ----------

    private void health(HttpExchange ex) throws IOException {
        sendJson(ex, 200, Map.of("status", "ok", "port", port(), "workers", scheduler.workerCount()));
    }

    private void stats(HttpExchange ex) throws IOException {
        sendJson(ex, 200, scheduler.stats().toMap());
    }

    private void dlqList(HttpExchange ex) throws IOException {
        List<Map<String, Object>> out = new ArrayList<>();
        for (DeadLetterQueue.Entry e : scheduler.deadLetters().list()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("taskId", e.taskId);
            m.put("name", e.job.name());
            m.put("error", e.result.errorMessage());
            m.put("attempts", e.result.attempts());
            out.add(m);
        }
        sendJson(ex, 200, Map.of("count", out.size(), "entries", out));
    }

    private void replayDlq(HttpExchange ex) throws IOException {
        int n = scheduler.replayDlq();
        sendJson(ex, 200, Map.of("replayed", n));
    }

    private void events(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control", "no-cache");
        ex.getResponseHeaders().set("Connection", "keep-alive");
        ex.sendResponseHeaders(200, 0);

        OutputStream out = ex.getResponseBody();
        Consumer<Scheduler.Stats> listener = s -> {
            try {
                out.write(("data: " + Json.stringify(s.toMap()) + "\n\n").getBytes(StandardCharsets.UTF_8));
                out.flush();
            } catch (IOException ignored) {
                // client disconnected
            }
        };
        scheduler.subscribe(listener);
        try {
            Thread.sleep(Long.MAX_VALUE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            scheduler.unsubscribe(listener);
        }
    }

    private void staticFiles(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if (path != null && path.startsWith("/api/")) {
            sendJson(ex, 404, Map.of("error", "unknown endpoint: " + path));
            return;
        }
        if (path == null || path.equals("/")) path = "/index.html";
        Path file = dashboardDist.resolve(path.startsWith("/") ? path.substring(1) : path).normalize();
        if (!file.startsWith(dashboardDist)) {
            send(ex, 403, "text/plain", "forbidden".getBytes(StandardCharsets.UTF_8));
            return;
        }
        if (!Files.isRegularFile(file)) {
            file = dashboardDist.resolve("index.html");
        }
        if (!Files.isRegularFile(file)) {
            send(ex, 404, "text/plain", "no dashboard built".getBytes(StandardCharsets.UTF_8));
            return;
        }
        String ctype = ctypeFor(file.getFileName().toString());
        send(ex, 200, ctype, Files.readAllBytes(file));
    }

    private static String ctypeFor(String name) {
        if (name.endsWith(".html")) return "text/html; charset=utf-8";
        if (name.endsWith(".js")) return "application/javascript; charset=utf-8";
        if (name.endsWith(".css")) return "text/css; charset=utf-8";
        if (name.endsWith(".json")) return "application/json; charset=utf-8";
        if (name.endsWith(".svg")) return "image/svg+xml";
        if (name.endsWith(".png")) return "image/png";
        if (name.endsWith(".woff2")) return "font/woff2";
        return "application/octet-stream";
    }

    // ---------- helpers ----------

    private static void sendJson(HttpExchange ex, int code, Object payload) throws IOException {
        byte[] body = Json.stringify(payload).getBytes(StandardCharsets.UTF_8);
        send(ex, code, "application/json; charset=utf-8", body);
    }

    private static void send(HttpExchange ex, int code, String ctype, byte[] body) throws IOException {
        ex.getResponseHeaders().set("Content-Type", ctype);
        ex.sendResponseHeaders(code, body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }
}