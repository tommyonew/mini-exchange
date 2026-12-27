package dev.miniexchange.proof.drill;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** The other side of the client. It gives the planned answers one after the other, and then repeats the last one. */
final class FakeService implements AutoCloseable {

    /** Every request that arrived, for example "POST /api/v1/orders {...}". */
    final List<String> requests = new CopyOnWriteArrayList<>();

    private final ExecutorService threads = Executors.newCachedThreadPool();
    private final HttpServer server;

    FakeService(HttpHandler... answers) throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        AtomicInteger next = new AtomicInteger();
        server.createContext("/", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            requests.add("%s %s %s".formatted(exchange.getRequestMethod(), exchange.getRequestURI(), body).trim());
            answers[Math.min(next.getAndIncrement(), answers.length - 1)].handle(exchange);
        });
        server.setExecutor(threads);
        server.start();
    }

    URI address() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    static HttpHandler answer(int status, String body) {
        return exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        };
    }

    /** A client that follows it sends a second request, and nobody sees the first reply. */
    static HttpHandler redirect(int status) {
        return exchange -> {
            exchange.getResponseHeaders().add("Location", "/api/v1/orders");
            answer(status, "").handle(exchange);
        };
    }

    /** Reads the request and closes the connection. */
    static HttpHandler noReply() {
        return HttpExchange::close;
    }

    /** Closes the connection after the status and the first half of the body. */
    static HttpHandler cutReply(int status, String body) {
        return exchange -> {
            sendHalf(exchange, status, body);
            exchange.close();
        };
    }

    /** Sends the status and the first half of the body, and then nothing until the end of the test. */
    static HttpHandler halfReply(int status, String body) {
        return exchange -> {
            sendHalf(exchange, status, body);
            waitUntilClosed();
        };
    }

    /** Keeps the connection open and never answers. */
    static HttpHandler silence() {
        return exchange -> waitUntilClosed();
    }

    @Override
    public void close() {
        server.stop(0);
        threads.shutdownNow();
    }

    private static void sendHalf(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes, 0, bytes.length / 2);
        exchange.getResponseBody().flush();
    }

    /** The end of the test interrupts the thread. */
    private static void waitUntilClosed() {
        try {
            new CountDownLatch(1).await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
