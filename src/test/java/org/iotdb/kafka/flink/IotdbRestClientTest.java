package org.iotdb.kafka.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class IotdbRestClientTest {
    @Test
    public void postsAuthenticatedSqlAndReadsSuccessResponse() throws Exception {
        AtomicReference<String> authorization = new AtomicReference<>();
        AtomicReference<String> statement = new AtomicReference<>();
        HttpServer server = server(200, "{\"code\":200,\"message\":\"SUCCESS_STATUS\"}", authorization, statement);
        try {
            IotdbRestClient client = client(server);
            client.execute("CREATE DATABASE root.telemetry");
            assertEquals("Basic " + Base64.getEncoder().encodeToString(
                    "reader:secret".getBytes(StandardCharsets.UTF_8)), authorization.get());
            assertEquals("CREATE DATABASE root.telemetry", statement.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void rejectsUnexpectedApplicationCodes() throws Exception {
        HttpServer server = server(200, "{\"code\":305,\"message\":\"request rejected\"}",
                new AtomicReference<>(), new AtomicReference<>());
        try {
            IOException failure = assertThrows(IOException.class, () -> client(server).execute("SELECT 1"));
            assertEquals(true, failure.getMessage().contains("305"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void validatesEndpointAndCredentials() {
        assertThrows(IllegalArgumentException.class,
                () -> new IotdbRestClient("file:///tmp/data", "reader", "secret", 1000, 1000));
        assertThrows(IllegalArgumentException.class,
                () -> new IotdbRestClient("http://127.0.0.1:18080", "reader", "", 1000, 1000));
    }

    private static IotdbRestClient client(HttpServer server) {
        return new IotdbRestClient("http://127.0.0.1:" + server.getAddress().getPort(),
                "reader", "secret", 1000, 1000);
    }

    private static HttpServer server(int status, String response, AtomicReference<String> authorization,
                                     AtomicReference<String> statement) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/rest/v1/nonQuery", exchange -> {
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            byte[] body = readAll(exchange.getRequestBody());
            JsonNode json = new ObjectMapper().readTree(body);
            statement.set(json.get("sql").asText());
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        return server;
    }

    private static byte[] readAll(InputStream input) throws IOException {
        try (InputStream source = input; ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[1024];
            int count;
            while ((count = source.read(buffer)) != -1) {
                output.write(buffer, 0, count);
            }
            return output.toByteArray();
        }
    }
}
