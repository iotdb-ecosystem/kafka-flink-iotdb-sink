package org.iotdb.kafka.flink;

import com.sun.net.httpserver.HttpServer;
import org.apache.flink.configuration.Configuration;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class IotdbSinkTest {
    @Test
    public void createsSchemaOnceAndWritesEachEvent() throws Exception {
        List<String> statements = new CopyOnWriteArrayList<>();
        HttpServer server = server(statements);
        IotdbSink sink = sink(server);
        try {
            sink.open(new Configuration());
            EventRecord record = record();
            sink.invoke(record, null);
            sink.invoke(record, null);
            assertEquals(5, statements.size());
            assertEquals("CREATE DATABASE root.telemetry", statements.get(0));
            assertEquals(2, countContaining(statements, "CREATE TIMESERIES"));
            assertEquals(2, countContaining(statements, "INSERT INTO"));
        } finally {
            sink.close();
            server.stop(0);
        }
    }

    @Test
    public void rejectsMeasurementTypeChangesForAnExistingPath() throws Exception {
        List<String> statements = new CopyOnWriteArrayList<>();
        HttpServer server = server(statements);
        IotdbSink sink = sink(server);
        try {
            sink.open(new Configuration());
            sink.invoke(record(), null);
            EventRecord changed = record();
            changed.getMeasurements().get(0).setType("INT32");
            assertThrows(IllegalArgumentException.class, () -> sink.invoke(changed, null));
        } finally {
            sink.close();
            server.stop(0);
        }
    }

    private static IotdbSink sink(HttpServer server) {
        return new IotdbSink("http://127.0.0.1:" + server.getAddress().getPort(), "reader", "secret", 1000, 1000);
    }

    private static EventRecord record() {
        return new EventRecord("sink_telemetry_events", 1712725213155L,
                Collections.singletonMap("site", "west"), Arrays.asList(
                new Measurement("temperature", "DOUBLE", "21.5"),
                new Measurement("state", "BOOLEAN", "true")));
    }

    private static HttpServer server(List<String> statements) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/rest/v1/nonQuery", exchange -> {
            byte[] request = readAll(exchange.getRequestBody());
            String text = new String(request, StandardCharsets.UTF_8);
            int start = text.indexOf("\"sql\":\"") + 7;
            int end = text.indexOf('"', start);
            statements.add(text.substring(start, end));
            byte[] response = "{\"code\":200,\"message\":\"SUCCESS_STATUS\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        return server;
    }

    private static int countContaining(List<String> statements, String value) {
        int count = 0;
        for (String statement : statements) {
            if (statement.contains(value)) {
                count++;
            }
        }
        return count;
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
