package org.iotdb.kafka.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class IotdbTableSinkTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    public void createsTableSchemaOnceAndPostsTablets() throws Exception {
        List<String> paths = new ArrayList<>();
        List<JsonNode> requests = new ArrayList<>();
        HttpServer server = server(paths, requests);
        IotdbTableSink sink = new IotdbTableSink("http://127.0.0.1:" + server.getAddress().getPort(),
                "reader", "secret", 1000, 1000);
        try {
            sink.open(new Configuration());
            sink.invoke(record(), null);
            sink.invoke(record(), null);

            assertEquals(Arrays.asList("/rest/table/v1/nonQuery", "/rest/table/v1/nonQuery",
                    "/rest/table/v1/insertTablet", "/rest/table/v1/insertTablet"), paths);
            assertEquals("CREATE DATABASE IF NOT EXISTS \"telemetry\"", requests.get(0).get("sql").asText());
            assertEquals("telemetry", requests.get(1).get("database").asText());
            assertEquals("CREATE TABLE IF NOT EXISTS \"events\" (\"area\" STRING TAG, \"block\" STRING TAG, "
                    + "\"label\" STRING FIELD, \"value_x002E_temp\" DOUBLE FIELD)", requests.get(1).get("sql").asText());
            assertEquals("events", requests.get(2).get("table").asText());
            assertEquals("[\"area\",\"block\",\"label\",\"value_x002E_temp\"]",
                    requests.get(2).get("column_names").toString());
            assertEquals("[[\"shanghai\",\"D\",\"line'1\",12.5]]", requests.get(2).get("values").toString());
        } finally {
            sink.close();
            server.stop(0);
        }
    }

    private static EventRecord record() {
        Map<String, String> dimensions = new LinkedHashMap<>();
        dimensions.put("block", "D");
        dimensions.put("area", "shanghai");
        return new EventRecord("sink_telemetry_events", 1712725213155L, dimensions, Arrays.asList(
                new Measurement("value.temp", "DOUBLE", "12.50"),
                new Measurement("label", "TEXT", "line'1")));
    }

    private static HttpServer server(List<String> paths, List<JsonNode> requests) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            paths.add(exchange.getRequestURI().getPath());
            requests.add(JSON.readTree(exchange.getRequestBody()));
            byte[] response = "{\"code\":200,\"message\":\"SUCCESS_STATUS\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        return server;
    }
}
