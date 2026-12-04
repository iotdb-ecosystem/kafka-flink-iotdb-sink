package org.iotdb.kafka.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;

final class IotdbTableRestClient {
    private static final int MAX_RESPONSE_BYTES = 1024 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final String baseUrl;
    private final String authorization;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    IotdbTableRestClient(String baseUrl, String username, String password,
                         int connectTimeoutMs, int readTimeoutMs) {
        URI uri;
        try {
            uri = URI.create(baseUrl.trim());
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("REST URL must be an absolute HTTP(S) URL", exception);
        }
        if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                || uri.getHost() == null || uri.getUserInfo() != null
                || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("REST URL must be an HTTP(S) URL without query or fragment");
        }
        if (username == null || username.isEmpty() || password == null || password.isEmpty()) {
            throw new IllegalArgumentException("REST username and password are required");
        }
        if (connectTimeoutMs < 1 || readTimeoutMs < 1) {
            throw new IllegalArgumentException("REST timeouts must be positive");
        }
        String path = uri.getRawPath() == null ? "" : uri.getRawPath();
        while (path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        this.baseUrl = uri.getScheme() + "://" + uri.getRawAuthority() + path;
        this.authorization = "Basic " + Base64.getEncoder().encodeToString(
                (username + ":" + password).getBytes(StandardCharsets.UTF_8));
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    void nonQuery(String database, String sql) throws IOException {
        ObjectNode request = JSON.createObjectNode().put("database", database).put("sql", sql);
        post("nonQuery", request);
    }

    void insertTablet(TableSqlPlanner.RecordPlan plan) throws IOException {
        post("insertTablet", plan.tabletRequest());
    }

    private void post(String operation, ObjectNode request) throws IOException {
        byte[] body = JSON.writeValueAsBytes(request);
        HttpURLConnection connection = (HttpURLConnection) URI.create(
                baseUrl + "/rest/table/v1/" + operation).toURL().openConnection();
        try {
            connection.setRequestMethod("POST");
            connection.setInstanceFollowRedirects(false);
            connection.setConnectTimeout(connectTimeoutMs);
            connection.setReadTimeout(readTimeoutMs);
            connection.setDoOutput(true);
            connection.setRequestProperty("Authorization", authorization);
            connection.setRequestProperty("Accept", "application/json");
            connection.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            connection.setFixedLengthStreamingMode(body.length);
            try (OutputStream output = connection.getOutputStream()) {
                output.write(body);
            }

            int status = connection.getResponseCode();
            InputStream stream = status >= 200 && status < 300 ? connection.getInputStream() : connection.getErrorStream();
            String responseBody = stream == null ? "" : new String(readLimited(stream), StandardCharsets.UTF_8);
            if (status < 200 || status >= 300) {
                throw new IOException("Table REST request failed with HTTP status " + status + ": " + safeMessage(responseBody));
            }
            JsonNode response;
            try {
                response = JSON.readTree(responseBody);
            } catch (IOException exception) {
                throw new IOException("Table REST response was not valid JSON", exception);
            }
            JsonNode code = response == null ? null : response.get("code");
            if (code == null || !code.canConvertToInt()) {
                throw new IOException("Table REST response did not include an application code");
            }
            if (code.intValue() != 200) {
                String message = response.hasNonNull("message") ? response.get("message").asText() : "request rejected";
                throw new IOException("Table REST returned application code " + code.intValue() + ": " + safeMessage(message));
            }
        } finally {
            connection.disconnect();
        }
    }

    private static byte[] readLimited(InputStream stream) throws IOException {
        try (InputStream input = stream; ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[4096];
            int total = 0;
            int count;
            while ((count = input.read(buffer)) != -1) {
                total += count;
                if (total > MAX_RESPONSE_BYTES) {
                    throw new IOException("Table REST response exceeded the 1 MiB limit");
                }
                output.write(buffer, 0, count);
            }
            return output.toByteArray();
        }
    }

    private static String safeMessage(String value) {
        if (value == null || value.trim().isEmpty()) {
            return "request rejected";
        }
        String normalized = value.replace('\r', ' ').replace('\n', ' ').trim();
        return normalized.length() <= 256 ? normalized : normalized.substring(0, 256);
    }
}
