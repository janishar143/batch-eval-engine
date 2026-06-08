package com.batch.eval.inference;

import com.batch.eval.config.EndpointConfig;
import com.batch.eval.model.PromptItem;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;

/**
 * OpenAI-compatible chat completions HTTP client using java.net.http.
 */
public final class HttpInferenceClient implements InferenceClient {
    private static final Logger log = LoggerFactory.getLogger(HttpInferenceClient.class);
    private static final ObjectMapper mapper = JsonSupport.mapper();

    private final HttpClient httpClient;
    private final EndpointConfig endpoint;
    private final String apiKey;
    private final Duration timeout;

    public HttpInferenceClient(EndpointConfig endpoint, Duration timeout) {
        this.endpoint = endpoint;
        this.timeout = timeout;
        this.apiKey = resolveApiKey(endpoint.apiKeyEnv());
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    @Override
    public InferenceOutcome invoke(PromptItem prompt) throws InferenceException {
        try {
            HttpRequest request = buildRequest(prompt);
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            int status = response.statusCode();
            String body = response.body();

            if (status == 429 || status == 503) {
                throw new InferenceException("Upstream rate limited or unavailable: HTTP " + status, status, true);
            }
            if (status >= 500) {
                throw new InferenceException("Upstream server error: HTTP " + status + " body=" + truncate(body), status, true);
            }
            if (status >= 400) {
                throw new InferenceException("Client error: HTTP " + status + " body=" + truncate(body), status, false);
            }

            JsonNode root = mapper.readTree(body);
            String text = extractAssistantText(root)
                    .orElseThrow(() -> new InferenceException("Response missing assistant content", status, false));
            return new InferenceOutcome(text, root);
        } catch (InferenceException e) {
            throw e;
        } catch (IOException e) {
            throw new InferenceException("I/O error calling inference endpoint", e, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InferenceException("Interrupted during inference call", e, false);
        }
    }

    private HttpRequest buildRequest(PromptItem prompt) throws IOException {
        ObjectNode payload = mapper.createObjectNode();
        payload.put("model", endpoint.model());
        payload.put("max_tokens", endpoint.maxTokens());
        payload.put("temperature", endpoint.temperature());

        ArrayNode messages = payload.putArray("messages");
        ObjectNode userMessage = messages.addObject();
        userMessage.put("role", "user");
        userMessage.put("content", prompt.prompt());

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(endpoint.url()))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(payload)));

        if (apiKey != null && !apiKey.isBlank()) {
            builder.header("Authorization", "Bearer " + apiKey);
        }
        return builder.build();
    }

    private static Optional<String> extractAssistantText(JsonNode root) {
        JsonNode choices = root.path("choices");
        if (!choices.isArray() || choices.isEmpty()) {
            return Optional.empty();
        }
        JsonNode content = choices.get(0).path("message").path("content");
        return content.isTextual() ? Optional.of(content.asText()) : Optional.empty();
    }

    private static String resolveApiKey(String envName) {
        if (envName == null || envName.isBlank()) {
            return null;
        }
        String value = System.getenv(envName);
        if (value == null || value.isBlank()) {
            log.warn("API key env var {} is not set", envName);
        }
        return value;
    }

    private static String truncate(String body) {
        if (body == null) {
            return "";
        }
        return body.length() <= 200 ? body : body.substring(0, 200) + "...";
    }
}
