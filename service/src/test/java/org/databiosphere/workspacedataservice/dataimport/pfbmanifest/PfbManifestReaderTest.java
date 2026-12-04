package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import org.databiosphere.workspacedataservice.config.DataImportProperties.PfbManifestConfig;
import org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestReader.RetryableReadException;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.retry.support.RetryTemplate;

/**
 * Exercises the reader against a local HTTP server. Plain http is fine here: scheme and host checks
 * belong to the validator, which runs before the reader.
 */
class PfbManifestReaderTest {
  private static final int MAX_ATTEMPTS = 3;
  private static final String PART_1 =
      "https://gen3-export.s3.amazonaws.com/exports/abc/part-1.avro?X-Amz-Signature=aaa";
  private static final String PART_2 =
      "https://gen3-export.s3.amazonaws.com/exports/abc/part-2.avro?X-Amz-Signature=bbb";

  /** One response the stub server will send. */
  private record Reply(int status, String body, Map<String, String> headers, long delayMillis) {
    static Reply of(int status, String body) {
      return new Reply(status, body, Map.of(), 0);
    }
  }

  private HttpServer server;
  private final Deque<Reply> replies = new ConcurrentLinkedDeque<>();
  private final List<String> requestedPaths = new ArrayList<>();
  private PfbManifestConfig config;

  @BeforeEach
  void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          synchronized (requestedPaths) {
            requestedPaths.add(exchange.getRequestURI().getPath());
          }
          Reply reply = replies.isEmpty() ? Reply.of(404, "") : replies.poll();
          try {
            Thread.sleep(reply.delayMillis());
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          reply.headers().forEach((k, v) -> exchange.getResponseHeaders().add(k, v));
          byte[] bytes = reply.body().getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(reply.status(), bytes.length == 0 ? -1 : bytes.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
          }
        });
    // one thread per request, so a deliberately slow reply does not hold up the retry
    server.setExecutor(Executors.newCachedThreadPool());
    server.start();
    config = new PfbManifestConfig();
    config.setHttpTimeoutSeconds(1);
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  private PfbManifestReader reader() {
    return new PfbManifestReader(
        config,
        new ObjectMapper(),
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(1))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build(),
        RetryTemplate.builder()
            .maxAttempts(MAX_ATTEMPTS)
            .fixedBackoff(1)
            .retryOn(RetryableReadException.class)
            .build());
  }

  private URI manifestUrl() {
    return URI.create(
        "http://127.0.0.1:%d/exports/abc/manifest.json?X-Amz-Signature=secret"
            .formatted(server.getAddress().getPort()));
  }

  private List<URI> readWith(String body) {
    replies.add(Reply.of(200, body));
    return reader().read(manifestUrl());
  }

  private ValidationException failWith(Reply... sequence) {
    replies.addAll(List.of(sequence));
    ValidationException e =
        assertThrows(ValidationException.class, () -> reader().read(manifestUrl()));
    // the signed query string must never appear in a message
    assertThat(e.getMessage()).doesNotContain("X-Amz").doesNotContain("secret");
    return e;
  }

  // ---- accepted shapes ----

  @ParameterizedTest
  @ValueSource(
      strings = {
        "[\"" + PART_1 + "\", \"" + PART_2 + "\"]",
        "[{\"url\": \"" + PART_1 + "\"}, {\"url\": \"" + PART_2 + "\"}]",
        "[{\"signed_url\": \"" + PART_1 + "\"}, {\"signed_url\": \"" + PART_2 + "\"}]",
        "{\"files\": [{\"signed_url\": \"" + PART_1 + "\"}, {\"url\": \"" + PART_2 + "\"}]}",
        "{\"urls\": [\"" + PART_1 + "\", \"" + PART_2 + "\"]}",
        "{\"files\": [{\"url\": \"" + PART_1 + "\"}, {\"url\": \"" + PART_2 + "\"}]}",
        "{\"pfbs\": [\"" + PART_1 + "\", \"" + PART_2 + "\"]}",
        "{\"sources\": [\"" + PART_1 + "\", \"" + PART_2 + "\"]}"
      })
  void returnsUrlsInManifestOrder(String body) {
    assertThat(readWith(body)).containsExactly(URI.create(PART_1), URI.create(PART_2));
  }

  @Test
  void acceptsSingleUrlObject() {
    assertThat(readWith("{\"url\": \"" + PART_1 + "\"}")).containsExactly(URI.create(PART_1));
  }

  @Test
  void acceptsSingleSignedUrlObject() {
    assertThat(readWith("{\"signed_url\": \"" + PART_1 + "\"}"))
        .containsExactly(URI.create(PART_1));
  }

  @Test
  void readsGen3ExportManifest() {
    // Provided by Gen3
    // Example PFB Manifest JSON file: extra fields per entry, URL in signed_url, and the
    // same file may be listed more than once (under different dataset GUIDs)
    String body =
        """
        [
          {
            "guid": "dg.4503/01e03e32-6432-4624-bed4-5c47e51ea24b",
            "name": "Test 100 Files PFB",
            "type": "GA4GH_DRS",
            "description": "PFB with 100 unique files",
            "dataset_guid": "phs000166.v2.p1.c1",
            "display_name": "Test 100 Files PFB",
            "signed_url": "%s"
          },
          {
            "guid": "dg.4503/0ebdac1e-efea-4178-9514-a817dde3b38c",
            "name": "Test Open Access Datasets PFB",
            "type": "GA4GH_DRS",
            "description": "PFB of all open access datasets",
            "dataset_guid": "phs000007.v31.p12.c2",
            "display_name": "Test Open Access Datasets PFB",
            "signed_url": "%s"
          },
          {
            "guid": "dg.4503/9b0c89c0-02a5-4271-9b3e-d8a4acf8efb0",
            "name": "Test 100 Files PFB",
            "type": "GA4GH_DRS",
            "description": "PFB with 100 unique files",
            "dataset_guid": "phs000007.v31.p12.c1",
            "display_name": "Test 100 Files PFB",
            "signed_url": "%s"
          }
        ]
        """
            .formatted(PART_1, PART_2, PART_1);

    assertThat(readWith(body))
        .containsExactly(URI.create(PART_1), URI.create(PART_2), URI.create(PART_1));
  }

  @Test
  void prefersSignedUrlOverUrl() {
    String body = "[{\"url\": \"" + PART_2 + "\", \"signed_url\": \"" + PART_1 + "\"}]";
    assertThat(readWith(body)).containsExactly(URI.create(PART_1));
  }

  // ---- rejected content ----

  @Test
  void rejectsInvalidJsonWithoutEchoingIt() {
    ValidationException e = failWith(Reply.of(200, "[\"" + PART_1 + "\", "));
    assertThat(e.getMessage()).isEqualTo("Manifest is not valid JSON.");
  }

  @ParameterizedTest
  @ValueSource(strings = {"[]", "{\"urls\": []}", "{\"something\": 1}"})
  void rejectsManifestWithNoFiles(String body) {
    assertThat(failWith(Reply.of(200, body)).getMessage())
        .isEqualTo("Manifest lists no PFB files.");
  }

  @Test
  void rejectsEmptyBody() {
    assertThat(failWith(Reply.of(200, "")).getMessage()).isEqualTo("Manifest is empty.");
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"" + PART_1 + "\"", "42", "true"})
  void rejectsScalarRoot(String body) {
    assertThat(failWith(Reply.of(200, body)).getMessage())
        .isEqualTo("Manifest must be a JSON object or a list of URLs.");
  }

  @Test
  void rejectsListFieldThatIsNotAList() {
    assertThat(failWith(Reply.of(200, "{\"urls\": \"" + PART_1 + "\"}")).getMessage())
        .isEqualTo("Manifest field 'urls' must be a list of URLs.");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "5",
        "{\"href\": \"x\"}",
        "null",
        "{\"url\": 7}",
        "{\"signed_url\": null}",
        "{\"guid\": \"dg.4503/x\", \"name\": \"No URL\"}"
      })
  void rejectsEntryWithoutUrlByPosition(String badEntry) {
    ValidationException e = failWith(Reply.of(200, "[\"" + PART_1 + "\", " + badEntry + "]"));
    assertThat(e.getMessage()).isEqualTo("Manifest entry 2 has no URL.");
  }

  @Test
  void rejectsUnparseableUrlByPosition() {
    ValidationException e = failWith(Reply.of(200, "[\"https://bad host/x.avro?X-Amz-Sig=1\"]"));
    assertThat(e.getMessage()).isEqualTo("Manifest entry 1 is not a valid URL.");
  }

  // ---- HTTP failures and retry ----

  @Test
  void doesNotRetryForbidden() {
    // S3's answer to an expired or invalid signature: retrying cannot help
    ValidationException e = failWith(Reply.of(403, "AccessDenied"), Reply.of(200, "[]"));
    assertThat(e.getMessage())
        .isEqualTo("Unable to read manifest from 127.0.0.1/exports/abc/manifest.json: HTTP 403");
    assertThat(requestedPaths).hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {408, 429, 500, 502, 503, 504})
  void retriesTransientStatusThenSucceeds(int status) {
    replies.add(Reply.of(status, ""));
    assertThat(readWith("[\"" + PART_1 + "\"]")).containsExactly(URI.create(PART_1));
    assertThat(requestedPaths).hasSize(2);
  }

  @Test
  void givesUpAfterMaxAttempts() {
    ValidationException e =
        failWith(Reply.of(503, ""), Reply.of(503, ""), Reply.of(503, ""), Reply.of(200, "[]"));
    assertThat(e.getMessage()).endsWith("HTTP 503");
    assertThat(requestedPaths).hasSize(MAX_ATTEMPTS);
  }

  @Test
  void retriesTimeout() {
    replies.add(new Reply(200, "[]", Map.of(), 1500)); // longer than the 1s request timeout
    assertThat(readWith("[\"" + PART_1 + "\"]")).containsExactly(URI.create(PART_1));
  }

  @Test
  void doesNotFollowRedirects() {
    ValidationException e =
        failWith(new Reply(302, "", Map.of("Location", "/elsewhere/manifest.json"), 0));
    assertThat(e.getMessage()).endsWith("HTTP 302");
    assertThat(requestedPaths).containsExactly("/exports/abc/manifest.json");
  }

  @Test
  void connectionRefusedIsRetriedThenReported() {
    URI url = manifestUrl();
    server.stop(0);
    ValidationException e = assertThrows(ValidationException.class, () -> reader().read(url));
    assertThat(e.getMessage())
        .startsWith("Unable to read manifest from 127.0.0.1/exports/abc/manifest.json: ")
        .doesNotContain("X-Amz");
  }

  // ---- redaction helper ----

  @Test
  void redactDropsQueryAndScheme() {
    assertThat(SignedUrls.redact(URI.create(PART_1)))
        .isEqualTo("gen3-export.s3.amazonaws.com/exports/abc/part-1.avro");
  }
}
