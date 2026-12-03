package org.databiosphere.workspacedataservice.dataimport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.databiosphere.workspacedataservice.dataimport.FileDownloadHelper.RetryableDownloadException;
import org.databiosphere.workspacedataservice.service.model.exception.TdrManifestImportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.retry.support.RetryTemplate;

/** Download and retry behaviour of {@link FileDownloadHelper}, against a local HTTP server. */
class FileDownloadHelperRetryTest {
  private static final int MAX_ATTEMPTS = 3;

  private record Reply(int status, String body) {}

  private HttpServer server;
  private final Deque<Reply> replies = new ConcurrentLinkedDeque<>();
  private final List<String> requestedPaths = new ArrayList<>();
  private FileDownloadHelper helper;

  @BeforeEach
  void setUp() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          synchronized (requestedPaths) {
            requestedPaths.add(exchange.getRequestURI().getPath());
          }
          Reply reply = replies.isEmpty() ? new Reply(404, "") : replies.poll();
          byte[] bytes = reply.body().getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(reply.status(), bytes.length == 0 ? -1 : bytes.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
          }
        });
    server.start();
    helper =
        new FileDownloadHelper(
            "download-test",
            RetryTemplate.builder()
                .maxAttempts(MAX_ATTEMPTS)
                .fixedBackoff(1)
                .retryOn(RetryableDownloadException.class)
                .build());
  }

  @AfterEach
  void tearDown() {
    server.stop(0);
    helper.deleteFileDirectory();
  }

  private URL signedUrl() throws IOException {
    return new URL(
        "http://127.0.0.1:%d/exports/abc/part-1.avro?X-Amz-Signature=secret"
            .formatted(server.getAddress().getPort()));
  }

  private TdrManifestImportException failWith(Reply... sequence) throws IOException {
    replies.addAll(List.of(sequence));
    URL url = signedUrl();
    TdrManifestImportException e =
        assertThrows(
            TdrManifestImportException.class, () -> helper.downloadFileFromURL("1", url, "pfb-"));
    // the signed query string must never appear in a message
    assertThat(e.getMessage()).doesNotContain("X-Amz").doesNotContain("secret");
    return e;
  }

  @Test
  void downloadsWithTheGivenPrefixAndReturnsTheFile() throws IOException {
    replies.add(new Reply(200, "pfb bytes"));

    File file = helper.downloadFileFromURL("1", signedUrl(), "pfb-");

    assertThat(file).isNotNull();
    assertThat(file.getName()).startsWith("pfb-");
    assertThat(Files.readString(file.toPath())).isEqualTo("pfb bytes");
    assertThat(helper.getFileMap().get("1")).containsExactly(file);
  }

  @Test
  void twoArgumentFormKeepsTheTdrPrefix() throws IOException {
    replies.add(new Reply(200, "parquet bytes"));

    File file = helper.downloadFileFromURL("table", signedUrl());

    assertThat(file).isNotNull();
    assertThat(file.getName()).startsWith("tdr-");
    assertThat(helper.getFileMap().get("table")).containsExactly(file);
  }

  @Test
  void emptyFileIsSkipped() throws IOException {
    replies.add(new Reply(200, ""));

    assertNull(helper.downloadFileFromURL("1", signedUrl(), "pfb-"));
    assertThat(helper.getFileMap().isEmpty()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(ints = {408, 429, 500, 502, 503, 504})
  void retriesTransientStatusThenSucceeds(int status) throws IOException {
    replies.add(new Reply(status, ""));
    replies.add(new Reply(200, "pfb bytes"));

    File file = helper.downloadFileFromURL("1", signedUrl(), "pfb-");

    assertThat(file).isNotNull();
    assertThat(Files.readString(file.toPath())).isEqualTo("pfb bytes");
    assertThat(requestedPaths).hasSize(2);
  }

  @ParameterizedTest
  @ValueSource(ints = {400, 403, 404})
  void doesNotRetryOtherClientErrors(int status) throws IOException {
    TdrManifestImportException e = failWith(new Reply(status, ""), new Reply(200, "pfb bytes"));

    assertThat(e.getMessage())
        .isEqualTo("Unable to download 127.0.0.1/exports/abc/part-1.avro: HTTP " + status);
    assertThat(requestedPaths).hasSize(1);
  }

  @Test
  void givesUpAfterMaxAttempts() throws IOException {
    TdrManifestImportException e =
        failWith(
            new Reply(503, ""), new Reply(503, ""), new Reply(503, ""), new Reply(200, "late"));

    assertThat(e.getMessage()).endsWith("HTTP 503");
    assertThat(requestedPaths).hasSize(MAX_ATTEMPTS);
  }

  @Test
  void connectionFailureIsRetriedThenReported() throws IOException {
    URL url = signedUrl();
    server.stop(0);

    TdrManifestImportException e =
        assertThrows(
            TdrManifestImportException.class, () -> helper.downloadFileFromURL("1", url, "pfb-"));
    assertThat(e.getMessage())
        .startsWith("Unable to download 127.0.0.1/exports/abc/part-1.avro: ")
        .doesNotContain("X-Amz");
  }
}
