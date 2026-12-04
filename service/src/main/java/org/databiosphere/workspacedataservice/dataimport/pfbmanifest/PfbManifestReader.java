package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.databiosphere.workspacedataservice.dataimport.pfbmanifest.SignedUrls.redact;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.config.DataImportProperties.PfbManifestConfig;
import org.databiosphere.workspacedataservice.retry.RetryLoggingListener;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.lang.Nullable;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.stereotype.Component;

/**
 * Reads a PFB manifest from its pre-signed URL into memory and returns the PFB URLs it lists, in
 * manifest order. The manifest is never written to disk.
 *
 * <p>Accepted shapes: a JSON array of URL strings or of objects holding a URL; an object whose
 * {@code urls}, {@code files}, {@code sources} or {@code pfbs} field holds such an array; or a
 * single object holding a URL. An object holds its URL in {@code signed_url} (the field a Gen3 PFB
 * export manifest uses) or in {@code url}; when both are present, {@code signed_url} is used. Other
 * fields of an entry, such as Gen3's {@code guid}, {@code name} and {@code dataset_guid}, are
 * ignored.
 *
 * <p>A Gen3 export manifest json file looks like this (signatures excluded):
 *
 * <pre>{@code
 * [
 *   {
 *     "guid": "dg.4503/01e03e32-...",
 *     "name": "Test 100 Files PFB",
 *     "type": "GA4GH_DRS",
 *     "dataset_guid": "phs000166.v2.p1.c1",
 *     "signed_url": "https://<bucket>.s3.amazonaws.com/.../data100.avro?X-Amz-..."
 *   },
 *   ...
 * ]
 * }</pre>
 *
 * <p>Transient failures (I/O errors, timeouts, HTTP 408, 429 and 5xx) are retried with exponential
 * backoff, using the same {@code rest.retry.*} settings as cWDS's other outbound calls. Any other
 * non-2xx status, including the 403 S3 returns for an expired or invalid signature, fails at once.
 * Redirects are not followed: a redirect could point at a host the allow-list never checked.
 *
 * <p>Every failure is a {@link ValidationException} (400) whose message names the manifest by host
 * and path only, never by its signed query string.
 */
@Component
public class PfbManifestReader {
  private static final Logger LOGGER = LoggerFactory.getLogger(PfbManifestReader.class);
  private static final List<String> LIST_FIELDS = List.of("urls", "files", "sources", "pfbs");

  /** The fields an entry object may hold its URL in, in order of preference. */
  private static final List<String> URL_FIELDS = List.of("signed_url", "url");

  private static final Set<Integer> RETRYABLE_STATUSES = Set.of(408, 429, 500, 502, 503, 504);

  private final PfbManifestConfig config;
  private final ObjectMapper objectMapper;
  private final HttpClient httpClient;
  private final RetryTemplate retryTemplate;

  @Autowired
  public PfbManifestReader(
      DataImportProperties dataImportProperties,
      ObjectMapper objectMapper,
      RetryLoggingListener retryLoggingListener,
      @Value("${rest.retry.maxAttempts}") int maxAttempts,
      @Value("${rest.retry.backoff.delay}") long backoffDelayMillis,
      @Value("${rest.retry.backoff.multiplier}") double backoffMultiplier) {
    this(
        configOrDefaults(dataImportProperties),
        objectMapper,
        HttpClient.newBuilder()
            .connectTimeout(
                Duration.ofSeconds(configOrDefaults(dataImportProperties).getHttpTimeoutSeconds()))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build(),
        RetryTemplate.builder()
            .maxAttempts(maxAttempts)
            .exponentialBackoff(backoffDelayMillis, backoffMultiplier, Long.MAX_VALUE)
            .retryOn(RetryableReadException.class)
            .traversingCauses()
            .withListener(retryLoggingListener)
            .build());
  }

  /**
   * The configured settings, or the defaults when none are bound (for example when a test replaces
   * {@link DataImportProperties} with a mock).
   */
  private static PfbManifestConfig configOrDefaults(DataImportProperties dataImportProperties) {
    PfbManifestConfig config = dataImportProperties.getPfbManifest();
    return config != null ? config : new PfbManifestConfig();
  }

  /** For tests: supply the HTTP client and retry policy directly. */
  PfbManifestReader(
      PfbManifestConfig config,
      ObjectMapper objectMapper,
      HttpClient httpClient,
      RetryTemplate retryTemplate) {
    this.config = config;
    this.objectMapper = objectMapper;
    this.httpClient = httpClient;
    this.retryTemplate = retryTemplate;
  }

  /**
   * Download the manifest and return the PFB URLs it lists, in manifest order.
   *
   * @param manifestUrl pre-signed URL of the manifest JSON; the caller has already validated it
   * @return at least one URL
   * @throws ValidationException if the manifest cannot be read, or does not list valid PFB URLs
   */
  public List<URI> read(URI manifestUrl) {
    byte[] body =
        retryTemplate.execute(
            context -> fetch(manifestUrl),
            context -> {
              // retries exhausted: surface the last failure as a 400
              throw new ValidationException(context.getLastThrowable().getMessage());
            });
    List<URI> urls = parse(body);
    LOGGER.info("Manifest {} lists {} PFB file(s).", redact(manifestUrl), urls.size());
    return urls;
  }

  private byte[] fetch(URI manifestUrl) {
    String where = redact(manifestUrl);
    LOGGER.debug("Reading manifest {} ...", where);
    HttpRequest request =
        HttpRequest.newBuilder(manifestUrl)
            .GET()
            .timeout(Duration.ofSeconds(config.getHttpTimeoutSeconds()))
            .build();

    HttpResponse<InputStream> response;
    try {
      response = httpClient.send(request, BodyHandlers.ofInputStream());
    } catch (IOException e) {
      // the exception's own message is not included: it can carry request details
      throw new RetryableReadException(
          "Unable to read manifest from %s: %s".formatted(where, e.getClass().getSimpleName()));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ValidationException("Interrupted while reading manifest from %s.".formatted(where));
    }

    try (InputStream in = response.body()) {
      int status = response.statusCode();
      String failure = "Unable to read manifest from %s: HTTP %d".formatted(where, status);
      if (RETRYABLE_STATUSES.contains(status)) {
        throw new RetryableReadException(failure);
      }
      if (status < 200 || status > 299) {
        throw new ValidationException(failure);
      }
      return in.readAllBytes();
    } catch (IOException e) {
      throw new RetryableReadException(
          "Unable to read manifest from %s: %s".formatted(where, e.getClass().getSimpleName()));
    }
  }

  /** Normalise every accepted manifest shape into a flat list of URLs. */
  List<URI> parse(byte[] body) {
    JsonNode root;
    try {
      root = objectMapper.readTree(body);
    } catch (JsonProcessingException e) {
      // Jackson's message quotes the input, which can hold signed URLs; do not include it
      throw new ValidationException("Manifest is not valid JSON.");
    } catch (IOException e) {
      throw new ValidationException("Manifest is not valid JSON.");
    }

    JsonNode items = itemsOf(root);
    if (items.isEmpty()) {
      throw new ValidationException("Manifest lists no PFB files.");
    }

    List<URI> urls = new ArrayList<>(items.size());
    for (int i = 0; i < items.size(); i++) {
      urls.add(toUri(items.get(i), i + 1));
    }
    return urls;
  }

  private static JsonNode itemsOf(JsonNode root) {
    if (root == null || root.isMissingNode() || root.isNull()) {
      throw new ValidationException("Manifest is empty.");
    }
    if (root.isArray()) {
      return root;
    }
    if (root.isObject()) {
      for (String field : LIST_FIELDS) {
        if (root.has(field)) {
          JsonNode items = root.get(field);
          if (!items.isArray()) {
            throw new ValidationException(
                "Manifest field '%s' must be a list of URLs.".formatted(field));
          }
          return items;
        }
      }
      if (URL_FIELDS.stream().anyMatch(root::has)) {
        return JsonNodeFactory.instance.arrayNode().add(root);
      }
      return JsonNodeFactory.instance.arrayNode();
    }
    throw new ValidationException("Manifest must be a JSON object or a list of URLs.");
  }

  /**
   * @param position the entry's 1-based position in the manifest, used in error messages
   */
  private static URI toUri(JsonNode item, int position) {
    JsonNode value = item.isObject() ? urlFieldOf(item) : item;
    if (value == null || !value.isTextual()) {
      // never echo the entry: a malformed manifest can still carry signed URLs
      throw new ValidationException("Manifest entry %d has no URL.".formatted(position));
    }
    try {
      return new URI(value.asText());
    } catch (URISyntaxException e) {
      throw new ValidationException("Manifest entry %d is not a valid URL.".formatted(position));
    }
  }

  /** The entry's URL field: the first of {@link #URL_FIELDS} it has, or null if it has none. */
  @Nullable
  private static JsonNode urlFieldOf(JsonNode item) {
    return URL_FIELDS.stream().filter(item::has).findFirst().map(item::get).orElse(null);
  }

  /** A failure worth retrying: an I/O error, a timeout, or HTTP 408, 429 or 5xx. */
  static class RetryableReadException extends RuntimeException {
    RetryableReadException(String message) {
      super(message);
    }
  }
}
