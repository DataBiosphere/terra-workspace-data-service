package org.databiosphere.workspacedataservice.dataimport;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.config.DataImportProperties.ImportSourceConfig;
import org.databiosphere.workspacedataservice.generated.ImportSourceGroupServerModel;
import org.databiosphere.workspacedataservice.generated.ImportUrlSourceServerModel;
import org.databiosphere.workspacedataservice.generated.ImportUrlSourceServerModel.TypeEnum;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Converts the twds.data-import regexes (allowed-hosts and sources[].urls) into the simple host and
 * S3 bucket entries that Terra UI understands (its UrlSource type):
 *
 * <ul>
 *   <li>{@code {type: "http", host}}: the host and its subdomains
 *   <li>{@code {type: "s3", bucket}}: the bucket, in either S3 URL style
 *   <li>{@code {type: "s3", bucket, allow_partial_match: true}}: buckets starting with {@code
 *       bucket}
 * </ul>
 *
 * <p>Only these regex shapes are recognized (as written in application*.yml):
 *
 * <pre>
 *   ^https:\/\/s3\.amazonaws\.com\/BUCKET\/            path-style S3
 *   ^https:\/\/BUCKET\.s3\.amazonaws\.com\/            virtual-hosted S3
 *   ^https:\/\/([a-z0-9-]+\.)*HOST\/                   host, optionally with subdomains
 *   ([a-z0-9-]+\.)*HOST                                allowed-hosts entry
 * </pre>
 *
 * A bucket may end with the wildcard {@code [a-z0-9.-]*} (or legacy {@code .*}), which becomes a
 * partial match. Anything else (for example GCS URLs or paths inside a bucket) is skipped. The
 * result is informational for the UI; imports are always validated against the full regexes.
 */
public final class ImportSourcesConverter {
  private static final Logger LOGGER = LoggerFactory.getLogger(ImportSourcesConverter.class);

  // A host or bucket name written as an escaped regex literal, e.g. pdc-pfb-files or a\.b-c
  private static final String LITERAL = "((?:[a-z0-9-]|\\\\\\.)+)";
  // Bucket-name wildcard: [a-z0-9.-]* or legacy .*
  private static final String BUCKET_WILDCARD = "(\\[a-z0-9\\.-\\]\\*|\\.\\*)?";
  // Optional subdomain prefix: ([a-z0-9-]+\.)* or ([a-z0-9-]+\.)+ or legacy .* / .*\.
  private static final String SUBDOMAINS =
      "(?:\\(\\[a-z0-9-\\]\\+\\\\\\.\\)[*+]|\\.\\*(?:\\\\\\.)?)?";
  private static final String HTTPS = "\\^https:\\\\/\\\\/";
  private static final String SLASH = "\\\\/";
  // matches "\." and, in legacy patterns, an unescaped "." inside amazonaws.com
  private static final String DOT = "(?:\\\\\\.|\\.)";
  private static final String S3_HOST = "s3" + DOT + "amazonaws" + DOT + "com";

  private static final Pattern PATH_STYLE_S3 =
      Pattern.compile(
          "^" + HTTPS + S3_HOST + SLASH + LITERAL + BUCKET_WILDCARD + "(?:" + SLASH + ")?$");
  private static final Pattern VIRTUAL_HOSTED_S3 =
      Pattern.compile(
          "^" + HTTPS + LITERAL + BUCKET_WILDCARD + DOT + S3_HOST + "(?:" + SLASH + ")?$");
  private static final Pattern HOST_URL =
      Pattern.compile("^" + HTTPS + SUBDOMAINS + LITERAL + "(?:" + SLASH + ")?$");
  // allowed-hosts entries sometimes leave a dot unescaped (e.g. amazonaws.com); accept it as a dot
  private static final Pattern ALLOWED_HOST =
      Pattern.compile("^" + SUBDOMAINS + "((?:[a-z0-9-]|\\\\\\.|\\.)+)$");
  private static final String S3_HOST_SUFFIX = ".s3.amazonaws.com";

  private ImportSourcesConverter() {}

  /** Converts twds.data-import.allowed-hosts. */
  public static List<ImportUrlSourceServerModel> convertAllowedHosts(
      DataImportProperties properties) {
    return dedupe(
        nullToEmpty(properties.getAllowedHosts()).stream()
            .map(pattern -> fromAllowedHost(pattern.pattern()))
            .flatMap(Optional::stream)
            .toList());
  }

  /** Converts twds.data-import.sources, keeping each group's workspace requirements. */
  public static List<ImportSourceGroupServerModel> convertSources(DataImportProperties properties) {
    List<ImportSourceGroupServerModel> sources = new ArrayList<>();
    for (ImportSourceConfig config : nullToEmpty(properties.getSources())) {
      List<ImportUrlSourceServerModel> urls =
          dedupe(
              nullToEmpty(config.urls()).stream()
                  .map(pattern -> fromSourceUrl(pattern.pattern()))
                  .flatMap(Optional::stream)
                  .toList());
      sources.add(
          new ImportSourceGroupServerModel()
              .urls(urls)
              .requirePrivateWorkspace(config.requirePrivateWorkspace())
              .requireProtectedDataPolicy(config.requireProtectedDataPolicy())
              .requiredAuthDomainGroups(
                  nullToEmpty(config.requiredAuthDomainGroups()).stream()
                      .filter(Objects::nonNull)
                      .filter(group -> !group.isBlank())
                      .toList()));
    }

    return List.copyOf(sources);
  }

  /** Converts one sources[].urls regex, or empty if it isn't a recognized host or S3 shape. */
  static Optional<ImportUrlSourceServerModel> fromSourceUrl(String regex) {
    Matcher matcher = PATH_STYLE_S3.matcher(regex);
    if (!matcher.matches()) {
      matcher = VIRTUAL_HOSTED_S3.matcher(regex);
    }
    if (matcher.matches()) {
      String bucket = unescape(matcher.group(1));
      ImportUrlSourceServerModel source =
          new ImportUrlSourceServerModel().type(TypeEnum.S3).bucket(bucket);
      if (matcher.group(2) != null) {
        source.allowPartialMatch(true);
      }
      return Optional.of(source);
    }

    matcher = HOST_URL.matcher(regex);
    if (matcher.matches()) {
      return Optional.of(http(unescape(matcher.group(1))));
    }

    LOGGER.debug("Import source url pattern not shown to clients: {}", regex);
    return Optional.empty();
  }

  /** Converts one allowed-hosts regex, or empty if it isn't a recognized host shape. */
  static Optional<ImportUrlSourceServerModel> fromAllowedHost(String regex) {
    Matcher matcher = ALLOWED_HOST.matcher(regex);
    if (matcher.matches()) {
      String host = unescape(matcher.group(1));
      // a virtual-hosted S3 bucket listed as a host, e.g. pdc-pfb-files\.s3\.amazonaws\.com
      if (host.endsWith(S3_HOST_SUFFIX) && host.length() > S3_HOST_SUFFIX.length()) {
        String bucket = host.substring(0, host.length() - S3_HOST_SUFFIX.length());
        return Optional.of(new ImportUrlSourceServerModel().type(TypeEnum.S3).bucket(bucket));
      }
      return Optional.of(http(host));
    }
    LOGGER.debug("Allowed host pattern not shown to clients: {}", regex);
    return Optional.empty();
  }

  private static ImportUrlSourceServerModel http(String host) {
    return new ImportUrlSourceServerModel().type(TypeEnum.HTTP).host(host);
  }

  private static String unescape(String literal) {
    return literal.replace("\\.", ".");
  }

  private static List<ImportUrlSourceServerModel> dedupe(List<ImportUrlSourceServerModel> list) {
    Set<ImportUrlSourceServerModel> unique = new LinkedHashSet<>(list);
    return List.copyOf(unique);
  }

  private static <T> Collection<T> nullToEmpty(Collection<T> collection) {
    return collection == null ? List.of() : collection;
  }
}
