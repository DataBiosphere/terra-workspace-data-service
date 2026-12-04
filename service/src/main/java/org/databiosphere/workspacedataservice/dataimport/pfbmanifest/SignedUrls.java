package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import java.net.URI;

/**
 * A pre-signed URL's query string is its credential. Anything that logs or reports a manifest or
 * PFB URL goes through {@link #redact} so the signature never reaches a log line, an exception
 * message or an API response.
 */
public final class SignedUrls {
  private SignedUrls() {}

  /** The URL's host and path, without its scheme, query string or fragment. */
  public static String redact(URI url) {
    String host = url.getHost() == null ? "" : url.getHost();
    String path = url.getRawPath() == null ? "" : url.getRawPath();
    return host + path;
  }
}
