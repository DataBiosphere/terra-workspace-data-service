package org.databiosphere.workspacedataservice.dataimport;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Multimaps;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLConnection;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.databiosphere.workspacedataservice.service.model.exception.TdrManifestImportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.retry.support.RetryTemplate;

/**
 * Downloads files into one temporary folder, and deletes the folder when the caller is done.
 *
 * <p>Transient download failures (I/O errors and HTTP 408, 429 and 5xx) are retried with
 * exponential backoff. Any other non-2xx status, including the 403 a cloud bucket returns for an
 * expired or invalid signed URL, fails at once. Error messages name the file by host and path only,
 * never by its signed query string.
 */
public class FileDownloadHelper {

  // the same values as the rest.retry.* defaults in application.yml
  static final int DEFAULT_MAX_ATTEMPTS = 5;
  static final long DEFAULT_BACKOFF_DELAY_MILLIS = 500;
  static final double DEFAULT_BACKOFF_MULTIPLIER = 1.5;
  private static final Set<Integer> RETRYABLE_STATUSES = Set.of(408, 429, 500, 502, 503, 504);
  private static final String DEFAULT_FILE_PREFIX = "tdr-";

  private final Logger logger = LoggerFactory.getLogger(this.getClass());
  private final Path tempFileDir;
  private final Multimap<String, File> fileMap;
  private final RetryTemplate retryTemplate;
  private final FileAttribute<Set<PosixFilePermission>> permissions =
      PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"));

  public FileDownloadHelper(String dirName) throws IOException {
    this(
        dirName,
        RetryTemplate.builder()
            .maxAttempts(DEFAULT_MAX_ATTEMPTS)
            .exponentialBackoff(
                DEFAULT_BACKOFF_DELAY_MILLIS, DEFAULT_BACKOFF_MULTIPLIER, Long.MAX_VALUE)
            .retryOn(RetryableDownloadException.class)
            .build());
  }

  /** For tests: supply the retry policy directly. */
  FileDownloadHelper(String dirName, RetryTemplate retryTemplate) throws IOException {
    this.tempFileDir = Files.createTempDirectory(dirName, permissions);
    // synchronized: a PFB manifest import downloads several files at once
    this.fileMap = Multimaps.synchronizedSetMultimap(HashMultimap.create());
    this.retryTemplate = retryTemplate;
  }

  /** As {@link #downloadFileFromURL(String, URL, String)}, naming the file with "tdr-". */
  @Nullable
  public File downloadFileFromURL(String tableName, URL pathToRemoteFile) {
    return downloadFileFromURL(tableName, pathToRemoteFile, DEFAULT_FILE_PREFIX);
  }

  /**
   * Download one file into the temporary folder and record it in {@link #getFileMap()} under the
   * given key.
   *
   * @param key what the caller files the download under, such as a table name
   * @param pathToRemoteFile where to download from; usually a signed URL
   * @param filePrefix start of the temporary file's name
   * @return the downloaded file, or null if it was empty and was skipped
   */
  @Nullable
  public File downloadFileFromURL(String key, URL pathToRemoteFile, String filePrefix) {
    try {
      Path tempFilePath =
          Files.createTempFile(tempFileDir, filePrefix, /* suffix= */ "download", permissions);
      logger.debug("downloading to temp file {} ...", tempFilePath);
      retryTemplate.execute(
          context -> {
            copyToFile(pathToRemoteFile, tempFilePath);
            return null;
          },
          context -> {
            Throwable last = context.getLastThrowable();
            if (last instanceof TdrManifestImportException notRetryable) {
              throw notRetryable;
            }
            // retries exhausted
            throw new TdrManifestImportException(last.getMessage(), last);
          });
      // In the TDR manifest, for Azure snapshots only,
      // the first file in the list will always be a directory.
      // Attempting to import that directory
      // will fail; it has no content. To avoid those failures,
      // check files for length and ignore any that are empty
      if (tempFilePath.toFile().length() == 0) {
        logger.debug("Empty file in parquet, skipping");
        Files.delete(tempFilePath);
        return null;
      }
      // Once the remote file has been copied to the temp file, make it read-only
      fileMap.put(key, tempFilePath.toFile());
      return tempFilePath.toFile();
    } catch (IOException e) {
      throw new TdrManifestImportException(e.getMessage(), e);
    }
  }

  /** One download attempt. */
  private void copyToFile(URL source, Path target) {
    String where = redact(source);
    URLConnection connection = null;
    try {
      connection = source.openConnection();
      if (connection instanceof HttpURLConnection http) {
        int status = http.getResponseCode();
        String failure = "Unable to download %s: HTTP %d".formatted(where, status);
        if (RETRYABLE_STATUSES.contains(status)) {
          throw new RetryableDownloadException(failure);
        }
        if (status < 200 || status > 299) {
          throw new TdrManifestImportException(failure);
        }
      }
      try (InputStream in = connection.getInputStream()) {
        Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
      }
    } catch (IOException e) {
      // the exception's own message can quote the full signed URL; do not include it
      throw new RetryableDownloadException(
          "Unable to download %s: %s".formatted(where, e.getClass().getSimpleName()));
    } finally {
      // release the connection, including after an error status whose body was never read
      if (connection instanceof HttpURLConnection http) {
        http.disconnect();
      }
    }
  }

  /** The URL's host and path, without its signed query string. */
  private static String redact(URL url) {
    return url.getHost() + url.getPath();
  }

  public void deleteFileDirectory() {
    try {
      FileUtils.deleteDirectory(tempFileDir.toFile());
    } catch (IOException e) {
      logger.error(
          "Error deleting temporary files: {} {}", e.getClass().getName(), e.getMessage(), e);
    }
  }

  public Multimap<String, File> getFileMap() {
    return fileMap;
  }

  /** A download failure worth retrying: an I/O error, or HTTP 408, 429 or 5xx. */
  static class RetryableDownloadException extends RuntimeException {
    RetryableDownloadException(String message) {
      super(message);
    }
  }
}
