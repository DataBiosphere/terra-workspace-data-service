package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum.PFBMANIFEST;
import static org.databiosphere.workspacedataservice.recordsource.RecordSource.ImportMode.BASE_ATTRIBUTES;
import static org.databiosphere.workspacedataservice.recordsource.RecordSource.ImportMode.RELATIONS;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_URL;
import static org.databiosphere.workspacedataservice.shared.model.job.JobType.DATA_IMPORT;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.databiosphere.workspacedataservice.activitylog.ActivityLogger;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.dao.JobDao;
import org.databiosphere.workspacedataservice.dataimport.FileDownloadHelper;
import org.databiosphere.workspacedataservice.dataimport.ImportDetails;
import org.databiosphere.workspacedataservice.dataimport.ImportDetailsRetriever;
import org.databiosphere.workspacedataservice.dataimport.pfb.PfbQuartzJob;
import org.databiosphere.workspacedataservice.dataimport.protecteddatasupport.ProtectedDataSupport;
import org.databiosphere.workspacedataservice.dataimport.snapshotsupport.MultiCloudSnapshotSupportFactory;
import org.databiosphere.workspacedataservice.jobexec.JobDataMapReader;
import org.databiosphere.workspacedataservice.metrics.ImportMetrics;
import org.databiosphere.workspacedataservice.recordsink.RawlsAttributePrefixer.PrefixStrategy;
import org.databiosphere.workspacedataservice.recordsink.RecordSink;
import org.databiosphere.workspacedataservice.recordsink.RecordSinkFactory;
import org.databiosphere.workspacedataservice.recordsource.RecordSource.ImportMode;
import org.databiosphere.workspacedataservice.recordsource.RecordSourceFactory;
import org.databiosphere.workspacedataservice.service.BatchWriteService;
import org.databiosphere.workspacedataservice.service.DrsService;
import org.databiosphere.workspacedataservice.service.model.BatchWriteResult;
import org.databiosphere.workspacedataservice.service.model.exception.PfbImportException;
import org.quartz.JobExecutionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

/**
 * Imports every PFB a manifest lists into one workspace, as one job with one upsert.
 *
 * <p>All or nothing: every PFB is downloaded and checked before any record is written, and records
 * reach the workspace only through the single {@link RecordSink#success()} at the end. Any failure
 * before then fails the job and sends nothing to the workspace.
 *
 * <ol>
 *   <li>Re-read the manifest and re-validate every PFB URL. Nothing from the validate route is
 *       trusted.
 *   <li>Download every PFB to a temporary folder, a few at a time. Downloads are done before all
 *       imports because the signed URLs may expire.
 *   <li>Run the per-PFB access check on each downloaded file.
 *   <li>Translate every file's base attributes, then every file's relations, one file at a time,
 *       into one sink. The sink is never shared between threads.
 *   <li>Send the one upsert, and delete the temporary folder whatever happened.
 * </ol>
 *
 * <p>Error messages name the step and the PFB's 1-based position in the manifest. Logs and messages
 * name a PFB by host and path only, never by its signed query string.
 */
@Component
public class PfbManifestQuartzJob extends PfbQuartzJob {

  /** Prefix name of each job's temporary folder; see {@link PfbManifestTempFileSweeper}. */
  public static final String TEMP_DIR_PREFIX = "importPfbManifest-";

  static final String JOB_ID = "jobId";

  private final Logger logger = LoggerFactory.getLogger(this.getClass());

  private final RecordSinkFactory recordSinkFactory;
  private final ImportDetailsRetriever importDetailsRetriever;
  private final ImportMetrics importMetrics;
  private final PfbManifestService pfbManifestService;
  private final int maxParallelDownloads;

  /**
   * Takes the same dependencies as {@link PfbQuartzJob}, so the shared PFB steps behave the same
   * here, plus the manifest service. The download cap is read from {@code
   * twds.data-import.pfb-manifest.max-parallel-downloads}. It defaults to 10 when that config is
   * missing, and is never below 1.
   *
   * @param pfbManifestService re-reads the manifest and re-checks its PFB URLs when the job runs
   */
  public PfbManifestQuartzJob(
      JobDao jobDao,
      RecordSourceFactory recordSourceFactory,
      RecordSinkFactory recordSinkFactory,
      BatchWriteService batchWriteService,
      ActivityLogger activityLogger,
      ObservationRegistry observationRegistry,
      ImportMetrics importMetrics,
      MultiCloudSnapshotSupportFactory snapshotSupportFactory,
      DataImportProperties dataImportProperties,
      ImportDetailsRetriever importDetailsRetriever,
      DrsService drsService,
      ProtectedDataSupport protectedDataSupport,
      PfbManifestService pfbManifestService) {
    super(
        jobDao,
        recordSourceFactory,
        recordSinkFactory,
        batchWriteService,
        activityLogger,
        observationRegistry,
        importMetrics,
        snapshotSupportFactory,
        dataImportProperties,
        importDetailsRetriever,
        drsService,
        protectedDataSupport);
    this.recordSinkFactory = recordSinkFactory;
    this.importDetailsRetriever = importDetailsRetriever;
    this.importMetrics = importMetrics;
    this.pfbManifestService = pfbManifestService;
    DataImportProperties.PfbManifestConfig config = dataImportProperties.getPfbManifest();
    this.maxParallelDownloads = config == null ? 10 : Math.max(1, config.getMaxParallelDownloads());
  }

  /**
   * Tags this job's metrics observation as a data import of type {@code PFBMANIFEST}, so its
   * metrics can be told apart from single-PFB imports.
   *
   * @param observation the observation {@link
   *     org.databiosphere.workspacedataservice.jobexec.QuartzJob} started for this run
   */
  @Override
  protected void annotateObservation(Observation observation) {
    observation.lowCardinalityKeyValue("jobType", DATA_IMPORT.toString());
    observation.lowCardinalityKeyValue("importType", PFBMANIFEST.toString());
  }

  /**
   * Quartz's entry point for this job. Puts the job ID into the logging MDC so every log line from
   * the import carries it, runs the import, then removes the ID. {@link
   * org.databiosphere.workspacedataservice.jobexec.QuartzJob} marks the job succeeded or, if this
   * throws, failed.
   *
   * @param jobId the import job's ID
   * @param context the Quartz context holding the job's data map (manifest URL, collection, token)
   */
  @Override
  protected void executeInternal(UUID jobId, JobExecutionContext context) {
    MDC.put(JOB_ID, jobId.toString());
    try {
      importManifest(jobId, context);
    } finally {
      MDC.remove(JOB_ID);
    }
  }

  /**
   * Runs the whole import: re-validate the manifest, download every PFB, check each PFB's access
   * requirements, translate every PFB into one record sink, then send the single upsert. The
   * temporary download folder is deleted whatever happens. Nothing reaches the workspace unless
   * every step succeeds.
   *
   * @param jobId the import job's ID; also names the temporary folder
   * @param context the Quartz context holding the job's data map
   * @throws PfbImportException if any step fails; the message names the step and the PFB
   */
  private void importManifest(UUID jobId, JobExecutionContext context) {
    JobDataMapReader jobData = JobDataMapReader.fromContext(context);
    URI manifestUrl = jobData.getURI(ARG_URL);
    ImportDetails details = importDetailsRetriever.fetch(jobId, jobData, PrefixStrategy.PFB);

    // 1. re-read the manifest and re-validate every PFB URL before downloading anything
    List<URI> pfbUrls = readManifest(manifestUrl);
    int total = pfbUrls.size();
    logger.info(
        "Manifest {} lists {} PFB(s) to import into collection {}",
        SignedUrls.redact(manifestUrl),
        total,
        details.collectionId());

    FileDownloadHelper downloads = createDownloadFolder(jobId);
    try {
      // 2. download every PFB before reading any of them; the signed URLs expire
      List<File> files =
          downloadAll(
              pfbUrls,
              maxParallelDownloads,
              (position, url) -> downloadOne(downloads, position, total, url));

      // 3. the per-PFB access check: auth domains and snapshot links
      for (int i = 0; i < total; i++) {
        int position = i + 1;
        try {
          applyImportRequirements(files.get(i).getPath(), pfbUrls.get(i), details.workspaceId());
        } catch (Exception e) {
          throw failure("check access requirements for", position, total, e);
        }
      }

      // 4. translate every PFB into one sink, base attributes first, then relations
      try (RecordSink recordSink = recordSinkFactory.buildRecordSink(details)) {
        BatchWriteResult result = BatchWriteResult.empty();
        for (ImportMode mode : List.of(BASE_ATTRIBUTES, RELATIONS)) {
          for (int i = 0; i < total; i++) {
            result.merge(translate(files.get(i), i + 1, total, mode, recordSink));
          }
        }
        importMetrics
            .recordUpsertDistributionSummary()
            .distributionSummary()
            .record(result.getTotalUpdatedCount());

        // 5. the single upsert
        logger.info(
            "Sending one upsert of {} record(s) from {} PFB(s)",
            result.getTotalUpdatedCount(),
            total);
        recordSink.success();
      }
    } catch (PfbImportException e) {
      throw e;
    } catch (Exception e) {
      throw new PfbImportException("Unable to complete PFB manifest import: " + e.getMessage(), e);
    } finally {
      // Finally perform the cleanup and delete the temp folder holding the downloaded mutliple PFBs
      downloads.deleteFileDirectory();
      logger.info("Deleted temporary folder for job {}", jobId);
    }
  }

  /**
   * Re-reads the manifest and re-checks the manifest URL and every PFB URL it lists. Nothing from
   * the earlier validate call is trusted, because the manifest could have changed since then. A
   * single disallowed URL fails the job before anything is downloaded.
   *
   * @param manifestUrl the signed URL of the manifest JSON
   * @return the PFB URLs, in manifest order
   * @throws PfbImportException if the manifest cannot be read, or any URL fails a check
   */
  private List<URI> readManifest(URI manifestUrl) {
    try {
      List<URI> pfbUrls = pfbManifestService.validateManifest(manifestUrl);
      pfbManifestService.validateFileUrls(pfbUrls);
      return pfbUrls;
    } catch (Exception e) {
      throw new PfbImportException("Unable to validate manifest: " + e.getMessage(), e);
    }
  }

  /**
   * Creates this job's temporary download folder, named {@value #TEMP_DIR_PREFIX} plus the job ID,
   * so that {@link PfbManifestTempFileSweeper} can find it if the application stops mid-import.
   *
   * @param jobId the import job's ID
   * @return a helper that downloads into the new folder and later deletes it
   * @throws PfbImportException if the folder cannot be created
   */
  private FileDownloadHelper createDownloadFolder(UUID jobId) {
    try {
      FileDownloadHelper helper = new FileDownloadHelper(TEMP_DIR_PREFIX + jobId);
      logger.info("Created temporary folder for job {}", jobId);
      return helper;
    } catch (IOException e) {
      throw new PfbImportException(
          "Unable to create temporary folder: " + e.getClass().getSimpleName(), e);
    }
  }

  /**
   * Downloads one PFB into the job's temporary folder, with the retries {@link FileDownloadHelper}
   * applies. Logs the start and end of the download using the URL's host and path only. Runs on a
   * download thread.
   *
   * @param downloads the job's download helper
   * @param position the PFB's 1-based position in the manifest
   * @param total how many PFBs the manifest lists
   * @param url the PFB's signed URL
   * @return the downloaded file
   * @throws PfbImportException if the download fails or the file is empty
   */
  private File downloadOne(FileDownloadHelper downloads, int position, int total, URI url) {
    String where = SignedUrls.redact(url);
    logger.info("Downloading PFB {} of {} from {}", position, total, where);
    File file;
    try {
      file =
          downloads.downloadFileFromURL(
              String.valueOf(position), url.toURL(), "pfb-" + position + "-");
    } catch (Exception e) {
      // FileDownloadHelper's messages are already redacted
      throw failure("download", position, total, e);
    }
    if (file == null) {
      throw new PfbImportException(
          "Unable to download PFB %d of %d: the file is empty".formatted(position, total));
    }
    logger.info("Downloaded PFB {} of {} ({} bytes)", position, total, file.length());
    return file;
  }

  /**
   * Runs one pass over one downloaded PFB, writing its records into the job's shared sink. Only the
   * job's own thread calls this, one file at a time, because the sink is not thread-safe.
   *
   * @param file the downloaded PFB
   * @param position the PFB's 1-based position in the manifest
   * @param total how many PFBs the manifest lists
   * @param mode which pass: base attributes or relations
   * @param recordSink the job's single sink; this method neither closes it nor sends it
   * @return how many records of each type were written
   * @throws PfbImportException if the PFB cannot be read or its records cannot be written
   */
  private BatchWriteResult translate(
      File file, int position, int total, ImportMode mode, RecordSink recordSink) {
    String pass = mode == BASE_ATTRIBUTES ? "base attributes" : "relations";
    logger.info("Translating {} from PFB {} of {}", pass, position, total);
    try {
      BatchWriteResult result = importPfb(file.getPath(), recordSink, mode);
      logger.info(
          "Translated {} record(s) of {} from PFB {} of {}",
          result.getTotalUpdatedCount(),
          pass,
          position,
          total);
      return result;
    } catch (Exception e) {
      throw failure("translate the " + pass + " of", position, total, e);
    }
  }

  /**
   * Builds the job's error for a failed step, naming the step and the PFB, e.g. "Unable to download
   * PFB 2 of 5: HTTP 403". The cause's message must already be free of signed query strings.
   *
   * @param step what was being done, phrased to follow "Unable to"
   * @param position the PFB's 1-based position in the manifest
   * @param total how many PFBs the manifest lists
   * @param e the cause
   * @return the exception to throw
   */
  private static PfbImportException failure(String step, int position, int total, Exception e) {
    return new PfbImportException(
        "Unable to %s PFB %d of %d: %s".formatted(step, position, total, e.getMessage()), e);
  }

  /** Downloads one PFB; {@code position} is its 1-based position in the manifest. */
  @FunctionalInterface
  interface Downloader {
    /**
     * Downloads one PFB.
     *
     * @param position the PFB's 1-based position in the manifest
     * @param url the PFB's signed URL
     * @return the downloaded file
     */
    File download(int position, URI url);
  }

  /**
   * Download every URL, at most {@code maxParallel} at a time, and return the files in manifest
   * order. The first failure to finish is rethrown at once, and the downloads still running are
   * cancelled. Each download thread gets a copy of the caller's logging MDC.
   *
   * @param urls the PFB URLs, in manifest order
   * @param maxParallel the most downloads to run at once
   * @param downloader downloads one PFB
   * @return the downloaded files, in the same order as {@code urls}
   * @throws PfbImportException or any other runtime exception the first failed download threw
   */
  static List<File> downloadAll(List<URI> urls, int maxParallel, Downloader downloader) {
    int threads = Math.max(1, Math.min(maxParallel, urls.size()));
    // carry the job's MDC (request id, job id) into the download threads
    Map<String, String> mdc = MDC.getCopyOfContextMap();
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    CompletionService<Integer> completion = new ExecutorCompletionService<>(executor);
    File[] files = new File[urls.size()];
    try {
      for (int i = 0; i < urls.size(); i++) {
        int index = i;
        completion.submit(
            () -> {
              if (mdc != null) {
                MDC.setContextMap(mdc);
              }
              try {
                files[index] = downloader.download(index + 1, urls.get(index));
                return index;
              } finally {
                MDC.clear();
              }
            });
      }
      for (int i = 0; i < urls.size(); i++) {
        completion.take().get();
      }
      return List.of(files);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof RuntimeException runtime) {
        throw runtime;
      }
      throw new PfbImportException("Unable to download PFBs: " + e.getCause(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PfbImportException("Interrupted while downloading PFBs", e);
    } finally {
      executor.shutdownNow();
    }
  }
}
