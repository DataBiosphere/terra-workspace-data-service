package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestQuartzJob.TEMP_DIR_PREFIX;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.commons.io.FileUtils;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * At startup, deletes the temporary folders that PFB manifest imports left behind when the
 * application stopped mid-import. Each job deletes its own folder when it ends, so a folder only
 * survives a crash or a forced shutdown. Quartz keeps jobs in memory, so no import can be running
 * when the application starts, and every such folder is safe to delete.
 *
 * <p>Turn it off with {@code twds.data-import.pfb-manifest.delete-temp-folders-on-startup: false}.
 */
@Component
public class PfbManifestTempFileSweeper {
  private static final Logger logger = LoggerFactory.getLogger(PfbManifestTempFileSweeper.class);

  private final boolean enabled;

  /**
   * Reads whether to run from {@code twds.data-import.pfb-manifest.delete-temp-folders-on-startup}.
   * When that config is missing, it runs.
   *
   * @param dataImportProperties the data import config
   */
  public PfbManifestTempFileSweeper(DataImportProperties dataImportProperties) {
    DataImportProperties.PfbManifestConfig config = dataImportProperties.getPfbManifest();
    this.enabled = config == null || config.isDeleteTempFoldersOnStartup();
  }

  /**
   * Once the application is ready, deletes the leftover folders in the system temp directory,
   * unless the config turns this off.
   */
  @EventListener(ApplicationReadyEvent.class)
  public void onApplicationReady() {
    sweepIfEnabled(Path.of(System.getProperty("java.io.tmpdir")));
  }

  /**
   * As {@link #sweep(Path)}, if the config turns it on.
   *
   * @param tempDir the directory to clean up
   * @return how many folders were deleted; 0 when turned off
   */
  int sweepIfEnabled(Path tempDir) {
    if (!enabled) {
      logger.info("Not deleting leftover PFB manifest import folders: turned off in config");
      return 0;
    }
    return sweep(tempDir);
  }

  /** Delete every folder directly under {@code tempDir} whose name starts with the job prefix. */
  int sweep(Path tempDir) {
    int deleted = 0;
    try (DirectoryStream<Path> leftovers =
        Files.newDirectoryStream(
            tempDir,
            path ->
                Files.isDirectory(path)
                    && path.getFileName().toString().startsWith(TEMP_DIR_PREFIX))) {
      for (Path leftover : leftovers) {
        try {
          FileUtils.deleteDirectory(leftover.toFile());
          deleted++;
        } catch (IOException e) {
          logger.warn("Unable to delete leftover folder {}: {}", leftover, e.getMessage());
        }
      }
    } catch (IOException e) {
      logger.warn(
          "Unable to list {} for leftover PFB manifest folders: {}", tempDir, e.getMessage());
    }
    if (deleted > 0) {
      logger.info("Deleted {} leftover PFB manifest import folder(s)", deleted);
    }
    return deleted;
  }
}
