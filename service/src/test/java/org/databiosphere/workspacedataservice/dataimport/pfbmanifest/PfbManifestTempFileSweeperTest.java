package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestQuartzJob.TEMP_DIR_PREFIX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PfbManifestTempFileSweeperTest {
  @TempDir Path tempDir;

  @Test
  void deletesOnlyLeftoverJobFolders() throws IOException {
    Path leftover = Files.createDirectory(tempDir.resolve(TEMP_DIR_PREFIX + "job-1-123"));
    Files.writeString(leftover.resolve("pfb-1-x-download"), "data");
    Path otherLeftover = Files.createDirectory(tempDir.resolve(TEMP_DIR_PREFIX + "job-2-456"));
    Path unrelatedFolder = Files.createDirectory(tempDir.resolve("tdr-import-789"));
    Path fileWithThePrefix = Files.createFile(tempDir.resolve(TEMP_DIR_PREFIX + "not-a-folder"));

    int deleted = sweeper(true).sweep(tempDir);

    assertEquals(2, deleted);
    assertFalse(Files.exists(leftover));
    assertFalse(Files.exists(otherLeftover));
    assertTrue(Files.exists(unrelatedFolder));
    assertTrue(Files.exists(fileWithThePrefix));
  }

  @Test
  void turnedOffInConfigDeletesNothing() throws IOException {
    Path leftover = Files.createDirectory(tempDir.resolve(TEMP_DIR_PREFIX + "job-1-123"));

    int deleted = sweeper(false).sweepIfEnabled(tempDir);

    assertEquals(0, deleted);
    assertTrue(Files.exists(leftover));
  }

  @Test
  void turnedOnInConfigDeletesLeftovers() throws IOException {
    Path leftover = Files.createDirectory(tempDir.resolve(TEMP_DIR_PREFIX + "job-1-123"));

    int deleted = sweeper(true).sweepIfEnabled(tempDir);

    assertEquals(1, deleted);
    assertFalse(Files.exists(leftover));
  }

  @Test
  void onByDefault() throws IOException {
    Path leftover = Files.createDirectory(tempDir.resolve(TEMP_DIR_PREFIX + "job-1-123"));

    int deleted =
        new PfbManifestTempFileSweeper(new DataImportProperties()).sweepIfEnabled(tempDir);

    assertEquals(1, deleted);
    assertFalse(Files.exists(leftover));
  }

  @Test
  void aMissingTempDirIsNotAnError() {
    assertEquals(0, sweeper(true).sweep(tempDir.resolve("missing")));
  }

  private static PfbManifestTempFileSweeper sweeper(boolean enabled) {
    DataImportProperties properties = new DataImportProperties();
    DataImportProperties.PfbManifestConfig config = new DataImportProperties.PfbManifestConfig();
    config.setDeleteTempFoldersOnStartup(enabled);
    properties.setPfbManifest(config);
    return new PfbManifestTempFileSweeper(properties);
  }
}
