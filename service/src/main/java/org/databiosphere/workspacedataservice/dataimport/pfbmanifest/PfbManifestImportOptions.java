package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import java.util.Map;
import org.databiosphere.workspacedataservice.dataimport.ImportOptions;

/** Options for a PFB manifest import. There are none yet. */
public record PfbManifestImportOptions() implements ImportOptions {
  public static PfbManifestImportOptions from(Map<String, Object> options) {
    return new PfbManifestImportOptions();
  }
}
