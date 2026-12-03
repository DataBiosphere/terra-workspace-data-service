package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import java.io.Serial;
import java.net.URI;
import org.databiosphere.workspacedataservice.dataimport.ImportJobInput;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;

/** Input for a PFB manifest import. The URI is the manifest's URL, not a PFB's. */
public class PfbManifestJobInput extends ImportJobInput {

  @Serial private static final long serialVersionUID = 0L;

  public PfbManifestJobInput(URI uri, PfbManifestImportOptions options) {
    super(uri, TypeEnum.PFBMANIFEST, options);
  }

  public static PfbManifestJobInput from(ImportRequestServerModel importRequest) {
    return new PfbManifestJobInput(
        importRequest.getUrl(), PfbManifestImportOptions.from(importRequest.getOptions()));
  }
}
