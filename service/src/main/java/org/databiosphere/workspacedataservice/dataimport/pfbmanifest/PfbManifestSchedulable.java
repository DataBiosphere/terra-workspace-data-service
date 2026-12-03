package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum.PFBMANIFEST;

import java.io.Serializable;
import java.util.Map;
import org.databiosphere.workspacedataservice.shared.model.Schedulable;

public class PfbManifestSchedulable extends Schedulable {

  public PfbManifestSchedulable(
      String name, String description, Map<String, Serializable> arguments) {
    super(PFBMANIFEST.name(), name, PfbManifestQuartzJob.class, description, arguments);
  }
}
