package org.databiosphere.workspacedataservice.dataimport;

import java.net.URI;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.shared.model.WorkspaceId;

public interface ImportValidator {
  void validateImport(ImportRequestServerModel importRequest, WorkspaceId destinationWorkspaceId);

  /**
   * URL-only checks: absolute URL, a scheme supported for the import type, allowed host or source
   * pattern, and the optional connectivity check. Does not require a workspace, so it is safe to
   * call before a workspace has been chosen.
   *
   * @param importUrl the URL to check
   * @param importType the kind of file the URL points at; decides which URL schemes are allowed
   */
  void validateImportUrl(URI importUrl, TypeEnum importType);
}
