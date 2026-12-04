package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import java.net.URI;
import java.util.List;
import org.databiosphere.workspacedataservice.dataimport.ImportValidator;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.springframework.stereotype.Service;

/**
 * Validation for a manifest JSON that lists several PFB files. Used before a workspace is chosen
 * (the {@code /import/v1/validate} route), and again by the batch import job, which trusts nothing
 * from that earlier call.
 *
 * <p>Only the URL checks run here ({@link ImportValidator#validateImportUrl}). The checks that need
 * a workspace — protected, private and auth-domain requirements — run when the import request names
 * one.
 */
@Service
public class PfbManifestService {
  private final ImportValidator importValidator;
  private final PfbManifestReader manifestReader;

  public PfbManifestService(ImportValidator importValidator, PfbManifestReader manifestReader) {
    this.importValidator = importValidator;
    this.manifestReader = manifestReader;
  }

  /**
   * Check the manifest URL, read the manifest, and return the PFB URLs it lists.
   *
   * @throws ValidationException if the URL is not allowed, or the manifest cannot be read or does
   *     not list at least one URL
   */
  public List<URI> validateManifest(URI manifestUrl) {
    importValidator.validateImportUrl(manifestUrl, TypeEnum.PFBMANIFEST);
    return manifestReader.read(manifestUrl);
  }

  /**
   * Check every PFB URL a manifest lists with the same URL checks as the manifest itself (https
   * only, as for {@code PFBMANIFEST}). Stops at the first failure, naming the entry's 1-based
   * position in the manifest.
   */
  public void validateFileUrls(List<URI> fileUrls) {
    for (int i = 0; i < fileUrls.size(); i++) {
      try {
        importValidator.validateImportUrl(fileUrls.get(i), TypeEnum.PFBMANIFEST);
      } catch (ValidationException e) {
        throw new ValidationException("Manifest entry %d: %s".formatted(i + 1, e.getMessage()), e);
      }
    }
  }
}
