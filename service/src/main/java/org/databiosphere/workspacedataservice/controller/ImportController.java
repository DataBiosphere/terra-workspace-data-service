package org.databiosphere.workspacedataservice.controller;

import java.net.URI;
import java.util.UUID;
import org.databiosphere.workspacedataservice.annotations.DeploymentMode.ControlPlane;
import org.databiosphere.workspacedataservice.annotations.DeploymentMode.DataPlane;
import org.databiosphere.workspacedataservice.dataimport.ImportValidator;
import org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestService;
import org.databiosphere.workspacedataservice.generated.GenericJobServerModel;
import org.databiosphere.workspacedataservice.generated.ImportApi;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ValidateImportResponseServerModel;
import org.databiosphere.workspacedataservice.sam.SamDao;
import org.databiosphere.workspacedataservice.sam.TokenContextUtil;
import org.databiosphere.workspacedataservice.service.ImportService;
import org.databiosphere.workspacedataservice.service.PermissionService;
import org.databiosphere.workspacedataservice.shared.model.CollectionId;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;

@DataPlane
@ControlPlane
@RestController
public class ImportController implements ImportApi {
  private final ImportService importService;
  private final PermissionService permissionService;
  private final PfbManifestService pfbManifestService;
  private final ImportValidator importValidator;
  private final SamDao samDao;

  public ImportController(
      ImportService importService,
      PermissionService permissionService,
      PfbManifestService pfbManifestService,
      ImportValidator importValidator,
      SamDao samDao) {
    this.importService = importService;
    this.permissionService = permissionService;
    this.pfbManifestService = pfbManifestService;
    this.importValidator = importValidator;
    this.samDao = samDao;
  }

  @Override
  public ResponseEntity<GenericJobServerModel> importV1(
      UUID instanceUuid, ImportRequestServerModel importRequest) {
    // A workspace has been specified
    permissionService.requireWritePermission(CollectionId.of(instanceUuid));
    GenericJobServerModel importJob = importService.createImport(instanceUuid, importRequest);
    return new ResponseEntity<>(importJob, HttpStatus.ACCEPTED);
  }

  @Override
  public ResponseEntity<ValidateImportResponseServerModel> preprocessValidationV1(
      ImportRequestServerModel importRequest) {
    // There is no workspace yet, so no permission to check. Require a signed-in Terra user
    // instead: Sam rejects a missing or invalid token, which cWDS returns as 401.
    samDao.getUserId(TokenContextUtil.getToken());

    URI url = importRequest.getUrl();
    switch (importRequest.getType()) {
      case PFBMANIFEST ->
          // the URL checks, then read the manifest and check what it lists
          pfbManifestService.validateManifest(url);
      default ->
          // the URL checks only; the checks that need a workspace run on import
          importValidator.validateImportUrl(url, importRequest.getType());
    }
    return ResponseEntity.ok(new ValidateImportResponseServerModel(url));
  }
}
