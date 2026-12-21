package org.databiosphere.workspacedataservice.controller;

import java.util.List;
import java.util.UUID;
import org.databiosphere.workspacedataservice.annotations.DeploymentMode.ControlPlane;
import org.databiosphere.workspacedataservice.annotations.DeploymentMode.DataPlane;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.dataimport.ImportSourcesConverter;
import org.databiosphere.workspacedataservice.generated.GenericJobServerModel;
import org.databiosphere.workspacedataservice.generated.ImportApi;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportSourceGroupServerModel;
import org.databiosphere.workspacedataservice.generated.ImportUrlSourceServerModel;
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
  // twds.data-import is bound once at startup (from the packaged application*.yml, or the file
  // given by SPRING_CONFIG_ADDITIONAL_LOCATION), so the converted lists are computed once.
  private final List<ImportUrlSourceServerModel> allowedHosts;
  private final List<ImportSourceGroupServerModel> sources;

  public ImportController(
      ImportService importService,
      PermissionService permissionService,
      DataImportProperties dataImportProperties) {
    this.importService = importService;
    this.permissionService = permissionService;
    this.allowedHosts = ImportSourcesConverter.convertAllowedHosts(dataImportProperties);
    this.sources = ImportSourcesConverter.convertSources(dataImportProperties);
  }

  @Override
  public ResponseEntity<GenericJobServerModel> importV1(
      UUID instanceUuid, ImportRequestServerModel importRequest) {
    permissionService.requireWritePermission(CollectionId.of(instanceUuid));
    GenericJobServerModel importJob = importService.createImport(instanceUuid, importRequest);
    return new ResponseEntity<>(importJob, HttpStatus.ACCEPTED);
  }

  @Override
  public ResponseEntity<List<ImportUrlSourceServerModel>> importAllowedHostsV1() {
    return new ResponseEntity<>(allowedHosts, HttpStatus.OK);
  }

  @Override
  public ResponseEntity<List<ImportSourceGroupServerModel>> importSourcesV1() {
    return new ResponseEntity<>(sources, HttpStatus.OK);
  }
}
