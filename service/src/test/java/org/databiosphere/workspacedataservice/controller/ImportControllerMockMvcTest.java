package org.databiosphere.workspacedataservice.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.databiosphere.workspacedataservice.TestUtils;
import org.databiosphere.workspacedataservice.dao.WorkspaceRepository;
import org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestService;
import org.databiosphere.workspacedataservice.generated.CollectionServerModel;
import org.databiosphere.workspacedataservice.generated.GenericJobServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.service.CollectionService;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.databiosphere.workspacedataservice.shared.model.CollectionId;
import org.databiosphere.workspacedataservice.shared.model.WorkspaceId;
import org.databiosphere.workspacedataservice.workspace.WorkspaceDataTableType;
import org.databiosphere.workspacedataservice.workspace.WorkspaceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MvcResult;

@ActiveProfiles(profiles = {"mock-instance-dao", "mock-sam"})
@DirtiesContext
@TestPropertySource(properties = "twds.data-import.connectivity-check-enabled=false")
class ImportControllerMockMvcTest extends MockMvcTestBase {

  @Autowired private CollectionService collectionService;
  @Autowired NamedParameterJdbcTemplate namedTemplate;
  @Autowired WorkspaceRepository workspaceRepository;
  @MockitoBean PfbManifestService pfbManifestService;

  private static final URI MANIFEST_URL =
      URI.create("https://gen3-export.s3.amazonaws.com/exports/abc/manifest.json?X-Amz-Sig=m");

  @AfterEach
  void afterEach() {
    TestUtils.cleanAllCollections(collectionService, namedTemplate);
    TestUtils.cleanAllWorkspaces(namedTemplate);
  }

  @Test
  void smokeTestCreateImport() throws Exception {
    WorkspaceId workspaceId = WorkspaceId.of(UUID.randomUUID());

    // create the workspace record
    workspaceRepository.save(
        new WorkspaceRecord(workspaceId, WorkspaceDataTableType.WDS, /* newFlag= */ true));
    CollectionServerModel collection = collectionService.save(workspaceId, "name", "description");
    CollectionId collectionId = CollectionId.of(collection.getId());
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(
            ImportRequestServerModel.TypeEnum.PFB,
            new URI("https://anvil.gi.ucsc.edu/testcontainer/file"));

    // calling the API should result in 201 Created
    MvcResult mvcResult =
        mockMvc
            .perform(
                post("/{instanceUuid}/import/v1", collectionId)
                    .content(toJson(importRequest))
                    .contentType(MediaType.APPLICATION_JSON))
            .andExpect(status().isAccepted())
            .andReturn();

    // and the API response should be a valid GenericJobServerModel
    assertDoesNotThrow(() -> fromJson(mvcResult, GenericJobServerModel.class));
  }

  @Test
  void validateImportReturns200WithTheManifestUrl() throws Exception {
    when(pfbManifestService.validateManifest(MANIFEST_URL))
        .thenReturn(List.of(URI.create("https://gen3-export.s3.amazonaws.com/part-1.avro")));

    mockMvc
        .perform(
            post("/import/v1/validate")
                .content(toJson(new ImportRequestServerModel(TypeEnum.PFBMANIFEST, MANIFEST_URL)))
                .contentType(MediaType.APPLICATION_JSON))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.url", is(MANIFEST_URL.toString())));

    verify(pfbManifestService).validateManifest(MANIFEST_URL);
  }

  @Test
  void validateImportReturns400WithTheReason() throws Exception {
    when(pfbManifestService.validateManifest(MANIFEST_URL))
        .thenThrow(new ValidationException("Manifest lists no PFB files."));

    mockMvc
        .perform(
            post("/import/v1/validate")
                .content(toJson(new ImportRequestServerModel(TypeEnum.PFBMANIFEST, MANIFEST_URL)))
                .contentType(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest())
        // the message reaches the client through Spring's error page (include-message: always),
        // which MockMvc does not render; check the exception that produced the 400 instead
        .andExpect(
            result ->
                assertThat(result.getResolvedException())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage("Manifest lists no PFB files."));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{}",
        "{\"url\": \"https://anvil.gi.ucsc.edu/file.pfb\"}",
        "{\"type\": \"PFBMANIFEST\"}",
        "{\"type\": \"NOTATYPE\", \"url\": \"https://anvil.gi.ucsc.edu/file.pfb\"}"
      })
  void validateImportRequiresAKnownTypeAndAUrl(String body) throws Exception {
    mockMvc
        .perform(post("/import/v1/validate").content(body).contentType(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());

    verify(pfbManifestService, never()).validateManifest(any());
  }

  @Test
  void validateImportOfAPfbRunsOnlyTheUrlChecks() throws Exception {
    // anvil.gi.ucsc.edu is in the default allowed-hosts
    URI pfbUrl = URI.create("https://anvil.gi.ucsc.edu/testcontainer/file.pfb");

    mockMvc
        .perform(
            post("/import/v1/validate")
                .content(toJson(new ImportRequestServerModel(TypeEnum.PFB, pfbUrl)))
                .contentType(MediaType.APPLICATION_JSON))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.url", is(pfbUrl.toString())));

    verify(pfbManifestService, never()).validateManifest(any());
  }

  @Test
  void validateImportOfAPfbOnADisallowedHostIs400() throws Exception {
    mockMvc
        .perform(
            post("/import/v1/validate")
                .content(
                    toJson(
                        new ImportRequestServerModel(
                            TypeEnum.PFB, URI.create("https://evil.example.com/file.pfb"))))
                .contentType(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest())
        .andExpect(
            result ->
                assertThat(result.getResolvedException())
                    .hasMessage("Files may not be imported from evil.example.com."));
  }
}
