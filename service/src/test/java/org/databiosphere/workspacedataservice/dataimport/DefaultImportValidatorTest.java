package org.databiosphere.workspacedataservice.dataimport;

import static java.util.Collections.emptyList;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatExceptionOfType;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.broadinstitute.dsde.workbench.client.sam.model.RolesAndActions;
import org.broadinstitute.dsde.workbench.client.sam.model.UserResourcesResponse;
import org.databiosphere.workspacedataservice.common.ControlPlaneTestBase;
import org.databiosphere.workspacedataservice.config.DataImportProperties.ImportSourceConfig;
import org.databiosphere.workspacedataservice.config.DrsImportProperties;
import org.databiosphere.workspacedataservice.dataimport.protecteddatasupport.ProtectedDataSupport;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.sam.SamDao;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.databiosphere.workspacedataservice.shared.model.WorkspaceId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

@SpringBootTest
class DefaultImportValidatorTest extends ControlPlaneTestBase {
  static String authDomain = UUID.randomUUID().toString();

  @TestConfiguration
  static class DefaultImportValidatorTestConfiguration {
    @Bean
    @Primary
    DefaultImportValidator getDefaultImportValidatorForTest(
        ProtectedDataSupport protectedDataSupport,
        SamDao samDao,
        DrsImportProperties drsImportProperties) {
      when(drsImportProperties.getAllowedHosts())
          .thenReturn(List.of("repo-prod\\.prod\\.sagebase\\.org"));
      return new DefaultImportValidator(
          protectedDataSupport,
          samDao,
          /* allowedHttpsHosts */ Set.of(
              Pattern.compile(".*\\.terra\\.bio"),
              Pattern.compile("pdc-pfb-files\\.s3\\.amazonaws.com")),
          /* sources */ List.of(
              new ImportSourceConfig(
                  /* urls */ List.of(Pattern.compile("authdomain\\.pfb")),
                  /* requirePrivateWorkspace */ false,
                  /* requireProtectedDataPolicy */ false,
                  /* requiredAuthDomainGroups */ List.of(authDomain),
                  /* alwaysApplyAuthDomains */ true),
              new ImportSourceConfig(
                  /* urls */ List.of(Pattern.compile("protected\\.pfb")),
                  /* requirePrivateWorkspace */ false,
                  /* requireProtectedDataPolicy */ true,
                  /* requiredAuthDomainGroups */ List.of(),
                  /* alwaysApplyAuthDomains */ true),
              new ImportSourceConfig(
                  /* urls */ List.of(Pattern.compile("private\\.pfb")),
                  /* requirePrivateWorkspace */ true,
                  /* requireProtectedDataPolicy */ false,
                  /* requiredAuthDomainGroups */ List.of(),
                  /* alwaysApplyAuthDomains */ true),
              new ImportSourceConfig(
                  /* urls */ List.of(
                      Pattern.compile(
                          "^https:\\/\\/storage\\.googleapis\\.com/datarepo-.*-snapshot-export-bucket")),
                  /* requirePrivateWorkspace */ false,
                  /* requireProtectedDataPolicy */ false,
                  /* requiredAuthDomainGroups */ List.of(),
                  /* alwaysApplyAuthDomains */ true),
              new ImportSourceConfig(
                  /* urls */ List.of(Pattern.compile("special-case\\.pfb")),
                  /* requirePrivateWorkspace */ false,
                  /* requireProtectedDataPolicy */ false,
                  /* requiredAuthDomainGroups */ List.of("an-auth-domain"),
                  /* alwaysApplyAuthDomains */ false)),
          /* allowedRawlsBucket */ "test-bucket",
          new NoopConnectivityChecker(),
          drsImportProperties);
    }
  }

  @MockitoBean ProtectedDataSupport protectedDataSupport;

  @MockitoBean SamDao samDao;

  @MockitoBean DrsImportProperties drsImportProperties;

  @Autowired DefaultImportValidator importValidator;

  private static final WorkspaceId destinationWorkspaceId = WorkspaceId.of(UUID.randomUUID());

  @Test
  void requiresHttpsImportUrls() {
    // Arrange
    URI importUri =
        URI.create("http://teststorageaccount.blob.core.windows.net/testcontainer/file");
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    // Act/Assert
    ValidationException err =
        assertThrows(
            ValidationException.class,
            () -> importValidator.validateImport(importRequest, destinationWorkspaceId));
    assertEquals("Files may not be imported from http URLs.", err.getMessage());
  }

  @Test
  void rejectsRelativeUrls() {
    // Arrange
    URI importUri = URI.create("/path/to/file");
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    // Act/Assert
    ValidationException err =
        assertThrows(
            ValidationException.class,
            () -> importValidator.validateImport(importRequest, destinationWorkspaceId));
    assertEquals("Invalid import URL.", err.getMessage());
  }

  @Test
  void rejectsFileImportUrls() {
    // Arrange
    URI importUri = URI.create("file:///path/to/file");
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    // Act/Assert
    ValidationException err =
        assertThrows(
            ValidationException.class,
            () -> importValidator.validateImport(importRequest, destinationWorkspaceId));
    assertEquals("Files may not be imported from file URLs.", err.getMessage());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "https://files.terra.bio/file",
        "https://pdc-pfb-files.s3.amazonaws.com/file",
        "drs://repo-prod.prod.sagebase.org/file"
      })
  void allowsImportsFromConfiguredSources(String sourceUrl) {
    // Arrange
    URI importUri = URI.create(sourceUrl);
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    // Act/Assert
    assertDoesNotThrow(() -> importValidator.validateImport(importRequest, destinationWorkspaceId));
  }

  @Test
  void allowsImportsFromIdentifiedBuckets() {
    // Arrange
    URI importUri =
        URI.create("https://storage.googleapis.com/datarepo-a1b2c3d4-snapshot-export-bucket/file");
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    // Act/Assert
    assertDoesNotThrow(() -> importValidator.validateImport(importRequest, destinationWorkspaceId));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        // Azure
        "https://teststorageaccount.blob.core.windows.net/testcontainer/file",
        // GCP
        "https://storage.googleapis.com/testbucket/file",
        // AWS
        "https://s3.amazonaws.com/testbucket/file",
        "https://testbucket.s3.amazonaws.com/file",
        "https://nih-nhlbi-biodata-catalyst-test.s3.amazonaws.com/file.avro",
        "https://example.com/file"
      })
  void rejectsImportsFromOtherSources(String sourceUrl) {
    // Arrange
    URI importUri = URI.create(sourceUrl);
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    // Act/Assert
    ValidationException err =
        assertThrows(
            ValidationException.class,
            () -> importValidator.validateImport(importRequest, destinationWorkspaceId));
    assertTrue(err.getMessage().contains("Files may not be imported from"));
  }

  @Test
  void acceptsGsUrlsWithMatchingWorkspaceIdForRawlsJsonImports() {
    // Arrange
    URI importUri =
        URI.create("gs://test-bucket/to-cwds/%s/random.json".formatted(destinationWorkspaceId));
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(TypeEnum.RAWLSJSON, importUri);

    // Act/Assert
    assertDoesNotThrow(() -> importValidator.validateImport(importRequest, destinationWorkspaceId));
  }

  @Test
  void rejectsGsUrlsWithCorrectBucketAndWorkspaceButUnexpectedFormat() {
    // Arrange
    URI importUri =
        URI.create("gs://test-bucket/random/%s/random.json".formatted(destinationWorkspaceId));
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(TypeEnum.RAWLSJSON, importUri);

    // Act/Assert
    assertThatExceptionOfType(ValidationException.class)
        .isThrownBy(() -> importValidator.validateImport(importRequest, destinationWorkspaceId))
        .withMessageContaining("/to-cwds/%s/".formatted(destinationWorkspaceId));
  }

  @Test
  void rejectGsUrlsWithMismatchingBucketForJsonImports() {
    // Arrange
    URI importUri =
        URI.create("gs://rando-bucket/to-cwds/%s/random.json".formatted(destinationWorkspaceId));
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(TypeEnum.RAWLSJSON, importUri);

    // Act/Assert
    assertThatExceptionOfType(ValidationException.class)
        .isThrownBy(
            () -> importValidator.validateImport(importRequest, WorkspaceId.of(UUID.randomUUID())))
        .withMessageContaining("Files may not be imported from rando-bucket.");
  }

  @Test
  void rejectsGsUrlsWithMismatchingWorkspaceId() {
    // Arrange
    UUID otherWorkspaceId = UUID.randomUUID();
    URI importUri =
        URI.create(
            "gs://test-bucket/to-cwds/%s/other-workspace-import.json".formatted(otherWorkspaceId));
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(TypeEnum.RAWLSJSON, importUri);

    // Act/Assert
    assertThatExceptionOfType(ValidationException.class)
        .isThrownBy(() -> importValidator.validateImport(importRequest, destinationWorkspaceId))
        .withMessageContaining("/to-cwds/%s/".formatted(destinationWorkspaceId));
  }

  @Test
  void addsAuthDomains() {
    // Arrange
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(
            TypeEnum.PFB, URI.create("https://files.terra.bio/authdomain.pfb"));

    // Act
    importValidator.validateImport(importRequest, destinationWorkspaceId);

    // Assert
    verify(protectedDataSupport)
        .addAuthDomainGroupsToWorkspace(destinationWorkspaceId, List.of(authDomain));
  }

  // If specified to defer, do not add auth domains at validation time
  @Test
  void doesNotAddAuthDomainsIfDeferred() {
    // Arrange
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(
            TypeEnum.PFB, URI.create("https://files.terra.bio/special-case.pfb"));

    // Act
    importValidator.validateImport(importRequest, destinationWorkspaceId);

    // Assert
    verify(protectedDataSupport, never()).addAuthDomainGroupsToWorkspace(any(), any());
  }

  @ParameterizedTest
  @MethodSource("requireProtectedWorkspacesForImportsFromConfiguredSourcesTestCases")
  void requireProtectedWorkspacesForImportsFromConfiguredSources(
      URI importUri, boolean workspaceSupportsProtectedDataPolicy, boolean shouldAllowImport) {
    // Arrange
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    when(protectedDataSupport.workspaceSupportsProtectedDataPolicy(destinationWorkspaceId))
        .thenReturn(workspaceSupportsProtectedDataPolicy);

    // Act
    if (shouldAllowImport) {
      importValidator.validateImport(importRequest, destinationWorkspaceId);
    } else {
      ValidationException err =
          assertThrows(
              ValidationException.class,
              () -> importValidator.validateImport(importRequest, destinationWorkspaceId));
      assertEquals(
          "Data from this source can only be imported into a protected workspace.",
          err.getMessage());
    }
  }

  static Stream<Exception> connectivityExceptions() {
    return Stream.of(
        new SSLHandshakeException("Unit test intentional failure"),
        new HttpClientErrorException(HttpStatus.FORBIDDEN, "Unit test intentional failure"),
        new HttpServerErrorException(
            HttpStatus.INTERNAL_SERVER_ERROR, "Unit test intentional failure"),
        new ValidationException("Unit test intentional failure"));
  }

  @ParameterizedTest(name = "fails validation if connection throws {0}")
  @MethodSource("connectivityExceptions")
  void connectionFailureInvalidates(Exception ex) throws IOException {
    // mock connectivity checker that throws an error
    ConnectivityChecker mockConnectivityChecker = mock(ConnectivityChecker.class);
    when(mockConnectivityChecker.validateConnectivity(any(URI.class))).thenThrow(ex);

    // validator that uses the mock connectivity checker
    ImportValidator validator =
        new DefaultImportValidator(
            protectedDataSupport,
            samDao,
            /* allowedHttpsHosts */ Set.of(Pattern.compile(".*\\.terra\\.bio")),
            /* sources */ List.of(
                new ImportSourceConfig(
                    /* urls */ List.of(
                        Pattern.compile(
                            "^https:\\/\\/storage\\.googleapis\\.com/datarepo-.*-snapshot-export-bucket")),
                    /* requirePrivateWorkspace */ false,
                    /* requireProtectedDataPolicy */ false,
                    /* requiredAuthDomainGroups */ List.of(),
                    /* alwaysApplyAuthDomains */ true)),
            /* allowedRawlsBucket */ "test-bucket",
            mockConnectivityChecker,
            drsImportProperties);

    URI importUri = URI.create("https://127.0.0.1/unit-test");
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    assertThrows(
        ValidationException.class,
        () -> validator.validateImport(importRequest, destinationWorkspaceId));
  }

  static Stream<Arguments> requireProtectedWorkspacesForImportsFromConfiguredSourcesTestCases() {
    URI protectedImport = URI.create("https://files.terra.bio/protected.pfb");
    URI unprotectedImport = URI.create("https://files.terra.bio/file.pfb");

    return Stream.of(
        Arguments.of(
            /* importUri */ protectedImport,
            /* workspaceSupportsProtectedDataPolicy */ false,
            /* shouldAllowImport */ false),
        Arguments.of(
            /* importUri */ protectedImport,
            /* workspaceSupportsProtectedDataPolicy */ true,
            /* shouldAllowImport */ true),
        Arguments.of(
            /* importUri */ unprotectedImport,
            /* workspaceSupportsProtectedDataPolicy */ false,
            /* shouldAllowImport */ true),
        Arguments.of(
            /* importUri */ protectedImport,
            /* workspaceSupportsProtectedDataPolicy */ true,
            /* shouldAllowImport */ true));
  }

  @ParameterizedTest
  @MethodSource("requirePrivateWorkspacesForImportsFromConfiguredSourcesTestCases")
  void requirePrivateWorkspacesForImportsFromConfiguredSources(
      URI importUri,
      List<UserResourcesResponse> workspaceResourcesAndPolicies,
      boolean shouldAllowImport) {
    // Arrange
    ImportRequestServerModel importRequest = new ImportRequestServerModel(TypeEnum.PFB, importUri);

    when(samDao.listWorkspaceResourcesAndPolicies()).thenReturn(workspaceResourcesAndPolicies);

    // Act
    if (shouldAllowImport) {
      importValidator.validateImport(importRequest, destinationWorkspaceId);
    } else {
      ValidationException err =
          assertThrows(
              ValidationException.class,
              () -> importValidator.validateImport(importRequest, destinationWorkspaceId));
      assertEquals(
          "Data from this source cannot be imported into a public workspace.", err.getMessage());
    }
  }

  static Stream<Arguments> requirePrivateWorkspacesForImportsFromConfiguredSourcesTestCases() {
    URI privateImport = URI.create("https://files.terra.bio/private.pfb");
    URI otherImport = URI.create("https://files.terra.bio/file.pfb");

    UserResourcesResponse publicWorkspaceResourcesAndPolicies =
        buildUserResourcesResponse(destinationWorkspaceId.id());
    publicWorkspaceResourcesAndPolicies.getPublic().setRoles(List.of("reader"));

    UserResourcesResponse privateWorkspaceResourcesAndPolicies =
        buildUserResourcesResponse(destinationWorkspaceId.id());

    return Stream.of(
        Arguments.of(
            /* importUri */ privateImport,
            /* workspaceResourcesAndPolicies */ List.of(publicWorkspaceResourcesAndPolicies),
            /* shouldAllowImport */ false),
        Arguments.of(
            /* importUri */ privateImport,
            /* workspaceResourcesAndPolicies */ List.of(privateWorkspaceResourcesAndPolicies),
            /* shouldAllowImport */ true),
        Arguments.of(
            /* importUri */ otherImport,
            /* workspaceResourcesAndPolicies */ List.of(publicWorkspaceResourcesAndPolicies),
            /* shouldAllowImport */ true),
        Arguments.of(
            /* importUri */ otherImport,
            /* workspaceResourcesAndPolicies */ List.of(privateWorkspaceResourcesAndPolicies),
            /* shouldAllowImport */ true));
  }

  private static UserResourcesResponse buildUserResourcesResponse(UUID resourceId) {
    UserResourcesResponse userResourcesResponse = new UserResourcesResponse();
    userResourcesResponse.setResourceId(resourceId.toString());

    RolesAndActions directRolesAndActions = new RolesAndActions();
    directRolesAndActions.setActions(emptyList());
    directRolesAndActions.setRoles(List.of("writer"));
    userResourcesResponse.setDirect(directRolesAndActions);

    RolesAndActions publicRolesAndActions = new RolesAndActions();
    publicRolesAndActions.setActions(emptyList());
    publicRolesAndActions.setRoles(emptyList());
    userResourcesResponse.setPublic(publicRolesAndActions);

    return userResourcesResponse;
  }

  // validateImportUrl: the URL-only checks shared with PFB manifest validation

  // PFBMANIFEST allows https only, so it doubles as the "https only" case
  private static final TypeEnum HTTPS_ONLY = TypeEnum.PFBMANIFEST;

  @ParameterizedTest
  @ValueSource(
      strings = {
        "https://pdc-pfb-files.s3.amazonaws.com/exports/manifest.json?X-Amz-Signature=abc",
        "https://storage.googleapis.com/datarepo-a1b2c3d4-snapshot-export-bucket/manifest.json"
      })
  void validateImportUrlAllowsConfiguredHostsAndSources(String url) {
    assertDoesNotThrow(() -> importValidator.validateImportUrl(URI.create(url), HTTPS_ONLY));
  }

  @Test
  void validateImportUrlRejectsUnlistedHost() {
    ValidationException err =
        assertThrows(
            ValidationException.class,
            () ->
                importValidator.validateImportUrl(
                    URI.create("https://evil.example.com/manifest.json"), HTTPS_ONLY));
    assertEquals("Files may not be imported from evil.example.com.", err.getMessage());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "http://pdc-pfb-files.s3.amazonaws.com/manifest.json",
        "drs://repo-prod.prod.sagebase.org/file",
        "gs://test-bucket/to-cwds/manifest.json"
      })
  void validateImportUrlRejectsUnsupportedSchemes(String url) {
    URI uri = URI.create(url);
    ValidationException err =
        assertThrows(
            ValidationException.class, () -> importValidator.validateImportUrl(uri, HTTPS_ONLY));
    assertEquals(
        "Files may not be imported from %s URLs.".formatted(uri.getScheme()), err.getMessage());
  }

  @Test
  void validateImportUrlRejectsRelativeUrl() {
    ValidationException err =
        assertThrows(
            ValidationException.class,
            () -> importValidator.validateImportUrl(URI.create("/manifest.json"), HTTPS_ONLY));
    assertEquals("Invalid import URL.", err.getMessage());
  }

  @Test
  void validateImportUrlUsesTheSchemesOfTheImportType() {
    // PFB allows drs; PFBMANIFEST does not
    URI drs = URI.create("drs://repo-prod.prod.sagebase.org/file");
    assertDoesNotThrow(() -> importValidator.validateImportUrl(drs, TypeEnum.PFB));
    assertThrows(
        ValidationException.class,
        () -> importValidator.validateImportUrl(drs, TypeEnum.PFBMANIFEST));
  }

  @Test
  void validateImportUrlNeverTouchesAWorkspace() {
    // "protected.pfb" and "authdomain.pfb" sources carry workspace requirements; the URL-only
    // check must neither enforce nor apply them
    importValidator.validateImportUrl(
        URI.create("https://files.terra.bio/protected.pfb"), HTTPS_ONLY);
    importValidator.validateImportUrl(
        URI.create("https://files.terra.bio/authdomain.pfb"), HTTPS_ONLY);

    verifyNoInteractions(protectedDataSupport, samDao);
  }
}
