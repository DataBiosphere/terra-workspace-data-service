package org.databiosphere.workspacedataservice.dataimport;

import static java.util.Collections.emptyList;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.broadinstitute.dsde.workbench.client.sam.model.RolesAndActions;
import org.broadinstitute.dsde.workbench.client.sam.model.UserResourcesResponse;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.config.DrsImportProperties;
import org.databiosphere.workspacedataservice.dataimport.protecteddatasupport.ProtectedDataSupport;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.sam.SamDao;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.databiosphere.workspacedataservice.shared.model.WorkspaceId;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySource;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;

/**
 * Checks the real import allowlists in application.yml and application-prod.yml (allowed-hosts and
 * sources[].urls) against trusted and malicious URLs.
 *
 * <p>The config files are bound with Spring's Binder in the same order Spring uses at runtime
 * (profile file first, so its lists replace the default lists), then fed into a real {@link
 * DefaultImportValidator}. No Spring context or database is needed.
 */
class ImportAllowlistConfigTest {

  private static final String RESOURCES = "src/main/resources/";
  private static final WorkspaceId WORKSPACE_ID = WorkspaceId.of(UUID.randomUUID());

  /** Binds twds.data-import from the given YAML files; earlier files take precedence. */
  private static DataImportProperties loadDataImportProperties(String... yamlFiles) {
    YamlPropertySourceLoader loader = new YamlPropertySourceLoader();
    List<PropertySource<?>> propertySources = new ArrayList<>();
    for (String file : yamlFiles) {
      try {
        propertySources.addAll(loader.load(file, new FileSystemResource(RESOURCES + file)));
      } catch (IOException e) {
        throw new IllegalStateException("Could not read " + file, e);
      }
    }
    Iterable<ConfigurationPropertySource> sources =
        ConfigurationPropertySources.from(propertySources);
    Binder binder = new Binder(sources, null, ApplicationConversionService.getSharedInstance());
    return binder.bind("twds.data-import", DataImportProperties.class).get();
  }

  private static DefaultImportValidator buildValidator(DataImportProperties properties) {
    ProtectedDataSupport protectedDataSupport = mock(ProtectedDataSupport.class);
    when(protectedDataSupport.workspaceSupportsProtectedDataPolicy(any())).thenReturn(true);

    SamDao samDao = mock(SamDao.class);
    when(samDao.listWorkspaceResourcesAndPolicies())
        .thenReturn(List.of(privateWorkspaceResource(WORKSPACE_ID)));

    DrsImportProperties drsImportProperties = mock(DrsImportProperties.class);
    when(drsImportProperties.getAllowedHosts()).thenReturn(List.of());

    return new DefaultImportValidator(
        protectedDataSupport,
        samDao,
        properties.getAllowedHosts(),
        properties.getSources(),
        /* allowedRawlsBucket */ null,
        new NoopConnectivityChecker(),
        drsImportProperties);
  }

  private static UserResourcesResponse privateWorkspaceResource(WorkspaceId workspaceId) {
    UserResourcesResponse resource = new UserResourcesResponse();
    resource.setResourceId(workspaceId.toString());
    RolesAndActions direct = new RolesAndActions();
    direct.setActions(emptyList());
    direct.setRoles(List.of("writer"));
    resource.setDirect(direct);
    RolesAndActions publicRoles = new RolesAndActions();
    publicRoles.setActions(emptyList());
    publicRoles.setRoles(emptyList());
    resource.setPublic(publicRoles);
    return resource;
  }

  private static void assertAllowed(DefaultImportValidator validator, String url) {
    ImportRequestServerModel request = new ImportRequestServerModel(TypeEnum.PFB, URI.create(url));
    assertDoesNotThrow(
        () -> validator.validateImport(request, WORKSPACE_ID), "expected allowed: " + url);
  }

  private static void assertRejected(DefaultImportValidator validator, String url) {
    URI uri = URI.create(url);
    ImportRequestServerModel request = new ImportRequestServerModel(TypeEnum.PFB, uri);
    ValidationException e =
        assertThrows(
            ValidationException.class,
            () -> validator.validateImport(request, WORKSPACE_ID),
            "expected rejected: " + url);
    assertEquals("Files may not be imported from %s.".formatted(uri.getHost()), e.getMessage());
  }

  /** Prod: application-prod.yml overrides application.yml. */
  @Nested
  class Prod {
    private final DataImportProperties properties =
        loadDataImportProperties("application-prod.yml", "application.yml");
    private final DefaultImportValidator validator = buildValidator(properties);
    private final ImportRequirementsFactory requirementsFactory =
        new ImportRequirementsFactory(properties.getSources());

    @ParameterizedTest(name = "allowed host: {0}")
    @ValueSource(
        strings = {
          "https://service.prod.anvil.gi.ucsc.edu/file.pfb",
          "https://service.singlecell.gi.ucsc.edu/file.pfb",
          "https://a.b.singlecell.gi.ucsc.edu/file.pfb",
          "https://service.azul.data.humancellatlas.org/file.pfb",
          "https://redcap.vumc.org/file.pfb",
          "https://redcaptest.vumc.org/file.pfb",
        })
    void allowsTrustedHosts(String url) {
      assertAllowed(validator, url);
    }

    @ParameterizedTest(name = "allowed source: {0}")
    @ValueSource(
        strings = {
          // gen3 host, with and without subdomains (wildcard: zero or more whole subdomains)
          "https://gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          "https://staging.gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          "https://a.b-1.gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          // exact buckets, both S3 URL styles
          "https://gen3-theanvil-io-pfb-export.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/gen3-theanvil-io-pfb-export/file.pfb",
          "https://gen3-biodatacatalyst-nhlbi-nih-gov-pfb-export.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/gen3-biodatacatalyst-nhlbi-nih-gov-pfb-export/file.pfb",
          "https://edu-ucsc-gi-platform-hca-prod-storage-prod.us-east-1.s3.amazonaws.com/f.pfb",
          "https://s3.amazonaws.com/edu-ucsc-gi-platform-hca-prod-storage-prod.us-east-1/f.pfb",
          "https://pdc-pfb-files.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/pdc-pfb-files/file.pfb",
          "https://pic-sure-auth-prod-data-export.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/pic-sure-auth-prod-data-export/file.pfb",
          "https://s3.amazonaws.com/edu-ucsc-gi-platform-anvil-prod-storage-anvilprod.us-east-1/f",
          // wildcard bucket prefixes: any valid bucket-name characters after the prefix
          "https://nih-nhlbi-bdc-dbgap-aric-phs000280-v8-r1-c1.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/nih-nhlbi-bdc-dbgap-aric-phs000280-v8-r1-c1/file.pfb",
          "https://s3.amazonaws.com/nih-nhlbi-bdc-/file.pfb",
          "https://nih-nhlbi-topmed-freeze.10.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/nih-nhlbi-topmed-freeze.10/file.pfb",
          "https://storage.googleapis.com/datarepo-abc123-snapshot-export-bucket/file.pfb",
          "https://storage.googleapis.com/datarepo--snapshot-export-bucket/file.pfb",
        })
    void allowsTrustedSources(String url) {
      assertAllowed(validator, url);
    }

    @ParameterizedTest(name = "rejected: {0}")
    @ValueSource(
        strings = {
          // trusted name placed in the path of an untrusted host
          "https://evil.com/gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          "https://evil.com/nih-nhlbi-bdc-x.s3.amazonaws.com/file.pfb",
          "https://nih-nhlbi-x.evil.com/a.amazonaws.com/file.pfb",
          "https://evil.com/?u=https://pdc-pfb-files.s3.amazonaws.com/file.pfb",
          // trusted name used as a subdomain of an untrusted host
          "https://gen3.biodatacatalyst.nhlbi.nih.gov.evil.com/file.pfb",
          "https://pdc-pfb-files.s3.amazonaws.com.evil.com/file.pfb",
          "https://s3.amazonaws.com.evil.com/pdc-pfb-files/file.pfb",
          "https://nih-nhlbi-bdc-x.s3.amazonaws.com.evil.com/file.pfb",
          "https://storage.googleapis.com.evil.com/datarepo-a-snapshot-export-bucket/file.pfb",
          "https://service.prod.anvil.gi.ucsc.edu.evil.com/file.pfb",
          "https://x.singlecell.gi.ucsc.edu.evil.com/file.pfb",
          "https://service.azul.data.humancellatlas.org.evil.com/file.pfb",
          "https://redcap.vumc.org.evil.com/file.pfb",
          // trusted name in the user-info part; the real host is evil.com
          "https://pdc-pfb-files.s3.amazonaws.com@evil.com/file.pfb",
          "https://gen3.biodatacatalyst.nhlbi.nih.gov@evil.com/file.pfb",
          // lookalike buckets: extra characters after an exact bucket name
          "https://pdc-pfb-filesx.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/pdc-pfb-filesx/file.pfb",
          "https://s3.amazonaws.com/edu-ucsc-gi-platform-hca-prod-storage-prod.us-east-1x/f.pfb",
          "https://s3.amazonaws.com/gen3-theanvil-io-pfb-export-evil/file.pfb",
          // wildcard prefixes need the dash, and cannot run into the path
          "https://nih-nhlbi-bdcx.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/nih-nhlbi-bdc/file.pfb",
          "https://s3.amazonaws.com/nih-nhlbi-evil/file.pfb",
          "https://nih-nhlbi-topmedx.s3.amazonaws.com/file.pfb",
          "https://storage.googleapis.com/datarepo-anyone/x-snapshot-export-bucket.pfb",
          "https://storage.googleapis.com/datarepo-a/b-snapshot-export-bucket/file.pfb",
          // gen3 wildcard only allows whole subdomains, not slashes or other hosts
          "https://evil.com/x.gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          // dev and staging buckets are not allowed in prod
          "https://s3.amazonaws.com/pic-sure-auth-dev-data-export/file.pfb",
          "https://cdis-presigned-url-test.s3.amazonaws.com/file.pfb",
          "https://storage.googleapis.com/fixtures-for-tests/file.pfb",
          // unrelated hosts
          "https://evil.com/file.pfb",
          "https://s3.amazonaws.com/some-other-bucket/file.pfb",
          "https://storage.googleapis.com/some-other-bucket/file.pfb",
        })
    void rejectsUntrustedUrls(String url) {
      assertRejected(validator, url);
    }

    @ParameterizedTest(name = "protected: {0}")
    @ValueSource(
        strings = {
          "https://gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          "https://s3.amazonaws.com/nih-nhlbi-bdc-dbgap-1/file.pfb",
          "https://nih-nhlbi-topmed-1.s3.amazonaws.com/file.pfb",
          "https://pdc-pfb-files.s3.amazonaws.com/file.pfb",
          "https://pic-sure-auth-prod-data-export.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/edu-ucsc-gi-platform-anvil-prod-storage-anvilprod.us-east-1/f",
        })
    void protectedSourcesRequireProtectedWorkspace(String url) {
      ImportRequirements requirements =
          requirementsFactory.getRequirementsForImport(URI.create(url));
      assertTrue(requirements.privateWorkspace(), url);
      assertTrue(requirements.protectedDataPolicy(), url);
      assertTrue(requirements.requiredAuthDomainGroups().contains("federal_data_lockdown"), url);
    }

    @Test
    void tdrSnapshotExportsHaveNoProtectedRequirements() {
      ImportRequirements requirements =
          requirementsFactory.getRequirementsForImport(
              URI.create(
                  "https://storage.googleapis.com/datarepo-abc-snapshot-export-bucket/f.pfb"));
      assertFalse(requirements.privateWorkspace());
      assertFalse(requirements.protectedDataPolicy());
      assertTrue(requirements.requiredAuthDomainGroups().isEmpty());
    }
  }

  /** Default (no profile file): application.yml only. */
  @Nested
  class Default {
    private final DefaultImportValidator validator =
        buildValidator(loadDataImportProperties("application.yml"));

    @ParameterizedTest(name = "allowed: {0}")
    @ValueSource(
        strings = {
          "https://anvil.gi.ucsc.edu/file.pfb",
          "https://service.singlecell.gi.ucsc.edu/file.pfb",
          "https://gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          "https://staging.gen3.biodatacatalyst.nhlbi.nih.gov/file.pfb",
          "https://service.azul.data.humancellatlas.org/file.pfb",
          "https://s3.amazonaws.com/edu-ucsc-gi-platform-anvil-dev-storage-anvildev.us-east-1/f",
          "https://storage.googleapis.com/datarepo-abc123-snapshot-export-bucket/file.pfb",
          "https://storage.googleapis.com/fixtures-for-tests/file.pfb",
          "https://cdis-presigned-url-test.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/bdc-indexing-manifests/file.pfb",
          "https://staging-gen3-biodatacatalyst-nhlbi-nih-gov-pfb-exp.s3.amazonaws.com/f.pfb",
          "https://s3.amazonaws.com/pic-sure-auth-dev-data-export/file.pfb",
        })
    void allowsTrustedUrls(String url) {
      assertAllowed(validator, url);
    }

    @ParameterizedTest(name = "rejected: {0}")
    @ValueSource(
        strings = {
          "https://evil.com/file.pfb",
          "https://anvil.gi.ucsc.edu.evil.com/file.pfb",
          "https://x.singlecell.gi.ucsc.edu.evil.com/file.pfb",
          "https://cdis-presigned-url-test.s3.amazonaws.com.evil.com/file.pfb",
          "https://cdis-presigned-url-test.s3.amazonaws.com@evil.com/file.pfb",
          "https://evil.com/cdis-presigned-url-test.s3.amazonaws.com/file.pfb",
          "https://s3.amazonaws.com/cdis-presigned-url-testx/file.pfb",
          "https://s3.amazonaws.com/bdc-indexing-manifests-evil/file.pfb",
          "https://storage.googleapis.com/datarepo-anyone/x-snapshot-export-bucket.pfb",
          "https://storage.googleapis.com/fixtures-for-tests-evil/file.pfb",
          "https://storage.googleapis.com.evil.com/fixtures-for-tests/file.pfb",
        })
    void rejectsUntrustedUrls(String url) {
      assertRejected(validator, url);
    }
  }
}
