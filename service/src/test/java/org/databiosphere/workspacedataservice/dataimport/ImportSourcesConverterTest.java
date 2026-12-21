package org.databiosphere.workspacedataservice.dataimport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.config.DataImportProperties.ImportSourceConfig;
import org.databiosphere.workspacedataservice.generated.ImportSourceGroupServerModel;
import org.databiosphere.workspacedataservice.generated.ImportUrlSourceServerModel;
import org.databiosphere.workspacedataservice.generated.ImportUrlSourceServerModel.TypeEnum;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;

class ImportSourcesConverterTest {

  private static ImportUrlSourceServerModel http(String host) {
    return new ImportUrlSourceServerModel().type(TypeEnum.HTTP).host(host);
  }

  private static ImportUrlSourceServerModel s3(String bucket) {
    return new ImportUrlSourceServerModel().type(TypeEnum.S3).bucket(bucket);
  }

  private static ImportUrlSourceServerModel s3Prefix(String bucket) {
    return s3(bucket).allowPartialMatch(true);
  }

  static Stream<Arguments> sourceUrls() {
    return Stream.of(
        // path-style and virtual-hosted S3
        Arguments.of("^https:\\/\\/s3\\.amazonaws\\.com\\/pdc-pfb-files\\/", s3("pdc-pfb-files")),
        Arguments.of("^https:\\/\\/pdc-pfb-files\\.s3\\.amazonaws\\.com\\/", s3("pdc-pfb-files")),
        // bucket names containing dots
        Arguments.of(
            "^https:\\/\\/s3\\.amazonaws\\.com\\/edu-ucsc-gi-platform-hca-prod-storage-prod\\.us-east-1\\/",
            s3("edu-ucsc-gi-platform-hca-prod-storage-prod.us-east-1")),
        Arguments.of(
            "^https:\\/\\/edu-ucsc-gi-platform-hca-prod-storage-prod\\.us-east-1\\.s3\\.amazonaws\\.com\\/",
            s3("edu-ucsc-gi-platform-hca-prod-storage-prod.us-east-1")),
        // bucket wildcards become partial (prefix) matches
        Arguments.of(
            "^https:\\/\\/s3\\.amazonaws\\.com\\/nih-nhlbi-bdc-[a-z0-9.-]*\\/",
            s3Prefix("nih-nhlbi-bdc-")),
        Arguments.of(
            "^https:\\/\\/nih-nhlbi-topmed-[a-z0-9.-]*\\.s3\\.amazonaws\\.com\\/",
            s3Prefix("nih-nhlbi-topmed-")),
        // legacy shapes: no trailing slash, unescaped dot in amazonaws.com
        Arguments.of(
            "^https:\\/\\/s3\\.amazonaws\\.com\\/edu-ucsc-gi-platform-hca-prod-storage-prod\\.us-east-1",
            s3("edu-ucsc-gi-platform-hca-prod-storage-prod.us-east-1")),
        Arguments.of(
            "^https:\\/\\/s3\\.amazonaws.com\\/gen3-biodatacatalyst-nhlbi-nih-gov-pfb-export\\/",
            s3("gen3-biodatacatalyst-nhlbi-nih-gov-pfb-export")),
        // hosts, with and without a subdomain wildcard
        Arguments.of(
            "^https:\\/\\/([a-z0-9-]+\\.)*gen3\\.biodatacatalyst\\.nhlbi\\.nih\\.gov\\/",
            http("gen3.biodatacatalyst.nhlbi.nih.gov")),
        Arguments.of(
            "^https:\\/\\/.*gen3\\.biodatacatalyst\\.nhlbi\\.nih\\.gov\\/",
            http("gen3.biodatacatalyst.nhlbi.nih.gov")),
        Arguments.of("^https:\\/\\/redcap\\.vumc\\.org\\/", http("redcap.vumc.org")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("sourceUrls")
  void convertsSourceUrls(String regex, ImportUrlSourceServerModel expected) {
    assertEquals(Optional.of(expected), ImportSourcesConverter.fromSourceUrl(regex));
  }

  @ParameterizedTest(name = "skipped: {0}")
  @ValueSource(
      strings = {
        // GCS and paths inside a host can't be expressed as a host or S3 bucket
        "^https:\\/\\/storage\\.googleapis\\.com\\/datarepo-[a-z0-9.-]*-snapshot-export-bucket\\/",
        "^https:\\/\\/storage\\.googleapis\\.com\\/fixtures-for-tests\\/",
        // a wildcard that is not limited to a bucket name
        "^https:\\/\\/nih-nhlbi-.*\\.amazonaws\\.com\\/",
        // not anchored to https://
        "authdomain\\.pfb",
        "https:\\/\\/pdc-pfb-files\\.s3\\.amazonaws\\.com\\/",
        "^http:\\/\\/pdc-pfb-files\\.s3\\.amazonaws\\.com\\/",
      })
  void skipsUnsupportedSourceUrls(String regex) {
    assertEquals(Optional.empty(), ImportSourcesConverter.fromSourceUrl(regex));
  }

  static Stream<Arguments> allowedHosts() {
    return Stream.of(
        Arguments.of("anvil\\.gi\\.ucsc\\.edu", http("anvil.gi.ucsc.edu")),
        Arguments.of(
            "service\\.prod\\.anvil\\.gi\\.ucsc\\.edu", http("service.prod.anvil.gi.ucsc.edu")),
        Arguments.of(
            "([a-z0-9-]+\\.)+singlecell\\.gi\\.ucsc\\.edu", http("singlecell.gi.ucsc.edu")),
        Arguments.of("([a-z0-9-]+\\.)*redcap\\.vumc\\.org", http("redcap.vumc.org")),
        Arguments.of(".*\\.singlecell\\.gi\\.ucsc\\.edu", http("singlecell.gi.ucsc.edu")),
        Arguments.of(
            ".*gen3\\.biodatacatalyst\\.nhlbi\\.nih\\.gov",
            http("gen3.biodatacatalyst.nhlbi.nih.gov")),
        // an S3 bucket host is returned as an S3 bucket
        Arguments.of("pdc-pfb-files\\.s3\\.amazonaws.com", s3("pdc-pfb-files")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("allowedHosts")
  void convertsAllowedHosts(String regex, ImportUrlSourceServerModel expected) {
    assertEquals(Optional.of(expected), ImportSourcesConverter.fromAllowedHost(regex));
  }

  @ParameterizedTest(name = "skipped: {0}")
  @ValueSource(strings = {".*\\.singlecell\\.gi\\.ucsc\\.edu,", ".*", "evil\\.com|.*"})
  void skipsUnsupportedAllowedHosts(String regex) {
    assertEquals(Optional.empty(), ImportSourcesConverter.fromAllowedHost(regex));
  }

  @Test
  void keepsGroupRequirementsAndRemovesDuplicates() {
    DataImportProperties properties = new DataImportProperties();
    properties.setAllowedHosts(new String[] {"anvil\\.gi\\.ucsc\\.edu"});
    properties.setSources(
        List.of(
            new ImportSourceConfig(
                List.of(
                    Pattern.compile("^https:\\/\\/pdc-pfb-files\\.s3\\.amazonaws\\.com\\/"),
                    Pattern.compile("^https:\\/\\/s3\\.amazonaws\\.com\\/pdc-pfb-files\\/"),
                    Pattern.compile("^https:\\/\\/storage\\.googleapis\\.com\\/some-bucket\\/")),
                true,
                true,
                List.of("federal_data_lockdown"),
                true),
            new ImportSourceConfig(
                List.of(Pattern.compile("^https:\\/\\/s3\\.amazonaws\\.com\\/open-bucket\\/")),
                false,
                false,
                null,
                false)));

    assertEquals(
        List.of(http("anvil.gi.ucsc.edu")), ImportSourcesConverter.convertAllowedHosts(properties));

    List<ImportSourceGroupServerModel> sources = ImportSourcesConverter.convertSources(properties);
    assertEquals(2, sources.size());

    ImportSourceGroupServerModel protectedGroup = sources.get(0);
    assertEquals(List.of(s3("pdc-pfb-files")), protectedGroup.getUrls());
    assertTrue(protectedGroup.getRequirePrivateWorkspace());
    assertTrue(protectedGroup.getRequireProtectedDataPolicy());
    assertEquals(List.of("federal_data_lockdown"), protectedGroup.getRequiredAuthDomainGroups());

    ImportSourceGroupServerModel openGroup = sources.get(1);
    assertEquals(List.of(s3("open-bucket")), openGroup.getUrls());
    assertEquals(List.of(), openGroup.getRequiredAuthDomainGroups());
  }

  @Test
  void handlesMissingSources() {
    DataImportProperties empty = new DataImportProperties();
    assertEquals(List.of(), ImportSourcesConverter.convertAllowedHosts(empty));
    assertEquals(List.of(), ImportSourcesConverter.convertSources(empty));
  }

  /** Every protected entry in the real prod config should reach the UI. */
  @Test
  void convertsProdConfig() {
    DataImportProperties prod = load("application-prod.yml", "application.yml");

    List<ImportUrlSourceServerModel> protectedUrls =
        ImportSourcesConverter.convertSources(prod).stream()
            .filter(ImportSourceGroupServerModel::getRequireProtectedDataPolicy)
            .flatMap(group -> group.getUrls().stream())
            .toList();
    assertTrue(protectedUrls.contains(http("gen3.biodatacatalyst.nhlbi.nih.gov")), "gen3");
    assertTrue(protectedUrls.contains(s3("gen3-biodatacatalyst-nhlbi-nih-gov-pfb-export")), "bdc");
    assertTrue(protectedUrls.contains(s3("pic-sure-auth-prod-data-export")), "pic-sure");
    assertTrue(
        protectedUrls.contains(s3("edu-ucsc-gi-platform-anvil-prod-storage-anvilprod.us-east-1")),
        "anvil prod");
    assertTrue(
        ImportSourcesConverter.convertAllowedHosts(prod)
            .contains(http("service.prod.anvil.gi.ucsc.edu")),
        "anvil host");
  }

  private static DataImportProperties load(String... yamlFiles) {
    YamlPropertySourceLoader loader = new YamlPropertySourceLoader();
    List<PropertySource<?>> propertySources = new ArrayList<>();
    for (String file : yamlFiles) {
      try {
        propertySources.addAll(
            loader.load(file, new FileSystemResource("src/main/resources/" + file)));
      } catch (IOException e) {
        throw new IllegalStateException("Could not read " + file, e);
      }
    }
    return new Binder(
            ConfigurationPropertySources.from(propertySources),
            null,
            ApplicationConversionService.getSharedInstance())
        .bind("twds.data-import", DataImportProperties.class)
        .get();
  }
}
