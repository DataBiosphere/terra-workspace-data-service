package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.util.List;
import org.databiosphere.workspacedataservice.dataimport.ImportValidator;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PfbManifestServiceTest {
  private static final URI MANIFEST =
      URI.create("https://gen3-export.s3.amazonaws.com/exports/abc/manifest.json?X-Amz-Sig=m");
  private static final URI PART_1 =
      URI.create("https://gen3-export.s3.amazonaws.com/exports/abc/part-1.avro?X-Amz-Sig=a");
  private static final URI PART_2 =
      URI.create("https://gen3-export.s3.amazonaws.com/exports/abc/part-2.avro?X-Amz-Sig=b");

  private ImportValidator validator;
  private PfbManifestReader reader;
  private PfbManifestService service;

  @BeforeEach
  void setUp() {
    validator = mock(ImportValidator.class);
    reader = mock(PfbManifestReader.class);
    service = new PfbManifestService(validator, reader);
  }

  @Test
  void validateManifestChecksUrlThenReads() {
    when(reader.read(MANIFEST)).thenReturn(List.of(PART_1, PART_2));

    assertThat(service.validateManifest(MANIFEST)).containsExactly(PART_1, PART_2);
    verify(validator).validateImportUrl(MANIFEST, TypeEnum.PFBMANIFEST);
    verify(validator, never()).validateImport(any(), any());
  }

  @Test
  void disallowedManifestUrlIsNeverRead() {
    doThrow(new ValidationException("Files may not be imported from evil.example.com."))
        .when(validator)
        .validateImportUrl(MANIFEST, TypeEnum.PFBMANIFEST);

    assertThrows(ValidationException.class, () -> service.validateManifest(MANIFEST));
    verifyNoInteractions(reader);
  }

  @Test
  void validateFileUrlsChecksEachAsPfbManifest() {
    service.validateFileUrls(List.of(PART_1, PART_2));

    verify(validator).validateImportUrl(PART_1, TypeEnum.PFBMANIFEST);
    verify(validator).validateImportUrl(PART_2, TypeEnum.PFBMANIFEST);
  }

  @Test
  void validateFileUrlsNamesTheFailingPosition() {
    doThrow(new ValidationException("Files may not be imported from evil.example.com."))
        .when(validator)
        .validateImportUrl(PART_2, TypeEnum.PFBMANIFEST);

    ValidationException e =
        assertThrows(
            ValidationException.class, () -> service.validateFileUrls(List.of(PART_1, PART_2)));
    assertThat(e.getMessage())
        .isEqualTo("Manifest entry 2: Files may not be imported from evil.example.com.");
  }
}
