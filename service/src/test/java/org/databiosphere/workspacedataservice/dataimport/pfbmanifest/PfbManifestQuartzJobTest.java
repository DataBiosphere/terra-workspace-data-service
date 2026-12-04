package org.databiosphere.workspacedataservice.dataimport.pfbmanifest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestQuartzJob.TEMP_DIR_PREFIX;
import static org.databiosphere.workspacedataservice.service.ImportService.ARG_IMPORT_JOB_INPUT;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_COLLECTION;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_TOKEN;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_URL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.databiosphere.workspacedataservice.common.ControlPlaneTestBase;
import org.databiosphere.workspacedataservice.dao.JobDao;
import org.databiosphere.workspacedataservice.dataimport.ImportDetails;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.rawls.RawlsClient;
import org.databiosphere.workspacedataservice.recordsink.RecordSink;
import org.databiosphere.workspacedataservice.recordsink.RecordSinkFactory;
import org.databiosphere.workspacedataservice.service.BatchWriteService;
import org.databiosphere.workspacedataservice.service.CollectionService;
import org.databiosphere.workspacedataservice.service.ImportService;
import org.databiosphere.workspacedataservice.service.model.BatchWriteResult;
import org.databiosphere.workspacedataservice.service.model.exception.PfbImportException;
import org.databiosphere.workspacedataservice.service.model.exception.ValidationException;
import org.databiosphere.workspacedataservice.shared.model.CollectionId;
import org.databiosphere.workspacedataservice.shared.model.RecordType;
import org.databiosphere.workspacedataservice.shared.model.WorkspaceId;
import org.databiosphere.workspacedataservice.workspace.DataTableTypeInspector;
import org.databiosphere.workspacedataservice.workspace.WorkspaceDataTableType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.quartz.JobDetail;
import org.quartz.JobExecutionContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.Resource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * The PFB manifest import job, with the manifest service, the record sink and Rawls mocked. The
 * PFBs are real test files, "downloaded" from file: URLs.
 */
@DirtiesContext
@SpringBootTest
class PfbManifestQuartzJobTest extends ControlPlaneTestBase {
  @MockitoBean JobDao jobDao;
  @MockitoBean RawlsClient rawlsClient;
  @MockitoBean BatchWriteService batchWriteService;
  @MockitoBean CollectionService collectionService;
  @MockitoBean DataTableTypeInspector dataTableTypeInspector;
  @MockitoBean PfbManifestService pfbManifestService;
  @MockitoBean RecordSinkFactory recordSinkFactory;

  @Autowired PfbManifestQuartzJob job;

  @Value("classpath:avro/minimal_data.avro")
  Resource minimalData;

  @Value("classpath:avro/test.avro")
  Resource testAvro;

  @Value("classpath:avro/four_rows.avro")
  Resource fourRows;

  private static final URI MANIFEST_URL = URI.create("https://example.com/manifest.json");

  private final UUID jobId = UUID.randomUUID();
  private final CollectionId collectionId = CollectionId.of(UUID.randomUUID());
  private final WorkspaceId workspaceId = WorkspaceId.of(UUID.randomUUID());
  private RecordSink recordSink;
  private final List<Path> scratchFiles = new ArrayList<>();

  @BeforeEach
  void beforeEach() {
    when(dataTableTypeInspector.getWorkspaceDataTableType(any()))
        .thenReturn(WorkspaceDataTableType.WDS);
    when(collectionService.getWorkspaceId(collectionId)).thenReturn(workspaceId);
    recordSink = mock(RecordSink.class);
    when(recordSinkFactory.buildRecordSink(any(ImportDetails.class))).thenReturn(recordSink);
    when(batchWriteService.batchWrite(any(), any(), any(), any()))
        .thenAnswer(invocation -> oneRecord());
  }

  @AfterEach
  void afterEach() throws IOException {
    for (Path file : scratchFiles) {
      Files.deleteIfExists(file);
    }
  }

  @Test
  void importsEveryPfbWithExactlyOneUpsert() throws Exception {
    givenManifest(minimalData.getURI(), testAvro.getURI(), fourRows.getURI());

    job.execute(stubJobContext());

    verify(jobDao).running(jobId);
    verify(jobDao, never()).fail(eq(jobId), any(Exception.class));
    // the manifest was re-read and every PFB URL re-validated
    verify(pfbManifestService).validateManifest(MANIFEST_URL);
    verify(pfbManifestService).validateFileUrls(anyList());
    // one sink for the whole job: 3 PFBs x 2 passes into it, then one success
    verify(recordSinkFactory, times(1)).buildRecordSink(any(ImportDetails.class));
    verify(batchWriteService, times(6)).batchWrite(any(), eq(recordSink), any(), any());
    verify(recordSink, times(1)).success();
    verify(recordSink).close();
    // test.avro names a snapshot; the per-PFB access check linked it
    verify(rawlsClient)
        .createSnapshotReferences(
            workspaceId.id(), List.of(UUID.fromString("790795c4-49b1-4ac8-a060-207b92ea08c5")));
    assertTempFolderDeleted();
  }

  @Test
  void manifestValidationFailureSendsNothing() throws Exception {
    when(pfbManifestService.validateManifest(MANIFEST_URL))
        .thenThrow(new ValidationException("Files may not be imported from example.com."));

    job.execute(stubJobContext());

    assertFailedWith("Unable to validate manifest: Files may not be imported from example.com.");
    verify(recordSinkFactory, never()).buildRecordSink(any(ImportDetails.class));
    assertTempFolderDeleted();
  }

  @Test
  void pfbUrlValidationFailureSendsNothing() throws Exception {
    givenManifest(minimalData.getURI(), testAvro.getURI());
    doThrow(new ValidationException("Manifest entry 2: Files may not be imported from x."))
        .when(pfbManifestService)
        .validateFileUrls(anyList());

    job.execute(stubJobContext());

    assertFailedWith("Manifest entry 2");
    verify(recordSinkFactory, never()).buildRecordSink(any(ImportDetails.class));
    assertTempFolderDeleted();
  }

  @Test
  void downloadFailureNamesThePfbAndSendsNothing() throws Exception {
    Path empty = Files.createTempFile("empty-", ".avro");
    scratchFiles.add(empty);
    givenManifest(minimalData.getURI(), empty.toUri());

    job.execute(stubJobContext());

    assertFailedWith("Unable to download PFB 2 of 2");
    verify(recordSinkFactory, never()).buildRecordSink(any(ImportDetails.class));
    verify(batchWriteService, never()).batchWrite(any(), any(), any(), any());
    assertTempFolderDeleted();
  }

  @Test
  void accessCheckFailureNamesThePfbAndSendsNothing() throws Exception {
    givenManifest(minimalData.getURI(), testAvro.getURI());
    // test.avro names a snapshot; linking it fails
    doThrow(new RuntimeException("policy conflict"))
        .when(rawlsClient)
        .createSnapshotReferences(any(), any());

    job.execute(stubJobContext());

    assertFailedWith("Unable to check access requirements for PFB 2 of 2");
    verify(recordSinkFactory, never()).buildRecordSink(any(ImportDetails.class));
    assertTempFolderDeleted();
  }

  @Test
  void translationFailureNamesThePfbAndSendsNothing() throws Exception {
    givenManifest(minimalData.getURI(), fourRows.getURI());
    // the base pass of PFB 1 works; the base pass of PFB 2 throws
    when(batchWriteService.batchWrite(any(), any(), any(), any()))
        .thenAnswer(invocation -> oneRecord())
        .thenThrow(new RuntimeException("bad record"));

    job.execute(stubJobContext());

    assertFailedWith("Unable to translate the base attributes of PFB 2 of 2");
    assertFailedWith("bad record");
    verify(recordSink, never()).success();
    verify(recordSink).close();
    assertTempFolderDeleted();
  }

  // ---- downloadAll ----

  @Test
  void downloadAllNeverRunsMoreThanTheCap() throws Exception {
    List<URI> urls =
        IntStream.rangeClosed(1, 5).mapToObj(i -> URI.create("https://h/" + i)).toList();
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger maxInFlight = new AtomicInteger();
    CountDownLatch twoStarted = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    PfbManifestQuartzJob.Downloader downloader =
        (position, url) -> {
          maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
          twoStarted.countDown();
          try {
            assertTrue(release.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            throw new IllegalStateException(e);
          }
          inFlight.decrementAndGet();
          return new File("pfb-" + position);
        };

    AtomicReference<List<File>> result = new AtomicReference<>();
    Thread caller =
        new Thread(() -> result.set(PfbManifestQuartzJob.downloadAll(urls, 2, downloader)));
    caller.start();

    assertTrue(twoStarted.await(10, TimeUnit.SECONDS));
    // both slots are held; give a third download the chance to start, if the cap were broken
    Thread.sleep(200);
    assertEquals(2, inFlight.get());
    release.countDown();
    caller.join(10_000);

    assertEquals(2, maxInFlight.get());
    // in manifest order, whatever order they finished in
    assertThat(result.get())
        .extracting(File::getName)
        .containsExactly("pfb-1", "pfb-2", "pfb-3", "pfb-4", "pfb-5");
  }

  @Test
  void downloadAllRethrowsTheFirstFailureWithoutWaitingForSlowerDownloads() {
    List<URI> urls = List.of(URI.create("https://h/1"), URI.create("https://h/2"));
    CountDownLatch never = new CountDownLatch(1);
    PfbManifestQuartzJob.Downloader downloader =
        (position, url) -> {
          if (position == 2) {
            throw new PfbImportException("Unable to download PFB 2 of 2: HTTP 403");
          }
          try {
            never.await(); // PFB 1 hangs until cancelled
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return new File("pfb-1");
        };

    PfbImportException thrown =
        assertThrows(
            PfbImportException.class, () -> PfbManifestQuartzJob.downloadAll(urls, 2, downloader));
    assertEquals("Unable to download PFB 2 of 2: HTTP 403", thrown.getMessage());
  }

  // ---- helpers ----

  private void givenManifest(URI... pfbUrls) {
    when(pfbManifestService.validateManifest(MANIFEST_URL)).thenReturn(List.of(pfbUrls));
  }

  private static BatchWriteResult oneRecord() {
    BatchWriteResult result = BatchWriteResult.empty();
    result.increaseCount(RecordType.valueOf("thing"), 1);
    return result;
  }

  private void assertFailedWith(String messagePart) {
    ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
    verify(jobDao).fail(eq(jobId), failure.capture());
    assertThat(failure.getValue()).isInstanceOf(PfbImportException.class);
    assertThat(failure.getValue().getMessage()).contains(messagePart);
    verify(recordSink, never()).success();
  }

  private void assertTempFolderDeleted() throws IOException {
    Path tempDir = Path.of(System.getProperty("java.io.tmpdir"));
    try (DirectoryStream<Path> leftovers =
        Files.newDirectoryStream(tempDir, TEMP_DIR_PREFIX + jobId + "*")) {
      assertThat(leftovers).isEmpty();
    }
  }

  private JobExecutionContext stubJobContext() {
    JobExecutionContext context = mock(JobExecutionContext.class);
    JobDetail jobDetail =
        ImportService.createSchedulable(
                TypeEnum.PFBMANIFEST,
                jobId,
                ImmutableMap.<String, Serializable>builder()
                    .put(ARG_TOKEN, "expectedToken")
                    .put(ARG_URL, MANIFEST_URL.toString())
                    .put(ARG_COLLECTION, collectionId.toString())
                    .put(
                        ARG_IMPORT_JOB_INPUT,
                        new PfbManifestJobInput(MANIFEST_URL, new PfbManifestImportOptions()))
                    .build())
            .getJobDetail();
    when(context.getMergedJobDataMap()).thenReturn(jobDetail.getJobDataMap());
    when(context.getJobDetail()).thenReturn(jobDetail);
    return context;
  }
}
