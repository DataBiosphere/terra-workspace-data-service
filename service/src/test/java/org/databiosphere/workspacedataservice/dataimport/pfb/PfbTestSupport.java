package org.databiosphere.workspacedataservice.dataimport.pfb;

import static org.databiosphere.workspacedataservice.dataimport.pfb.PfbTestUtils.stubJobContext;
import static org.databiosphere.workspacedataservice.service.ImportService.ARG_IMPORT_JOB_INPUT;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_COLLECTION;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_TOKEN;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_URL;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.micrometer.observation.ObservationRegistry;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.util.UUID;
import org.databiosphere.workspacedataservice.activitylog.ActivityLogger;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.dao.JobDao;
import org.databiosphere.workspacedataservice.dataimport.ImportDetailsRetriever;
import org.databiosphere.workspacedataservice.dataimport.ImportJobInput;
import org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestQuartzJob;
import org.databiosphere.workspacedataservice.dataimport.protecteddatasupport.ProtectedDataSupport;
import org.databiosphere.workspacedataservice.dataimport.snapshotsupport.MultiCloudSnapshotSupportFactory;
import org.databiosphere.workspacedataservice.generated.GenericJobServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel;
import org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum;
import org.databiosphere.workspacedataservice.metrics.ImportMetrics;
import org.databiosphere.workspacedataservice.recordsink.RecordSinkFactory;
import org.databiosphere.workspacedataservice.recordsource.RecordSourceFactory;
import org.databiosphere.workspacedataservice.service.BatchWriteService;
import org.databiosphere.workspacedataservice.service.DrsService;
import org.databiosphere.workspacedataservice.service.ImportService;
import org.quartz.JobDetail;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;

@Lazy // only used by a few tests; don't instantiate when not needed
@Component
class PfbTestSupport {
  @Autowired private JobDao jobDao;
  @Autowired private RecordSourceFactory recordSourceFactory;
  @Autowired private RecordSinkFactory recordSinkFactory;
  @Autowired private BatchWriteService batchWriteService;
  @Autowired private ActivityLogger activityLogger;
  @Autowired private ObservationRegistry observationRegistry;
  @Autowired private ImportMetrics importMetrics;
  @Autowired private ImportService importService;
  @Autowired private MultiCloudSnapshotSupportFactory snapshotSupportFactory;
  @Autowired private DataImportProperties dataImportProperties;
  @Autowired private ImportDetailsRetriever importDetailsRetriever;
  @Autowired private DrsService drsService;
  @Autowired private ProtectedDataSupport protectedDataSupport;
  @Autowired private PfbManifestQuartzJob pfbManifestQuartzJob;

  UUID executePfbImportQuartzJob(UUID collectionId, Resource pfbResource)
      throws IOException, JobExecutionException {
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(TypeEnum.PFB, pfbResource.getURI());

    // because we have a mock scheduler dao, this won't trigger Quartz
    GenericJobServerModel genericJobServerModel =
        importService.createImport(collectionId, importRequest);

    UUID jobId = genericJobServerModel.getJobId();
    JobExecutionContext mockContext = stubJobContext(jobId, pfbResource, collectionId);

    buildPfbQuartzJob().execute(mockContext);

    return jobId;
  }

  /**
   * Create a PFBMANIFEST import and run its job. The caller stubs {@link
   * org.databiosphere.workspacedataservice.dataimport.pfbmanifest.PfbManifestService} to say which
   * PFBs the manifest lists.
   */
  UUID executePfbManifestImportQuartzJob(UUID collectionId, URI manifestUrl)
      throws JobExecutionException {
    ImportRequestServerModel importRequest =
        new ImportRequestServerModel(TypeEnum.PFBMANIFEST, manifestUrl);

    // because we have a mock scheduler dao, this won't trigger Quartz
    UUID jobId = importService.createImport(collectionId, importRequest).getJobId();

    JobExecutionContext context = mock(JobExecutionContext.class);
    JobDetail jobDetail =
        ImportService.createSchedulable(
                TypeEnum.PFBMANIFEST,
                jobId,
                ImmutableMap.<String, Serializable>builder()
                    .put(ARG_TOKEN, PfbTestUtils.BEARER_TOKEN)
                    .put(ARG_URL, manifestUrl.toString())
                    .put(ARG_COLLECTION, collectionId.toString())
                    .put(ARG_IMPORT_JOB_INPUT, ImportJobInput.from(importRequest))
                    .build())
            .getJobDetail();
    when(context.getMergedJobDataMap()).thenReturn(jobDetail.getJobDataMap());
    when(context.getJobDetail()).thenReturn(jobDetail);

    pfbManifestQuartzJob.execute(context);

    return jobId;
  }

  PfbQuartzJob buildPfbQuartzJob() {
    return new PfbQuartzJob(
        jobDao,
        recordSourceFactory,
        recordSinkFactory,
        batchWriteService,
        activityLogger,
        observationRegistry,
        importMetrics,
        snapshotSupportFactory,
        dataImportProperties,
        importDetailsRetriever,
        drsService,
        protectedDataSupport);
  }
}
