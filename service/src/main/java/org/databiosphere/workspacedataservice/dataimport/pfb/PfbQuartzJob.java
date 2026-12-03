package org.databiosphere.workspacedataservice.dataimport.pfb;

import static org.databiosphere.workspacedataservice.dataimport.pfb.PfbRecordConverter.ID_FIELD;
import static org.databiosphere.workspacedataservice.generated.ImportRequestServerModel.TypeEnum.PFB;
import static org.databiosphere.workspacedataservice.recordsource.RecordSource.ImportMode.BASE_ATTRIBUTES;
import static org.databiosphere.workspacedataservice.recordsource.RecordSource.ImportMode.RELATIONS;
import static org.databiosphere.workspacedataservice.shared.model.Schedulable.ARG_URL;
import static org.databiosphere.workspacedataservice.shared.model.job.JobType.DATA_IMPORT;

import bio.terra.pfb.PfbReader;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericRecord;
import org.databiosphere.workspacedataservice.activitylog.ActivityLogger;
import org.databiosphere.workspacedataservice.config.DataImportProperties;
import org.databiosphere.workspacedataservice.dao.JobDao;
import org.databiosphere.workspacedataservice.dataimport.ImportDetails;
import org.databiosphere.workspacedataservice.dataimport.ImportDetailsRetriever;
import org.databiosphere.workspacedataservice.dataimport.ImportRequirements;
import org.databiosphere.workspacedataservice.dataimport.ImportRequirementsFactory;
import org.databiosphere.workspacedataservice.dataimport.protecteddatasupport.ProtectedDataSupport;
import org.databiosphere.workspacedataservice.dataimport.snapshotsupport.MultiCloudSnapshotSupportFactory;
import org.databiosphere.workspacedataservice.dataimport.snapshotsupport.SnapshotSupport;
import org.databiosphere.workspacedataservice.jobexec.JobDataMapReader;
import org.databiosphere.workspacedataservice.jobexec.QuartzJob;
import org.databiosphere.workspacedataservice.metrics.ImportMetrics;
import org.databiosphere.workspacedataservice.recordsink.RawlsAttributePrefixer.PrefixStrategy;
import org.databiosphere.workspacedataservice.recordsink.RecordSink;
import org.databiosphere.workspacedataservice.recordsink.RecordSinkFactory;
import org.databiosphere.workspacedataservice.recordsource.RecordSource.ImportMode;
import org.databiosphere.workspacedataservice.recordsource.RecordSourceFactory;
import org.databiosphere.workspacedataservice.service.BatchWriteService;
import org.databiosphere.workspacedataservice.service.DrsService;
import org.databiosphere.workspacedataservice.service.model.BatchWriteResult;
import org.databiosphere.workspacedataservice.service.model.exception.DataImportException;
import org.databiosphere.workspacedataservice.service.model.exception.PfbImportException;
import org.databiosphere.workspacedataservice.service.model.exception.PfbParsingException;
import org.databiosphere.workspacedataservice.shared.model.RecordType;
import org.databiosphere.workspacedataservice.shared.model.WorkspaceId;
import org.quartz.JobExecutionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;

/** Shell/starting point for PFB import via Quartz. */
@Component
public class PfbQuartzJob extends QuartzJob {

  public static final String SNAPSHOT_ID_IDENTIFIER = "source_datarepo_snapshot_id";

  private final Logger logger = LoggerFactory.getLogger(this.getClass());

  private final BatchWriteService batchWriteService;
  private final ActivityLogger activityLogger;
  private final RecordSourceFactory recordSourceFactory;
  private final RecordSinkFactory recordSinkFactory;
  private final MultiCloudSnapshotSupportFactory snapshotSupportFactory;
  private final ImportDetailsRetriever importDetailsRetriever;
  private final ImportMetrics importMetrics;
  private final DrsService drsService;
  private final ProtectedDataSupport protectedDataSupport;
  private final ImportRequirementsFactory importRequirementsFactory;

  public PfbQuartzJob(
      JobDao jobDao,
      RecordSourceFactory recordSourceFactory,
      RecordSinkFactory recordSinkFactory,
      BatchWriteService batchWriteService,
      ActivityLogger activityLogger,
      ObservationRegistry observationRegistry,
      ImportMetrics importMetrics,
      MultiCloudSnapshotSupportFactory snapshotSupportFactory,
      DataImportProperties dataImportProperties,
      ImportDetailsRetriever importDetailsRetriever,
      DrsService drsService,
      ProtectedDataSupport protectedDataSupport) {
    super(jobDao, observationRegistry, dataImportProperties);
    this.recordSourceFactory = recordSourceFactory;
    this.recordSinkFactory = recordSinkFactory;
    this.batchWriteService = batchWriteService;
    this.activityLogger = activityLogger;
    this.snapshotSupportFactory = snapshotSupportFactory;
    this.importDetailsRetriever = importDetailsRetriever;
    this.importMetrics = importMetrics;
    this.drsService = drsService;
    this.protectedDataSupport = protectedDataSupport;
    this.importRequirementsFactory =
        new ImportRequirementsFactory(dataImportProperties.getSources());
  }

  @Override
  protected void annotateObservation(Observation observation) {
    observation.lowCardinalityKeyValue("jobType", DATA_IMPORT.toString());
    observation.lowCardinalityKeyValue("importType", PFB.toString());
  }

  @Override
  protected void executeInternal(UUID jobId, JobExecutionContext context) {
    // Grab the PFB uri from the job's data map
    JobDataMapReader jobData = JobDataMapReader.fromContext(context);
    URI uri = jobData.getURI(ARG_URL);

    // if the URI is a DRS URI, resolve it to get the actual URL
    if (this.drsService.isDrsUri(uri)) {
      uri = this.drsService.resolveDrsUri(uri);
    }

    ImportDetails details = importDetailsRetriever.fetch(jobId, jobData, PrefixStrategy.PFB);

    // HTTP connections #0 and #1 to the PFB: auth domains and snapshot links.
    applyImportRequirements(uri.toString(), uri, details.workspaceId());

    // Import all the tables and rows inside the PFB.
    try (RecordSink recordSink = recordSinkFactory.buildRecordSink(details)) {
      // This is HTTP connection #2 to the PFB.
      logger.info("Importing tables and rows from this PFB...");
      BatchWriteResult result = importPfb(uri.toString(), recordSink, BASE_ATTRIBUTES);

      // This is HTTP connection #3 to the PFB.
      logger.info("Updating tables and rows from this PFB with relations...");
      // TODO: merging batch results may have unexpected behavior until BatchWriteResult can
      //   group its merged results under import mode; most notably, relations will be double
      //   counted
      result.merge(importPfb(uri.toString(), recordSink, RELATIONS));
      // complete the RecordSink

      importMetrics
          .recordUpsertDistributionSummary()
          .distributionSummary()
          .record(result.getTotalUpdatedCount());

      recordSink.success();
    } catch (DataImportException e) {
      throw new PfbImportException(e.getMessage(), e);
    }

    // TODO(AJ-1453): save the result of importTables and persist them to the job
  }

  /**
   * Translate one PFB into records and write them to a {@link RecordSink} the caller opened and
   * will close. Reads the whole PFB once, so a two-pass import calls this twice: first with {@link
   * ImportMode#BASE_ATTRIBUTES}, then with {@link ImportMode#RELATIONS}, because a relation can
   * only point at a record that already exists.
   *
   * <p>A batch import calls this for every PFB in the batch, into one sink.
   *
   * @param pfbLocation a signed URL to the PFB, or the path of a PFB already downloaded to local
   *     disk
   * @param recordSink where the records go; this method neither closes it nor calls {@link
   *     RecordSink#success()}
   * @param importMode which pass to run
   * @return how many records of each type were written
   */
  protected BatchWriteResult importPfb(
      String pfbLocation, RecordSink recordSink, ImportMode importMode) {
    return withPfbStream(pfbLocation, stream -> importTables(stream, recordSink, importMode));
  }

  /**
   * The per-PFB access check: inspect the PFB's contents for snapshot ids and an NRES consent
   * group, apply the configured auth domains to the workspace when the contents call for it, then
   * link the workspace to every snapshot the PFB names. Throws if the workspace's policies conflict
   * with a snapshot's.
   *
   * <p>A batch import calls this once for every PFB in the batch.
   *
   * @param pfbLocation where to read the PFB: a signed URL, or the path of a PFB already downloaded
   *     to local disk
   * @param sourceUrl the URL the PFB came from. The configured import sources are matched against
   *     this URL, never against a local path, so a downloaded PFB gets the same requirements as one
   *     read straight from its URL.
   * @param workspaceId the destination workspace
   */
  protected void applyImportRequirements(
      String pfbLocation, URI sourceUrl, WorkspaceId workspaceId) {
    // Early PFB content inspection to determine if auth domains should be applied
    // This is HTTP connection #0 to the PFB.
    logger.info("Inspecting PFB content for auth domain requirements...");
    Set<UUID> snapshotIds = withPfbStream(pfbLocation, this::findSnapshots);
    logger.info("Found {} unique snapshot IDs in PFB", snapshotIds.size());
    boolean hasNresConsent = false;
    if (snapshotIds.isEmpty()) {
      hasNresConsent = withPfbStream(pfbLocation, this::hasNresConsentGroup);
      logger.info("NRES consent group present in PFB: {}", hasNresConsent);
    }
    ImportRequirements requirements = importRequirementsFactory.getRequirementsForImport(sourceUrl);

    // If we skipped auth domains earlier, but now there is neither an NRES consent group nor any
    // snapshots,
    // apply the configured auth domains now.
    if (!requirements.requiredAuthDomainGroups().isEmpty()
        && !requirements.alwaysApplyAuthDomains()
        && snapshotIds.isEmpty()
        && !hasNresConsent) {
      logger.info("Applying auth domain groups based on PFB content analysis...");
      protectedDataSupport.addAuthDomainGroupsToWorkspace(
          workspaceId, requirements.requiredAuthDomainGroups());
    }

    // Find all the snapshot ids in the PFB, then create or verify references from the
    // workspace to the snapshot for each of those snapshot ids.
    // This will throw an exception if there are policy conflicts between the workspace
    // and the snapshots.
    //
    // This is HTTP connection #1 to the PFB (reusing snapshotIds from earlier).
    logger.info("Linking snapshots...");
    linkSnapshots(snapshotIds, workspaceId);
  }

  /**
   * definition for some function that consumes a PFB stream (as a DataFileStream<GenericRecord>)
   */
  @FunctionalInterface
  public interface PfbStreamConsumer<T> {
    T run(DataFileStream<GenericRecord> dataStream);
  }

  /**
   * convenience wrapper function to execute a PfbStreamConsumer on a PFB at a given uri, handling
   * opening and closing of a DataFileStream for that PFB.
   *
   * @param uri location of the PFB
   * @param consumer code to execute against the PFB's contents
   */
  <T> T withPfbStream(URI uri, PfbStreamConsumer<T> consumer) {
    return withPfbStream(uri.toString(), consumer);
  }

  /**
   * As {@link #withPfbStream(URI, PfbStreamConsumer)}, for a PFB at a URL or at a local file path;
   * the PFB library reads either.
   *
   * @param pfbLocation a URL to the PFB, or the path of a PFB on local disk
   * @param consumer code to execute against the PFB's contents
   */
  <T> T withPfbStream(String pfbLocation, PfbStreamConsumer<T> consumer) {
    try (DataFileStream<GenericRecord> dataStream =
        PfbReader.getGenericRecordsStream(pfbLocation)) {
      return consumer.run(dataStream);
    } catch (Exception e) {
      throw new PfbParsingException("Error processing PFB: " + e.getMessage(), e);
    }
  }

  /**
   * Given a DataFileStream representing a PFB, import all the tables and rows inside that PFB.
   *
   * @param dataStream stream representing the PFB.
   * @param recordSink the {@link RecordSink} which directs the records to their destination
   * @param importMode indicating whether to import all data in the tables or only the relations
   */
  BatchWriteResult importTables(
      DataFileStream<GenericRecord> dataStream, RecordSink recordSink, ImportMode importMode) {
    BatchWriteResult result =
        batchWriteService.batchWrite(
            recordSourceFactory.forPfb(dataStream, importMode),
            recordSink,
            /* recordType= */ null, // record type is determined later
            /* primaryKey= */ ID_FIELD); // PFBs currently only use ID_FIELD as primary key

    result
        .entrySet()
        .forEach(
            entry -> {
              RecordType recordType = entry.getKey();
              int quantity = entry.getValue();
              activityLogger.saveEventForCurrentUser(
                  user -> user.upserted().record().withRecordType(recordType).ofQuantity(quantity));
            });

    return result;
  }

  /**
   * Given a DataFileStream representing a PFB, find all the unique snapshot ids in the PFB by
   * looking in the "source_datarepo_snapshot_id" column of each row in the PFB
   *
   * @param dataStream stream representing the PFB.
   * @return unique UUIDs found in the PFB
   */
  Set<UUID> findSnapshots(DataFileStream<GenericRecord> dataStream) {
    // translate the Avro DataFileStream into a Java stream
    Stream<GenericRecord> recordStream =
        StreamSupport.stream(
            Spliterators.spliteratorUnknownSize(dataStream.iterator(), Spliterator.ORDERED), false);

    // process the stream into a list of unique snapshotIds
    return recordStream
        .map(rec -> rec.get("object")) // Records in a pfb are stored under the key "object"
        .filter(GenericRecord.class::isInstance) // which we expect to be a GenericRecord
        .map(GenericRecord.class::cast)
        .filter(obj -> obj.hasField(SNAPSHOT_ID_IDENTIFIER)) // avoid exception if field nonexistent
        .map(obj -> obj.get(SNAPSHOT_ID_IDENTIFIER)) // get the source_datarepo_snapshot_id value
        .filter(Objects::nonNull) // expect source_datarepo_snapshot_id to be non-null
        .map(obj -> maybeUuid(obj.toString()))
        .filter(Objects::nonNull) // find only the unique snapshotids
        .collect(Collectors.toSet());
  }

  /**
   * Given a list of snapshot ids, create references from the workspace to the snapshot for each id
   * that does not already have a reference.
   *
   * @param snapshotIds the list of snapshot ids to create or verify references.
   */
  protected void linkSnapshots(Set<UUID> snapshotIds, WorkspaceId workspaceId) {
    // list existing snapshots linked to this workspace
    SnapshotSupport snapshotSupport = snapshotSupportFactory.buildSnapshotSupport(workspaceId);
    boolean snapshotLinkResult = snapshotSupport.linkSnapshots(snapshotIds);

    // record metrics
    importMetrics
        .snapshotsConsideredDistributionSummary()
        .distributionSummary()
        .record(snapshotIds.size());
    if (snapshotLinkResult) {
      importMetrics
          .snapshotsLinkedDistributionSummary()
          .distributionSummary()
          .record(snapshotIds.size());
    }
  }

  @Nullable
  private UUID maybeUuid(String input) {
    try {
      return UUID.fromString(input);
    } catch (Exception e) {
      logger.warn("found unparseable snapshot id '{}' in PFB contents", input);
      return null;
    }
  }

  /** Check if the PFB contains any anvil_dataset records with consent_group set to NRES */
  boolean hasNresConsentGroup(DataFileStream<GenericRecord> dataStream) {
    Stream<GenericRecord> recordStream =
        StreamSupport.stream(
            Spliterators.spliteratorUnknownSize(dataStream.iterator(), Spliterator.ORDERED), false);

    // Collect all consent groups from anvil_dataset records
    List<Object> consentGroups =
        recordStream
            .filter(rec -> "anvil_dataset".equals(rec.get("name").toString()))
            .map(rec -> rec.get("object"))
            .filter(GenericRecord.class::isInstance)
            .map(GenericRecord.class::cast)
            .filter(anvilDataset -> anvilDataset.hasField("consent_group"))
            .map(anvilDataset -> anvilDataset.get("consent_group"))
            .filter(Objects::nonNull)
            .filter(
                consentGroup -> {
                  if (consentGroup instanceof java.util.Collection) {
                    return !((java.util.Collection<?>) consentGroup).isEmpty();
                  } else {
                    return !consentGroup.toString().isEmpty();
                  }
                })
            .toList();

    // Must have at least one consent group AND all must be NRES
    if (consentGroups.isEmpty()) {
      return false;
    }

    return consentGroups.stream()
        .allMatch(
            consentGroup -> {
              if (consentGroup instanceof java.util.Collection) {
                return ((java.util.Collection<?>) consentGroup)
                    .stream()
                        .filter(Objects::nonNull)
                        .allMatch(item -> "NRES".equals(String.valueOf(item)));
              } else {
                return "NRES".equals(String.valueOf(consentGroup));
              }
            });
  }
}
