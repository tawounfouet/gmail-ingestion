"""Gmail persistence adapters."""

from .attachment_binary import AttachmentBinaryWriter, ExistingAttachmentBinary
from .checkpoint_store import (
    CheckpointConflictError,
    CheckpointNotFoundError,
    CheckpointStore,
    CheckpointStoreError,
    GmailCheckpointStore,
    LocalCheckpointStore,
    SnapshotRecoveryStore,
)
from .history_receipt_store import (
    HISTORY_RECEIPT_SCHEMA_VERSION,
    GmailHistoryReceiptStore,
    HistoryEventReceipt,
    LocalHistoryReceiptStore,
)
from .history_writer import HistoryEventWriter, IncrementalManifestWriter, RawHistoryWriter
from .incremental_mutation_writer import IncrementalMutationWriter
from .labels_writer import LabelsParquetWriter, LabelsWriteResult
from .message_analysis import MessageAnalysisWriter, downloaded_attachment_records
from .parquet import NormalizedParquetWriter, NormalizedParquetWriteResult
from .private_artifact_store import PrivateArtifactStore, quarantine_unreadable
from .projection_baseline_writer import (
    ProjectionBaselineParquetWriter,
    ProjectionBaselineWriteError,
    ProjectionBaselineWriteResult,
)
from .projection_batch_reader import LocalProjectionBatchReader, ProjectionBatchReadError
from .projection_dataset_store import (
    LocalProjectionDatasetStore,
    NormalizedBaselineReader,
    ProjectionBaseline,
    ProjectionDatasetError,
    ProjectionDatasetWriteResult,
)
from .projection_store import (
    LocalProjectionStore,
    ProjectionConflictError,
    ProjectionNotFoundError,
    ProjectionStoreError,
)
from .raw_labels import RawLabelsWriter
from .raw_message_writer import RawMessageWriter

__all__ = [
    "AttachmentBinaryWriter",
    "CheckpointConflictError",
    "CheckpointNotFoundError",
    "CheckpointStore",
    "CheckpointStoreError",
    "ExistingAttachmentBinary",
    "GmailCheckpointStore",
    "GmailHistoryReceiptStore",
    "HISTORY_RECEIPT_SCHEMA_VERSION",
    "HistoryEventReceipt",
    "HistoryEventWriter",
    "IncrementalManifestWriter",
    "IncrementalMutationWriter",
    "LabelsParquetWriter",
    "LabelsWriteResult",
    "LocalCheckpointStore",
    "LocalHistoryReceiptStore",
    "MessageAnalysisWriter",
    "NormalizedParquetWriteResult",
    "NormalizedParquetWriter",
    "LocalProjectionBatchReader",
    "LocalProjectionDatasetStore",
    "NormalizedBaselineReader",
    "PrivateArtifactStore",
    "ProjectionBaseline",
    "ProjectionBatchReadError",
    "ProjectionDatasetError",
    "ProjectionDatasetWriteResult",
    "ProjectionBaselineParquetWriter",
    "ProjectionBaselineWriteError",
    "ProjectionBaselineWriteResult",
    "ProjectionConflictError",
    "ProjectionNotFoundError",
    "ProjectionStoreError",
    "LocalProjectionStore",
    "RawHistoryWriter",
    "RawLabelsWriter",
    "RawMessageWriter",
    "SnapshotRecoveryStore",
    "downloaded_attachment_records",
    "quarantine_unreadable",
]
