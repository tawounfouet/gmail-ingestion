"""Gmail domain models."""

from .account import GmailAccount
from .attachment import AttachmentCandidate, AttachmentDownloadStatus, AttachmentRecord
from .checkpoint import CHECKPOINT_SCHEMA_VERSION, CheckpointState, GmailCheckpoint
from .filter import DateRange, GmailFilter, ResolvedDateRange
from .history import (
    GmailHistoryEvent,
    GmailHistoryEventType,
    GmailHistoryMappingError,
    HistoryProcessingStatus,
    map_history_events,
    map_message_added_events,
)
from .label import SPAM_TRASH_LABEL_IDS, GmailLabel
from .message import MessageDiscoveryRecord, MessageFetchStatus

__all__ = [
    "AttachmentCandidate",
    "AttachmentDownloadStatus",
    "AttachmentRecord",
    "CHECKPOINT_SCHEMA_VERSION",
    "CheckpointState",
    "DateRange",
    "GmailAccount",
    "GmailCheckpoint",
    "GmailFilter",
    "GmailHistoryEvent",
    "GmailHistoryEventType",
    "GmailHistoryMappingError",
    "GmailLabel",
    "HistoryProcessingStatus",
    "MessageDiscoveryRecord",
    "MessageFetchStatus",
    "ResolvedDateRange",
    "SPAM_TRASH_LABEL_IDS",
    "map_history_events",
    "map_message_added_events",
]
