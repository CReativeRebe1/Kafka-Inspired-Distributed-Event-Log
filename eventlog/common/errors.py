"""Error model shared by every component.

The wire carries an ``ErrorCode`` (see ``eventlog.proto``). Inside a process, failures are
raised as an ``EventLogError`` subclass so that callers can ``except`` on intent rather than
parsing codes. ``ErrorCode`` values mirror the protobuf enum one-to-one.
"""
from __future__ import annotations

from enum import IntEnum


class ErrorCode(IntEnum):
    NONE = 0
    UNKNOWN = 1
    NOT_CONTROLLER = 2
    NOT_LEADER = 3
    FENCED_EPOCH = 4
    UNKNOWN_LEADER_EPOCH = 5
    UNKNOWN_TOPIC_OR_PARTITION = 6
    OFFSET_OUT_OF_RANGE = 7
    REQUEST_TIMED_OUT = 8
    LEASE_EXPIRED = 9
    NOT_ENOUGH_REPLICAS = 10
    TOPIC_ALREADY_EXISTS = 11
    INVALID_REQUEST = 12
    UNKNOWN_MEMBER = 13
    ILLEGAL_GENERATION = 14
    REBALANCE_IN_PROGRESS = 15
    NOT_PARTITION_OWNER = 16
    CORRUPT_RECORD = 17
    LEADER_NOT_AVAILABLE = 18

    @property
    def retriable(self) -> bool:
        """Errors a client should handle by refreshing metadata and retrying."""
        return self in _RETRIABLE


_RETRIABLE = {
    ErrorCode.NOT_CONTROLLER,
    ErrorCode.NOT_LEADER,
    ErrorCode.FENCED_EPOCH,
    ErrorCode.UNKNOWN_LEADER_EPOCH,
    ErrorCode.REQUEST_TIMED_OUT,
    ErrorCode.LEASE_EXPIRED,
    ErrorCode.NOT_ENOUGH_REPLICAS,
    ErrorCode.LEADER_NOT_AVAILABLE,
    ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,  # metadata may simply be stale
}


class EventLogError(Exception):
    """Base error. ``code`` maps the exception back onto the wire."""

    code: ErrorCode = ErrorCode.UNKNOWN

    def __init__(self, message: str = "", code: ErrorCode | None = None) -> None:
        if code is not None:
            self.code = code
        super().__init__(message or self.code.name)

    @property
    def retriable(self) -> bool:
        return self.code.retriable


class NotLeaderError(EventLogError):
    code = ErrorCode.NOT_LEADER


class FencedEpochError(EventLogError):
    code = ErrorCode.FENCED_EPOCH


class UnknownLeaderEpochError(EventLogError):
    code = ErrorCode.UNKNOWN_LEADER_EPOCH


class UnknownTopicOrPartitionError(EventLogError):
    code = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION


class OffsetOutOfRangeError(EventLogError):
    code = ErrorCode.OFFSET_OUT_OF_RANGE


class RequestTimedOutError(EventLogError):
    code = ErrorCode.REQUEST_TIMED_OUT


class LeaseExpiredError(EventLogError):
    code = ErrorCode.LEASE_EXPIRED


class NotControllerError(EventLogError):
    code = ErrorCode.NOT_CONTROLLER

    def __init__(self, leader_hint: str = "") -> None:
        super().__init__(f"not controller (leader hint: {leader_hint or '?'})")
        self.leader_hint = leader_hint


class CorruptRecordError(EventLogError):
    code = ErrorCode.CORRUPT_RECORD


class InvalidRequestError(EventLogError):
    code = ErrorCode.INVALID_REQUEST


class GroupError(EventLogError):
    """Consumer-group protocol errors (UNKNOWN_MEMBER, ILLEGAL_GENERATION, ...)."""


class CommitFailedError(GroupError):
    """Offset commit rejected because this consumer no longer owns the partition/generation."""


def error_for(code: int, message: str = "") -> EventLogError:
    """Build the most specific exception for a wire error code."""
    code = ErrorCode(code)
    cls = {
        ErrorCode.NOT_LEADER: NotLeaderError,
        ErrorCode.FENCED_EPOCH: FencedEpochError,
        ErrorCode.UNKNOWN_LEADER_EPOCH: UnknownLeaderEpochError,
        ErrorCode.UNKNOWN_TOPIC_OR_PARTITION: UnknownTopicOrPartitionError,
        ErrorCode.OFFSET_OUT_OF_RANGE: OffsetOutOfRangeError,
        ErrorCode.REQUEST_TIMED_OUT: RequestTimedOutError,
        ErrorCode.LEASE_EXPIRED: LeaseExpiredError,
        ErrorCode.CORRUPT_RECORD: CorruptRecordError,
        ErrorCode.INVALID_REQUEST: InvalidRequestError,
    }.get(code)
    if cls is not None:
        return cls(message)
    if code in (ErrorCode.UNKNOWN_MEMBER, ErrorCode.ILLEGAL_GENERATION,
                ErrorCode.REBALANCE_IN_PROGRESS, ErrorCode.NOT_PARTITION_OWNER):
        return GroupError(message, code)
    return EventLogError(message, code)
