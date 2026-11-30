"""Producer: route by key, batch per partition, send to the leader, retry until committed.

    send() ─> Partitioner ─> RecordAccumulator[partition] ─> PartitionSender (1 in flight)
                                                                  │ Produce(epoch) to leader
                                                     retriable error: refresh metadata, retry

Delivery semantics: at-least-once. A record is acknowledged only once it is committed
(acks=all, i.e. stored on a majority). If an ack is lost (timeout, leader crash after the
commit) the batch is retried, so it may be written twice; it is never acknowledged and then
lost. Ordering: exactly one batch is in flight per partition and a failed batch is retried
before any later one, so order within a partition matches ``send()`` order (duplicates
from a retry are adjacent and in order).
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field

from eventlog.client.cluster import ControllerClient, MetadataCache
from eventlog.client.partitioner import PARTITIONERS, Partitioner
from eventlog.common.errors import ErrorCode, EventLogError, RequestTimedOutError, error_for
from eventlog.common.rpc import TRANSPORT_ERRORS, ChannelPool
from eventlog.common.types import TopicPartition
from eventlog.common.util import cancel_and_wait, spawn
from eventlog.proto import eventlog_pb2 as pb

log = logging.getLogger("producer")


@dataclass(frozen=True)
class ProducerConfig:
    # 0 = "natural batching": records that arrive while a batch is in flight form the next
    # batch, with no timer. (A linger timer is costly on Windows, where asyncio timers have
    # ~15.6 ms resolution, so linger_ms=2 really waits ~16 ms.)
    linger_ms: int = 0
    batch_size: int = 1000             # max records per batch
    request_timeout_ms: int = 5000     # broker waits this long for the commit (acks=all)
    delivery_timeout_ms: int = 30000   # give up on a record after this long
    retry_backoff_ms: int = 100
    partitioner: str = "hash"


@dataclass(frozen=True)
class RecordMetadata:
    topic: str
    partition: int
    offset: int
    attempts: int = 1


@dataclass
class _Pending:
    record: pb.Record
    future: asyncio.Future
    enqueued: float = field(default_factory=time.monotonic)


class PartitionSender:
    """Owns the queue of one partition and sends its batches one at a time."""

    def __init__(self, producer: Producer, tp: TopicPartition) -> None:
        self.producer = producer
        self.tp = tp
        self.queue: deque[_Pending] = deque()
        self.wakeup = asyncio.Event()
        self.busy = False
        self.idle = asyncio.Event()       # set when nothing is queued or in flight (flush)
        self.idle.set()
        self.task = spawn(self._run(), f"sender-{tp}", log)

    def enqueue(self, item: _Pending) -> None:
        self.queue.append(item)
        self.idle.clear()
        self.wakeup.set()

    async def _run(self) -> None:
        cfg = self.producer.config
        while True:
            if not self.queue:
                self.wakeup.clear()
                await self.wakeup.wait()
            if cfg.linger_ms and len(self.queue) < cfg.batch_size:
                await asyncio.sleep(cfg.linger_ms / 1000)
            batch = [self.queue.popleft() for _ in range(min(cfg.batch_size, len(self.queue)))]
            if batch:
                self.busy = True
                try:
                    await self.producer._send_batch(self.tp, batch)
                finally:
                    self.busy = False
            if not self.queue:
                self.idle.set()


class Producer:
    def __init__(self, bootstrap: list[str], config: ProducerConfig = ProducerConfig(),
                 pool: ChannelPool | None = None) -> None:
        self.config = config
        self.pool = pool or ChannelPool()
        self._own_pool = pool is None
        self.controller = ControllerClient(bootstrap, self.pool)
        self.metadata = MetadataCache(self.controller)
        self.partitioner: Partitioner = PARTITIONERS[config.partitioner]()
        self._senders: dict[TopicPartition, PartitionSender] = {}
        self.stats = {"acked": 0, "retries": 0, "failed": 0}

    async def start(self) -> Producer:
        await self.metadata.refresh(min_interval=0)
        return self

    async def __aenter__(self) -> Producer:
        return await self.start()

    async def __aexit__(self, *exc) -> None:
        await self.close()

    # ------------------------------------------------------------------ public API
    async def send(self, topic: str, value: bytes, key: bytes | None = None,
                   partition: int | None = None) -> RecordMetadata:
        """Send one record and wait until it is committed."""
        await self.metadata.num_partitions(topic)          # make sure the topic is known
        return await self.send_nowait(topic, value, key, partition)

    def send_nowait(self, topic: str, value: bytes, key: bytes | None = None,
                    partition: int | None = None) -> asyncio.Future:
        """Enqueue a record (topic metadata must already be loaded, e.g. after ``send`` or
        ``start``); the returned future resolves to ``RecordMetadata`` once committed."""
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        n = self.metadata.topics.get(topic)
        if n is None:
            fut.set_exception(error_for(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, f"unknown topic {topic}"))
            return fut
        p = partition if partition is not None else self.partitioner.partition(topic, key, n)
        tp = TopicPartition(topic, p)
        sender = self._senders.get(tp)
        if sender is None:
            sender = self._senders[tp] = PartitionSender(self, tp)
        rec = pb.Record(value=value, key=key or b"", has_key=key is not None,
                        timestamp_ms=int(time.time() * 1000))
        sender.enqueue(_Pending(rec, fut))
        return fut

    async def flush(self) -> None:
        await asyncio.gather(*(s.idle.wait() for s in list(self._senders.values())))

    async def close(self) -> None:
        await self.flush()
        await cancel_and_wait(*(s.task for s in self._senders.values()))
        if self._own_pool:
            await self.pool.close()

    # ------------------------------------------------------------------ send + retry
    async def _send_batch(self, tp: TopicPartition, batch: list[_Pending]) -> None:
        cfg = self.config
        deadline = batch[0].enqueued + cfg.delivery_timeout_ms / 1000
        attempts = 0
        last_error: Exception = RequestTimedOutError("delivery timeout")
        while time.monotonic() < deadline:
            attempts += 1
            leader = self.metadata.leader(tp)
            if leader is None:
                await self._backoff_and_refresh()
                continue
            target, epoch = leader
            try:
                resp = await self.pool.broker(target).Produce(pb.ProduceRequest(
                    topic=tp.topic, partition=tp.partition, leader_epoch=epoch,
                    records=[b.record for b in batch], timeout_ms=cfg.request_timeout_ms),
                    timeout=cfg.request_timeout_ms / 1000 + 2)
            except TRANSPORT_ERRORS as e:
                last_error = e
                self.stats["retries"] += 1
                await self._backoff_and_refresh()
                continue
            if resp.error == ErrorCode.NONE:
                for i, item in enumerate(batch):
                    if not item.future.done():
                        item.future.set_result(RecordMetadata(tp.topic, tp.partition,
                                                              resp.base_offset + i, attempts))
                self.stats["acked"] += len(batch)
                return
            last_error = error_for(resp.error, resp.message)
            if not ErrorCode(resp.error).retriable:
                break
            self.stats["retries"] += 1
            log.debug("%s: produce attempt %d failed: %s", tp, attempts, ErrorCode(resp.error).name)
            await self._backoff_and_refresh()
        self.stats["failed"] += len(batch)
        for item in batch:
            if not item.future.done():
                item.future.set_exception(last_error if isinstance(last_error, EventLogError)
                                          else EventLogError(str(last_error)))

    async def _backoff_and_refresh(self) -> None:
        await asyncio.sleep(self.config.retry_backoff_ms / 1000)
        try:
            await self.metadata.refresh()
        except EventLogError:
            pass
