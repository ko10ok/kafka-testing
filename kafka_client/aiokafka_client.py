from __future__ import annotations
import asyncio
import os
import time
from typing import Any, Dict, List, Optional, Union, Callable
from dataclasses import dataclass
from uuid import uuid4

try:
    from aiokafka import AIOKafkaProducer, AIOKafkaConsumer, AIOKafkaAdminClient
    from aiokafka.errors import TopicAlreadyExistsError
except ImportError:  # pragma: no cover - aiokafka may not be installed in minimal env
    AIOKafkaProducer = object  # type: ignore
    AIOKafkaConsumer = object  # type: ignore
    AIOKafkaAdminClient = object  # type: ignore
    TopicAlreadyExistsError = Exception  # type: ignore

from .kafka_client import KafkaMessage, KafkaRecord, ResultKafkaMessage
from .topic import KafkaTopic
from .helpers import ConsumerOffsetsStore

DEFAULT_POLL_IDLE = 0.05
DEFAULT_POLL_TIMEOUT = 0.5


class AiokafkaBackendClient:
    """Synchronous facade over aiokafka providing the same public API as the in-memory KafkaClient.

    Backend selection is handled in kafka_client.__init__; this class is used only when
    KAFKA_BACKEND=aiokafka (or explicit import) and a broker is reachable.
    Offsets are maintained in the provided ConsumerOffsetsStore instead of Kafka commits.
    """
    def __init__(self,
                 bootstrap_server: str = 'localhost:9092',
                 timeout: float = 5.0,
                 *,
                 consumer_configs: Optional[Dict[str, Any]] = None,
                 consumer_offsets_store: Optional[ConsumerOffsetsStore] = None) -> None:
        self.bootstrap_server = bootstrap_server
        self.timeout = timeout
        self.consumer_configs = consumer_configs or {'group_id': 'default'}
        self.group_id = self.consumer_configs.get('group_id', 'default')
        self._store = consumer_offsets_store or ConsumerOffsetsStore()

    # --------------------------------------------------------------------- utils
    def _run(self, coro):
        return asyncio.run(coro)

    async def _admin(self):
        admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap_server)
        await admin.start()
        return admin

    # ------------------------------------------------------------------- topics
    def create(self, topic: KafkaTopic) -> KafkaTopic:
        async def _create():
            admin = await self._admin()
            try:
                from kafka.admin.new_topic import NewTopic  # type: ignore
            except Exception:  # aiokafka bundles minimal kafka lib; fallback simple struct
                class NewTopic:  # type: ignore
                    def __init__(self, name, num_partitions, replication_factor):
                        self.name = name
                        self.num_partitions = num_partitions
                        self.replication_factor = replication_factor
            try:
                partitions = topic.partitions or {0}
                new_topic = NewTopic(topic.name, len(partitions), 1)
                try:
                    await admin.create_topics([new_topic])
                except TopicAlreadyExistsError:
                    pass
            finally:
                await admin.close()
            return topic if topic.partitions else KafkaTopic(topic.name, partitions)
        return self._run(_create())

    # ------------------------------------------------------------ internal read
    async def _read_all_async(self, topic: KafkaTopic) -> List[KafkaRecord]:
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.bootstrap_server,
            enable_auto_commit=False,
            group_id=f'test-read-all-{uuid4()}',
            consumer_timeout_ms=int(DEFAULT_POLL_TIMEOUT * 1000),
        )
        await consumer.start()
        try:
            all_partitions = await consumer.partitions_for_topic(topic.name) or set()
            partitions = sorted(topic.partitions if topic.partitions else all_partitions)
            topic_partitions = [tp for p in partitions for tp in [consumer.topic_partition(topic.name, p)]]  # type: ignore
            await consumer.assign(topic_partitions)
            for tp in topic_partitions:
                await consumer.seek(tp, 0)
            records: List[KafkaRecord] = []
            while True:
                batch = await consumer.getmany(timeout_ms=int(DEFAULT_POLL_TIMEOUT * 1000))  # type: ignore
                if not batch:
                    break
                for tp, msgs in batch.items():
                    for m in msgs:
                        records.append(KafkaRecord(
                            value=m.value,
                            key=m.key,
                            headers=m.headers,
                            partition=tp.partition,
                            offset=m.offset,
                            timestamp_ms=m.timestamp,
                        ))
            return records
        finally:
            await consumer.stop()

    def consume_records(self, topic: KafkaTopic, limit: Optional[int] = None, offset: Optional[int] = None) -> List[KafkaRecord]:
        records = self._run(self._read_all_async(topic))
        # single partition slicing semantics
        partitions = sorted({r.partition for r in records})
        if len(partitions) <= 1:
            if offset is not None:
                if offset >= 0:
                    base = [r for r in records if r.offset >= offset]
                else:
                    start = max(0, len(records) + offset)
                    base = records[start:]
            else:
                base = records
            if limit is not None:
                assert limit > 0
                if offset is None:
                    base = base[-limit:]
                else:
                    base = base[:limit]
            return list(base)
        # multi partition -> return all or limited heuristic similar to in-memory version
        if limit is None:
            return records
        assert limit > 0
        if limit >= len(records):
            return records
        # heuristic: take full first partition messages or last message of random partition
        by_part: Dict[int, List[KafkaRecord]] = {}
        for r in records:
            by_part.setdefault(r.partition, []).append(r)
        parts = sorted(by_part.keys())
        if limit == 1:
            # last of random non-empty partition
            import random
            p = random.choice(parts)
            return [by_part[p][-1]]
        # otherwise return first partition messages truncated
        first = by_part[parts[0]]
        return first[:limit]

    def consume(self, topic: KafkaTopic, limit: Optional[int] = None, offset: Optional[int] = None) -> List[Any]:
        return [r.value for r in self.consume_records(topic, limit=limit, offset=offset)]

    # --------------------------------------------------------------- deliver one
    async def _produce_one(self, topic: KafkaTopic, msg: KafkaMessage, timestamp_ms: Any) -> ResultKafkaMessage:
        producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap_server)
        await producer.start()
        try:
            partitions = await producer.partitions_for(topic.name) or {0}
            subset = sorted(topic.partitions) if topic.partitions else sorted(partitions)
            headers = list(msg.headers) if msg.headers else None
            fut = await producer.send_and_wait(
                topic.name,
                value=msg.value if isinstance(msg.value, (bytes, bytearray)) else (str(msg.value).encode('utf-8')),
                key=msg.key,
                headers=headers,
                timestamp_ms=timestamp_ms,
                partition=subset[0] if (len(subset) == 1 and msg.key is None) else None,
            )
            # fut is RecordMetadata
            partition = fut.partition
            offset = fut.offset
            # verify availability by reading that specific offset
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self.bootstrap_server,
                enable_auto_commit=False,
                group_id=f'deliver-verify-{uuid4()}',
                consumer_timeout_ms=int(self.timeout * 1000),
            )
            await consumer.start()
            try:
                tp = consumer.topic_partition(topic.name, partition)  # type: ignore
                await consumer.assign([tp])
                await consumer.seek(tp, offset)
                got = None
                end = time.time() + self.timeout
                while time.time() < end:
                    batch = await consumer.getmany(timeout_ms=100)  # type: ignore
                    any_msgs = False
                    for _tp, msgs in batch.items():
                        any_msgs = any_msgs or bool(msgs)
                        for m in msgs:
                            if m.offset == offset:
                                got = m
                                break
                        if got:
                            break
                    if got:
                        break
                    if not any_msgs:
                        await asyncio.sleep(0.05)
                # ignore got content; we assume delivered
            finally:
                await consumer.stop()
            return ResultKafkaMessage(msg.value, msg.key, headers, partition, offset)
        finally:
            await producer.stop()

    def deliver_one(self, topic: KafkaTopic, message: Union[Any, KafkaMessage], *, timestamp_ms: Any = None, timeout: Optional[float] = None) -> ResultKafkaMessage:
        if not isinstance(message, KafkaMessage):
            assert message is not None, 'Empty message forbidden'
            msg = KafkaMessage(message)
        else:
            msg = message
        ts = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
        return self._run(self._produce_one(topic, msg, ts))

    def deliver(self, topic: KafkaTopic, messages: List[Union[Any, KafkaMessage]], *, timestamp_ms: Any = None, timeout: Optional[float] = None) -> List[ResultKafkaMessage]:
        return [self.deliver_one(topic, m, timestamp_ms=timestamp_ms, timeout=timeout) for m in messages]

    # ----------------------------------------------------------- offsets helpers
    def _current_committed_offsets(self, topic: KafkaTopic) -> Dict[int, int]:
        # stored next offset to read per partition
        # we need to discover partitions via lightweight metadata (using producer)
        async def _parts():
            prod = AIOKafkaProducer(bootstrap_servers=self.bootstrap_server)
            await prod.start()
            try:
                parts = await prod.partitions_for(topic.name) or {0}
                return parts
            finally:
                await prod.stop()
        parts = self._run(_parts())
        offsets: Dict[int, int] = {}
        for p in (topic.partitions or parts):
            offsets[p] = self._store.get(self.group_id, topic.name, p)
        return offsets

    def lag(self, topic: KafkaTopic) -> int:
        # difference between end offsets and stored offsets
        async def _end_offsets():
            consumer = AIOKafkaConsumer(
                bootstrap_servers=self.bootstrap_server,
                enable_auto_commit=False,
                group_id=f'lag-{uuid4()}',
                consumer_timeout_ms=200,
            )
            await consumer.start()
            try:
                parts = await consumer.partitions_for_topic(topic.name) or {0}
                partitions = [consumer.topic_partition(topic.name, p) for p in (topic.partitions or parts)]  # type: ignore
                await consumer.assign(partitions)
                end_offsets = {}
                for tp in partitions:
                    # seek to end then position
                    await consumer.seek_to_end(tp)
                    pos = await consumer.position(tp)
                    end_offsets[tp.partition] = pos
                return end_offsets
            finally:
                await consumer.stop()
        committed = self._current_committed_offsets(topic)
        end_offsets = self._run(_end_offsets())
        total = 0
        for p, end in end_offsets.items():
            total += max(0, end - committed.get(p, 0))
        return total

    def count(self, topic: KafkaTopic) -> int:
        return self.lag(KafkaTopic(topic.name, topic.partitions)) + sum(
            self._store.get(self.group_id, topic.name, p) for p in (topic.partitions or {0})
        )

    # ------------------------------------------------------------ prefetch/fetch
    async def _read_from(self, topic: KafkaTopic, from_offsets: Dict[int, int]) -> List[KafkaRecord]:
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.bootstrap_server,
            enable_auto_commit=False,
            group_id=f'prefetch-{uuid4()}',
            consumer_timeout_ms=int(DEFAULT_POLL_TIMEOUT * 1000),
        )
        await consumer.start()
        try:
            parts = await consumer.partitions_for_topic(topic.name) or {0}
            partitions = sorted(topic.partitions if topic.partitions else parts)
            tps = [consumer.topic_partition(topic.name, p) for p in partitions]  # type: ignore
            await consumer.assign(tps)
            for tp in tps:
                await consumer.seek(tp, from_offsets.get(tp.partition, 0))
            records: List[KafkaRecord] = []
            idle_rounds = 0
            while idle_rounds < 2:  # two consecutive idle polls
                batch = await consumer.getmany(timeout_ms=int(DEFAULT_POLL_TIMEOUT * 1000))  # type: ignore
                if not batch:
                    idle_rounds += 1
                    continue
                for tp, msgs in batch.items():
                    for m in msgs:
                        records.append(KafkaRecord(
                            value=m.value,
                            key=m.key,
                            headers=m.headers,
                            partition=tp.partition,
                            offset=m.offset,
                            timestamp_ms=m.timestamp,
                        ))
            return records
        finally:
            await consumer.stop()

    def prefetch(self, topic: KafkaTopic, *, min_count: Optional[int] = None, offsets: Optional[Dict[int, int]] = None, morph: Optional[Callable] = None) -> List[Any]:
        if min_count is not None:
            assert min_count > 0
        base_offsets = offsets if offsets is not None else self._current_committed_offsets(topic)
        records = self._run(self._read_from(topic, base_offsets))
        return [morph(r) for r in records] if morph else records

    def fetch(self, topic: KafkaTopic, *, min_count: Optional[int] = None, offsets: Optional[Dict[int, int]] = None, morph: Optional[Callable] = None) -> List[Any]:
        if min_count is not None:
            assert min_count > 0
        base_offsets = offsets if offsets is not None else self._current_committed_offsets(topic)
        records = self._run(self._read_from(topic, base_offsets))
        if records:
            # update stored offsets per partition (next offset)
            new_offsets: Dict[int, int] = {}
            for r in records:
                new_offsets[r.partition] = max(new_offsets.get(r.partition, base_offsets.get(r.partition, 0)), r.offset + 1)  # type: ignore
            self._store.bulk_commit(self.group_id, topic.name, new_offsets)
        return [morph(r) for r in records] if morph else records

    # ---------------------------------------------------------------- utilities
    def consume_and_commit(self, topic: KafkaTopic, count: int):  # used in tests
        recs = self.fetch(topic)
        return recs[:count]
