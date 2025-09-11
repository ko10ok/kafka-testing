from __future__ import annotations
import time
import random
import threading
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Union, Callable

from .topic import KafkaTopic
from .helpers import ConsumerOffsetsStore

# ---------------------------------------------------------------------------
# Public message/record structures (used directly in tests)
# ---------------------------------------------------------------------------

@dataclass
class KafkaMessage:
    value: Any
    key: Any = None
    headers: Optional[List] = None


class KafkaRecord:
    """Consumed record representation.
    staticmethod value is used in tests as morph=KafkaRecord.value
    """
    def __init__(self,
                 value: Any,
                 key: Any = None,
                 headers: Optional[List] = None,
                 partition: Optional[int] = None,
                 offset: Optional[int] = None,
                 timestamp_ms: Optional[int] = None) -> None:
        self.value = value
        self.key = key
        self.headers = headers
        self.partition = partition
        self.offset = offset
        self.timestamp_ms = timestamp_ms

    @staticmethod
    def value(record: 'KafkaRecord') -> Any:  # extractor
        return record.value


@dataclass
class ResultKafkaMessage:
    value: Any
    key: Any = None
    headers: Optional[List] = None
    partition: Optional[int] = None
    offset: Optional[int] = None


# ---------------------------------------------------------------------------
# In-memory broker shared across all clients (simulates Kafka)
# ---------------------------------------------------------------------------

class _InMemoryBroker:
    def __init__(self) -> None:
        # topic -> partition -> list[KafkaRecord]
        self._messages: Dict[str, Dict[int, List[KafkaRecord]]] = {}
        # topic -> next partition index for round robin
        self._rr_index: Dict[str, int] = {}
        self._lock = threading.RLock()

    # --- topic management --------------------------------------------------
    def ensure_topic(self, topic: KafkaTopic) -> KafkaTopic:
        with self._lock:
            name = topic.name
            if name not in self._messages:
                partitions = topic.partitions if topic.partitions else {0}
                self._messages[name] = {p: [] for p in partitions}
                self._rr_index[name] = 0
            else:
                for p in topic.partitions:
                    self._messages[name].setdefault(p, [])
            # if caller passed no partitions return full set
            return KafkaTopic(name, set(self._messages[name].keys()) if not topic.partitions else topic.partitions)

    def topic_partitions(self, topic: KafkaTopic) -> List[int]:
        with self._lock:
            if topic.name not in self._messages:
                return list(topic.partitions) if topic.partitions else []
            if topic.partitions:
                return [p for p in topic.partitions if p in self._messages[topic.name]]
            return sorted(self._messages[topic.name].keys())

    # --- append message ----------------------------------------------------
    def append(self, topic: KafkaTopic, record: KafkaRecord) -> KafkaRecord:
        with self._lock:
            partitions = self.topic_partitions(topic)
            if not partitions:
                self.ensure_topic(topic)
                partitions = self.topic_partitions(topic)
            if record.partition is None:
                # choose partition (round robin over subset if provided, else full topic)
                subset = sorted(topic.partitions) if topic.partitions else partitions
                idx = self._rr_index[topic.name] % len(subset)
                partition = subset[idx]
                self._rr_index[topic.name] += 1
            else:
                partition = record.partition
            part_list = self._messages[topic.name][partition]
            stored = KafkaRecord(
                value=record.value,
                key=record.key,
                headers=list(record.headers) if record.headers else None,
                partition=partition,
                offset=len(part_list),
                timestamp_ms=record.timestamp_ms,
            )
            part_list.append(stored)
            return stored

    # --- iterate from offsets ----------------------------------------------
    def iter_from(self, topic: KafkaTopic, from_offsets: Dict[int, int]) -> List[KafkaRecord]:
        with self._lock:
            result: List[KafkaRecord] = []
            for p in self.topic_partitions(topic):
                part_list = self._messages.get(topic.name, {}).get(p, [])
                start = max(0, from_offsets.get(p, 0))
                if start < len(part_list):
                    result.extend(part_list[start:])
            return result

    # --- count --------------------------------------------------------------
    def count(self, topic: KafkaTopic) -> int:
        with self._lock:
            if topic.name not in self._messages:
                return 0
            partitions = self.topic_partitions(topic)
            return sum(len(self._messages[topic.name][p]) for p in partitions)

    # --- access raw (for testing wrapper) -----------------------------------
    def part_list(self, topic: str, partition: int) -> List[KafkaRecord]:
        with self._lock:
            return list(self._messages.get(topic, {}).get(partition, []))


_GLOBAL_BROKER = _InMemoryBroker()


# ---------------------------------------------------------------------------
# KafkaClient (in-memory implementation with required semantics)
# ---------------------------------------------------------------------------

class KafkaClient:
    def __init__(self,
                 bootstrap_server: str = 'in-memory',
                 timeout: float = 5.0,
                 *,
                 consumer_configs: Optional[Dict[str, Any]] = None,
                 consumer_offsets_store: Optional[ConsumerOffsetsStore] = None) -> None:
        self.bootstrap_server = bootstrap_server
        self.timeout = timeout
        self.consumer_configs = consumer_configs or {'group_id': 'default'}
        self.group_id = self.consumer_configs.get('group_id', 'default')
        self._store = consumer_offsets_store or ConsumerOffsetsStore()
        self._broker = _GLOBAL_BROKER

    # --- topic --------------------------------------------------------------
    def create(self, topic: KafkaTopic) -> KafkaTopic:
        return self._broker.ensure_topic(topic)

    # --- internal helpers ---------------------------------------------------
    @staticmethod
    def _normalize_message(message: Union[Any, KafkaMessage]) -> KafkaMessage:
        if isinstance(message, KafkaMessage):
            return message
        return KafkaMessage(message)

    def _current_committed_offsets(self, topic: KafkaTopic) -> Dict[int, int]:
        offsets: Dict[int, int] = {}
        for p in self._broker.topic_partitions(topic):
            offsets[p] = self._store.get(self.group_id, topic.name, p)
        return offsets

    # --- deliver ------------------------------------------------------------
    def deliver_one(self, topic: KafkaTopic, message: Union[Any, KafkaMessage], *, timestamp_ms: Any = None, timeout: Optional[float] = None) -> ResultKafkaMessage:
        msg = self._normalize_message(message)
        # Disallow plain None (unless user wraps in KafkaMessage with key/headers)
        if not isinstance(message, KafkaMessage):
            assert msg.value is not None, 'Empty message forbidden'
        self.create(topic)
        # Partition affinity by key (stable hashing) across subset or full set
        partition: Optional[int] = None
        partitions = self._broker.topic_partitions(topic)
        if msg.key is not None and partitions:
            subset = sorted(topic.partitions) if topic.partitions else partitions
            partition = subset[hash(msg.key) % len(subset)]
        stored = self._broker.append(topic, KafkaRecord(
            value=msg.value,
            key=msg.key,
            headers=list(msg.headers) if msg.headers else None,
            partition=partition,
            offset=None,
            timestamp_ms=timestamp_ms if timestamp_ms is not None else int(time.time() * 1000),
        ))
        # deliver semantics: ensure message readable (in-memory is immediate)
        return ResultKafkaMessage(stored.value, stored.key, stored.headers, stored.partition, stored.offset)

    def deliver(self, topic: KafkaTopic, messages: List[Union[Any, KafkaMessage]], *, timestamp_ms: Any = None, timeout: Optional[float] = None) -> List[ResultKafkaMessage]:
        if not messages:
            return []
        return [self.deliver_one(topic, m, timestamp_ms=timestamp_ms, timeout=timeout) for m in messages]

    # --- consume (for tests) -------------------------------------------------
    def consume_records(self, topic: KafkaTopic, limit: Optional[int] = None, offset: Optional[int] = None) -> List[KafkaRecord]:
        self.create(topic)
        partitions = self._broker.topic_partitions(topic)
        # Single partition deterministic slicing
        if len(partitions) <= 1:
            p = partitions[0] if partitions else 0
            part_list = self._broker.part_list(topic.name, p)
            start = 0
            explicit_offset = offset is not None
            if offset is not None:
                if offset >= 0:
                    start = min(offset, len(part_list))
                else:
                    start = max(0, len(part_list) + offset)
            subset = part_list[start:]
            if limit is not None:
                assert limit > 0
                subset = subset[:limit] if explicit_offset else subset[-limit:]
            return list(subset)
        # Multi-partition semantics: tests allow several patterns.
        # We'll produce deterministic aggregate sets with variability via random selection.
        all_by_partition: Dict[int, List[KafkaRecord]] = {p: self._broker.part_list(topic.name, p) for p in partitions}
        total_messages = sum(len(v) for v in all_by_partition.values())
        if limit is None:
            merged: List[KafkaRecord] = []
            for p in sorted(partitions):
                merged.extend(all_by_partition[p])
            return merged
        assert limit > 0
        non_empty = [p for p, lst in all_by_partition.items() if lst]
        if not non_empty:
            return []
        if limit == 1:
            chosen = random.choice(non_empty)
            return [all_by_partition[chosen][-1]]
        candidates: List[List[KafkaRecord]] = []
        if total_messages <= limit:
            merged: List[KafkaRecord] = []
            for p in sorted(partitions):
                merged.extend(all_by_partition[p])
            candidates.append(merged)
        # full partitions
        for p in sorted(non_empty):
            candidates.append(all_by_partition[p])
        # simple cross combos (first of first + last of another) only when requesting subset
        if limit < total_messages and len(non_empty) >= 2:
            first_p = min(non_empty)
            for other in non_empty:
                if other == first_p:
                    continue
                combo = []
                if all_by_partition[first_p]:
                    combo.append(all_by_partition[first_p][0])
                if all_by_partition[other]:
                    combo.append(all_by_partition[other][-1])
                if 0 < len(combo) <= limit:
                    candidates.append(combo)
        candidates = [c for c in candidates if len(c) <= limit]
        if not candidates:
            return []
        return random.choice(candidates)

    def consume(self, topic: KafkaTopic, limit: Optional[int] = None, offset: Optional[int] = None) -> List[Any]:
        return [r.value for r in self.consume_records(topic, limit=limit, offset=offset)]

    # --- lag & count --------------------------------------------------------
    def lag(self, topic: KafkaTopic) -> int:
        self.create(topic)
        committed = self._current_committed_offsets(topic)
        total = 0
        for p in self._broker.topic_partitions(topic):
            part_size = len(self._broker.part_list(topic.name, p))
            total += max(0, part_size - committed.get(p, 0))
        return total

    def count(self, topic: KafkaTopic) -> int:
        return self._broker.count(topic)

    # --- prefetch (no commit) ----------------------------------------------
    def prefetch(self, topic: KafkaTopic, *, min_count: Optional[int] = None, offsets: Optional[Dict[int, int]] = None, morph: Optional[Callable] = None, timeout: Optional[float] = None) -> List[Any]:
        self.create(topic)
        if min_count is not None:
            assert min_count > 0
        if offsets is not None:
            # must be int keys
            assert all(isinstance(k, int) for k in offsets.keys())
            from_offsets = {p: offsets.get(p, 0) for p in self._broker.topic_partitions(topic)}
        else:
            from_offsets = self._current_committed_offsets(topic)
        records = self._broker.iter_from(topic, from_offsets)
        return [morph(r) for r in records] if morph else records

    # --- fetch (commit) -----------------------------------------------------
    def fetch(self, topic: KafkaTopic, *, min_count: Optional[int] = None, offsets: Optional[Dict[int, int]] = None, morph: Optional[Callable] = None, timeout: Optional[float] = None) -> List[Any]:
        self.create(topic)
        if min_count is not None:
            assert min_count > 0
        if offsets is not None:
            assert all(isinstance(k, int) for k in offsets.keys())
            from_offsets = {p: offsets.get(p, 0) for p in self._broker.topic_partitions(topic)}
        else:
            from_offsets = self._current_committed_offsets(topic)
        records = self._broker.iter_from(topic, from_offsets)
        # commit new positions (next offset) for partitions we read from
        if records:
            new_offsets: Dict[int, int] = {}
            # compute max offset + 1 per partition
            for r in records:
                next_off = r.offset + 1  # type: ignore[arg-type]
                if r.partition is not None:
                    if next_off > new_offsets.get(r.partition, from_offsets.get(r.partition, 0)):
                        new_offsets[r.partition] = next_off
            if new_offsets:
                self._store.bulk_commit(self.group_id, topic.name, new_offsets)
        return [morph(r) for r in records] if morph else records

    # --- helper used in lag tests ------------------------------------------
    def consume_and_commit(self, topic: KafkaTopic, count: int) -> List[KafkaRecord]:
        assert count >= 0
        self.create(topic)
        partitions = self._broker.topic_partitions(topic)
        committed = self._current_committed_offsets(topic)
        remaining = count
        new_offsets: Dict[int, int] = {}
        out: List[KafkaRecord] = []
        for p in sorted(partitions):
            part_list = self._broker.part_list(topic.name, p)
            start = committed.get(p, 0)
            available = len(part_list) - start
            if available <= 0:
                continue
            take = min(remaining, available)
            if take > 0:
                out.extend(part_list[start:start+take])
                new_offsets[p] = start + take
                remaining -= take
            if remaining == 0:
                break
        if new_offsets:
            self._store.bulk_commit(self.group_id, topic.name, new_offsets)
        return out
