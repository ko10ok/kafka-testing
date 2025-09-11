from __future__ import annotations
from typing import Dict, Tuple
import threading

# Global storage shared across all instances (group_id, topic, partition) -> next offset
_GLOBAL_OFFSETS: Dict[Tuple[str, str, int], int] = {}
_LOCK = threading.RLock()

class ConsumerOffsetsStore:
    def __init__(self) -> None:
        # instance kept for interface compatibility
        pass

    def get(self, group_id: str, topic: str, partition: int) -> int:
        with _LOCK:
            return _GLOBAL_OFFSETS.get((group_id, topic, partition), 0)

    def commit(self, group_id: str, topic: str, partition: int, offset: int) -> None:
        with _LOCK:
            _GLOBAL_OFFSETS[(group_id, topic, partition)] = offset

    def bulk_commit(self, group_id: str, topic: str, partition_offsets: Dict[int, int]) -> None:
        with _LOCK:
            for p, off in partition_offsets.items():
                _GLOBAL_OFFSETS[(group_id, topic, p)] = off

    def snapshot(self) -> Dict[Tuple[str, str, int], int]:
        with _LOCK:
            return dict(_GLOBAL_OFFSETS)
