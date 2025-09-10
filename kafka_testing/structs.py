from typing import Any, List, Optional, NamedTuple


class KafkaMessage(NamedTuple):
    value: Any
    key: Any = None
    headers: Optional[List] = None


class ResultKafkaMessage(NamedTuple):
    value: Any
    key: Any = None
    headers: Optional[List] = None
    partition: Optional[int] = None
    offset: Optional[int] = None
