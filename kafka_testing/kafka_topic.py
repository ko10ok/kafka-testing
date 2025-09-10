from typing import Any, Optional, Set


class KafkaTopic:
    def __init__(self, name: str, partitions: Optional[Set[int]] = None) -> None:
        self._name = str(name)
        self._partitions = set(partitions or ())

    @property
    def name(self) -> str:
        return self._name

    @property
    def partitions(self) -> Set[int]:
        return self._partitions

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, type(self)):
            return False
        return (self._name == other.name) and (self._partitions == other.partitions)

    def __call__(self, partitions: Optional[Set[int]] = None) -> 'KafkaTopic':
        return KafkaTopic(self._name, set(partitions or ()))

    def __repr__(self) -> str:
        if len(self._partitions) > 0:
            return 'KafkaTopic({}, {})'.format(repr(self._name), repr(self._partitions))
        return 'KafkaTopic({})'.format(repr(self._name))
