class KafkaTopic:
    def __init__(self, name, partitions=None):
        self._name = str(name)
        self._partitions = set(partitions or ())

    @property
    def name(self):
        return self._name

    @property
    def partitions(self):
        return self._partitions

    def __eq__(self, other):
        if not isinstance(other, KafkaTopic):
            return False
        return self._name == other._name and self._partitions == other._partitions

    def __call__(self, partitions=None):
        return KafkaTopic(self._name, set(partitions or ()))

    def __repr__(self):
        if self._partitions:
            return f"KafkaTopic({self._name!r}, {self._partitions!r})"
        return f"KafkaTopic({self._name!r})"
