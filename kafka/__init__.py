class TopicPartition:
    def __init__(self, topic: str, partition: int):
        self.topic = topic
        self.partition = partition

    def __iter__(self):
        yield self.topic
        yield self.partition

    def __repr__(self):
        return f"TopicPartition({self.topic!r}, {self.partition})"

    def __hash__(self):
        return hash((self.topic, self.partition))

    def __eq__(self, other):
        return isinstance(other, TopicPartition) and (self.topic, self.partition) == (other.topic, other.partition)

__all__ = ["TopicPartition"]
