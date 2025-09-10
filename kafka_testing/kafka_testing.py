from typing import Callable
from typing import Optional

from kafka_topic import KafkaTopic
from structs import ResultKafkaMessage


class KafkaTesting:
    def __init__(self, topic: KafkaTopic, client: Optional[KafkaClient] = None) -> None:
        self._topic = topic

        if client is None:
            self._client = self.client if hasattr(self, 'client') else KafkaClient()
        else:
            self._client = client

    @property
    def topic(self) -> KafkaTopic:
        return self._topic

    def create(self, timeout: Optional[float] = None, blocking: bool = False) -> KafkaTopic:
        ...

    @property
    def client(self) -> KafkaClient:
        return self._client

    @property
    def topic(self) -> KafkaTopic:
        return self._topic

    @property
    def version(self, timeout: Optional[float] = None) -> tuple[int, int, int]:
        ...

    def create(self, timeout: Optional[float] = None, blocking: bool = False) -> KafkaTopic:
        ...

    @property
    def topics(self, timeout: Optional[float] = None) -> list[KafkaTopic]:
        ...

    async def get_offsets(self, timeout: Optional[float] = None) -> dict[TopicPartition, int]:
        ...

    async def lag(self, timeout: Optional[float] = None) -> int:
        """
        Возвращает количество сообщений от текущей позиции () до конца топика
        :param timeout:
        :return:
        """
        ...

    def wait_for(self, count: int = 1, timeout: Optional[float] = None, period: Optional[float] = None) -> int:

    async def deliver_one(self,
                    message: Union[Any, KafkaMessage] = None,
                    timestamp_ms: Any = None,
                    timeout: Optional[float] = None) -> ResultKafkaMessage:
        """
        Производит отправку в топик KafkaMessage или t:Any => KafkaMessage(value=t, key=None, Headers=None)
        Убеждается в доступности отправленных сообщейни для вычитывания добавляя заголовок сообщения и проверяя наличие
        на выходе
        :param message: сообщения для отправки
        :param timestamp_ms: проставляемый сообщению timestamp
        :param timeout: максимальное время ожидания отаправки и проверки на доставку
        :return: ResultKafkaMessage
        """
        timeout = timeout or self.client.timeout
        return wait(timeout)(self.client.deliver_one)(self.topic, message, timestamp_ms, self.client.timeout)

    async def deliver(self,
                messages: List[Union[Any, KafkaMessage]],
                timestamp_ms: Any = None,
                timeout: Optional[float] = None) -> list[ResultKafkaMessage]:
        """
        Производит отправку в топик List[KafkaMessage] или List[t:Any] => List[KafkaMessage(value=t)]
        Убеждается в доступности отправленных сообщейни для вычитывания добавляя заголовок сообщения и проверяя наличие
        на выходе
        :param messages: сообщения для отправки
        :param timestamp_ms: проставляемый сообщению timestamp
        :param timeout: максимальное время ожидания отправки и проверки на доставку
        :return: List[ResultKafkaMessage]
        """
        timeout = timeout or self.client.timeout
        return wait(timeout)(self.client.deliver)(self.topic, messages, timestamp_ms, self.client.timeout)

    async def prefetch(self,
                 min_count: Optional[int] = None,
                 offsets: Optional[dict] = None,
                 timeout: Optional[float] = None,
                 morph: Callable[] = None) -> list[ConsumerRecord]:
        """
        Получает все записи до конца начиная с сохранненых в consumer_offsets_store либо с offsets
        НЕ сохраняет позицию после вычитывания сообщений в consumer_offsets_store
        :param min_count: минимальное количество сообщений для получения
        :param offsets: Dict(partition: offset) конкретные offsets для вычитывания
        :param timeout: максимальное время ожидания вычитывания
        :param morph: функция преобразования полей F: callable(t: ConsumeRecord) для постобработки ConsumeRecord
        :return: List[ConsumerRecord]
        """
        ...

    async def fetch(self,
              min_count: Optional[int] = None,
              offsets: Optional[dict] = None,
              timeout: Optional[float] = None,
              morph: Callable = None) -> list[ConsumerRecord]:
        """
        Получает все записи до конца начиная с сохранненых в consumer_offsets_store либо с offsets
        Сохраняет позицию после вычитывания сообщений в consumer_offsets_store
        :param min_count: минимальное количество сообщений для получения
        :param offsets: Dict(partition: offset) конкретные offsets для вычитывания
        :param timeout: максимальное время ожидания вычитывания
        :param morph: функция преобразования полей F: callable(t: ConsumeRecord) для постобработки ConsumeRecord
        :return: List[ConsumerRecord]
        """
        ...
