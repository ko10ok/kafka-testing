import os
import unittest
from uuid import uuid4
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from kafka_client import KafkaClient, KafkaTopic, KafkaRecord
from kafka_client.helpers import ConsumerOffsetsStore


class TestMultiPartitionFetchPrefetch(unittest.TestCase):
    """Тесты для проверки fetch и prefetch операций с топиками, содержащими несколько партиций"""

    def setUp(self):
        self.config = {
            'bootstrap_server': os.environ.get('KAFKA_SERVER', 'kafka:9092'),
            'timeout': 10.0,
        }
        self.consumer_configs = {
            'group_id': 'test_multipartition'
        }

        self.client = KafkaClient(
            self.config['bootstrap_server'],
            self.config['timeout'],
            consumer_configs=self.consumer_configs,
            consumer_offsets_store=ConsumerOffsetsStore()
        )

    def test_fetch_from_many_partitions(self):
        """Тест fetch операций с топиком из 5 партиций"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3, 4}))

        # Отправляем сообщения в каждую партицию
        expected_messages = []
        for partition in range(5):
            partition_topic = KafkaTopic(topic.name, {partition})
            for i in range(3):
                msg = f"partition_{partition}_msg_{i}"
                self.client.deliver_one(partition_topic, msg)
                expected_messages.append(msg)

        # Проверяем, что fetch получает все сообщения
        fetched_messages = self.client.fetch(topic, morph=KafkaRecord.value)
        self.assertEqual(len(fetched_messages), 15)  # 5 партиций * 3 сообщения
        self.assertEqual(set(fetched_messages), set(expected_messages))

    def test_prefetch_from_many_partitions(self):
        """Тест prefetch операций с топиком из 5 партиций"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3, 4}))

        # Отправляем сообщения в каждую партицию
        expected_messages = []
        for partition in range(5):
            partition_topic = KafkaTopic(topic.name, {partition})
            for i in range(3):
                msg = f"partition_{partition}_msg_{i}"
                self.client.deliver_one(partition_topic, msg)
                expected_messages.append(msg)

        # Проверяем, что prefetch получает все сообщения
        prefetched_messages = self.client.prefetch(topic, morph=KafkaRecord.value)
        self.assertEqual(len(prefetched_messages), 15)  # 5 партиций * 3 сообщения
        self.assertEqual(set(prefetched_messages), set(expected_messages))

    def test_uneven_partition_distribution_fetch(self):
        """Тест fetch с неравномерным распределением сообщений по партициям"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3}))

        # Неравномерно распределяем сообщения
        # Партиция 0: 10 сообщений
        # Партиция 1: 1 сообщение
        # Партиция 2: 5 сообщений
        # Партиция 3: 0 сообщений

        partition_0 = KafkaTopic(topic.name, {0})
        partition_1 = KafkaTopic(topic.name, {1})
        partition_2 = KafkaTopic(topic.name, {2})

        expected_messages = []

        # 10 сообщений в партицию 0
        for i in range(10):
            msg = f"p0_msg_{i}"
            self.client.deliver_one(partition_0, msg)
            expected_messages.append(msg)

        # 1 сообщение в партицию 1
        msg = "p1_msg_0"
        self.client.deliver_one(partition_1, msg)
        expected_messages.append(msg)

        # 5 сообщений в партицию 2
        for i in range(5):
            msg = f"p2_msg_{i}"
            self.client.deliver_one(partition_2, msg)
            expected_messages.append(msg)

        # Fetch должен получить все 16 сообщений
        fetched_messages = self.client.fetch(topic, morph=KafkaRecord.value)
        self.assertEqual(len(fetched_messages), 16)
        self.assertEqual(set(fetched_messages), set(expected_messages))

        # Проверяем, что повторный fetch не возвращает сообщения
        second_fetch = self.client.fetch(topic, morph=KafkaRecord.value)
        self.assertEqual(len(second_fetch), 0)

    def test_prefetch_with_min_count_multipartition(self):
        """Тест prefetch с min_count для топика с множественными партициями"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2}))

        # Отправляем по 2 сообщения в каждую партицию (всего 6)
        for partition in range(3):
            partition_topic = KafkaTopic(topic.name, {partition})
            for i in range(2):
                self.client.deliver_one(partition_topic, f"p{partition}_msg_{i}")

        # Prefetch с min_count=3 должен получить все 6 сообщений
        messages = self.client.prefetch(topic, min_count=3, morph=KafkaRecord.value)
        self.assertEqual(len(messages), 6)

        # Prefetch с min_count=7 также должен получить все 6 доступных сообщений
        self.client = KafkaClient(
            self.config['bootstrap_server'],
            self.config['timeout'],
            consumer_configs=self.consumer_configs,
            consumer_offsets_store=ConsumerOffsetsStore()
        )
        messages = self.client.prefetch(topic, min_count=7, morph=KafkaRecord.value)
        self.assertEqual(len(messages), 6)

    def test_fetch_specific_partitions_with_offsets(self):
        """Тест fetch с указанием конкретных offset'ов для разных партиций"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3}))

        # Отправляем по 5 сообщений в каждую партицию
        for partition in range(4):
            partition_topic = KafkaTopic(topic.name, {partition})
            for i in range(5):
                self.client.deliver_one(partition_topic, f"p{partition}_msg_{i}")

        # Fetch с разными offset'ами для каждой партиции
        offsets = {0: 2, 1: 1, 2: 3, 3: 0}
        messages = self.client.fetch(topic, offsets=offsets, morph=KafkaRecord.value)

        # Должны получить:
        # Партиция 0: сообщения с offset'а 2 (3 сообщения)
        # Партиция 1: сообщения с offset'а 1 (4 сообщения)
        # Партиция 2: сообщения с offset'а 3 (2 сообщения)
        # Партиция 3: сообщения с offset'а 0 (5 сообщений)
        expected_count = 3 + 4 + 2 + 5
        self.assertEqual(len(messages), expected_count)

    def test_concurrent_fetch_different_partitions(self):
        """Тест конкурентного доступа к разным партициям"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3}))

        # Подготавливаем данные в каждой партиции
        partition_messages = {}
        for partition in range(4):
            partition_topic = KafkaTopic(topic.name, {partition})
            messages = []
            for i in range(5):
                msg = f"p{partition}_msg_{i}"
                self.client.deliver_one(partition_topic, msg)
                messages.append(msg)
            partition_messages[partition] = messages

        def fetch_partition(partition_num):
            """Функция для fetch'а конкретной партиции в отдельном потоке"""
            client = KafkaClient(
                self.config['bootstrap_server'],
                self.config['timeout'],
                consumer_configs={**self.consumer_configs, 'group_id': f'test_partition_{partition_num}'},
                consumer_offsets_store=ConsumerOffsetsStore()
            )
            partition_topic = KafkaTopic(topic.name, {partition_num})
            return client.fetch(partition_topic, morph=KafkaRecord.value)

        # Запускаем concurrent fetch для всех партиций
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = {executor.submit(fetch_partition, p): p for p in range(4)}
            results = {}

            for future in as_completed(futures):
                partition = futures[future]
                try:
                    messages = future.result()
                    results[partition] = messages
                except Exception as exc:
                    self.fail(f'Partition {partition} generated an exception: {exc}')

        # Проверяем результаты
        for partition in range(4):
            self.assertEqual(len(results[partition]), 5)
            self.assertEqual(set(results[partition]), set(partition_messages[partition]))

    def test_fetch_timeout_with_slow_partitions(self):
        """Тест поведения fetch при таймауте с медленными партициями"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2}))

        # Отправляем сообщения только в некоторые партиции
        partition_0 = KafkaTopic(topic.name, {0})
        partition_2 = KafkaTopic(topic.name, {2})

        self.client.deliver_one(partition_0, "msg_p0")
        self.client.deliver_one(partition_2, "msg_p2")
        # Партиция 1 остается пустой

        # Fetch с коротким таймаутом должен вернуть доступные сообщения
        start_time = time.time()
        messages = self.client.fetch(topic, timeout=2.0, morph=KafkaRecord.value)
        elapsed_time = time.time() - start_time

        # Должны получить 2 сообщения за разумное время
        self.assertEqual(len(messages), 2)
        self.assertLess(elapsed_time, 3.0)  # Не должно занимать больше 3 секунд
        self.assertEqual(set(messages), {"msg_p0", "msg_p2"})

    def test_large_partition_count_fetch(self):
        """Стресс-тест с большим количеством партиций"""
        partition_count = 10
        topic = self.client.create(KafkaTopic(str(uuid4()), set(range(partition_count))))

        # Отправляем по 2 сообщения в каждую партицию
        expected_messages = []
        for partition in range(partition_count):
            partition_topic = KafkaTopic(topic.name, {partition})
            for i in range(2):
                msg = f"partition_{partition:02d}_msg_{i}"
                self.client.deliver_one(partition_topic, msg)
                expected_messages.append(msg)

        # Fetch должен получить все сообщения
        messages = self.client.fetch(topic, morph=KafkaRecord.value)
        self.assertEqual(len(messages), partition_count * 2)
        self.assertEqual(set(messages), set(expected_messages))

    def test_prefetch_fetch_sequence_multipartition(self):
        """Тест последовательности prefetch -> добавление данных -> fetch"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2}))

        # Первая порция данных
        for partition in range(3):
            partition_topic = KafkaTopic(topic.name, {partition})
            self.client.deliver_one(partition_topic, f"first_p{partition}")

        # Prefetch первой порции
        first_batch = self.client.prefetch(topic, morph=KafkaRecord.value)
        self.assertEqual(len(first_batch), 3)

        # Добавляем вторую порцию
        for partition in range(3):
            partition_topic = KafkaTopic(topic.name, {partition})
            self.client.deliver_one(partition_topic, f"second_p{partition}")

        # Fetch второй порции - но prefetch не коммитит позиции, поэтому fetch получит все сообщения
        second_batch = self.client.fetch(topic, morph=KafkaRecord.value)
        # После prefetch offset'ы не коммитятся, поэтому fetch получает все сообщения
        self.assertEqual(len(second_batch), 6)  # Все сообщения, так как prefetch не коммитит

        # Проверяем, что получили все ожидаемые сообщения
        expected_messages = [f"first_p{i}" for i in range(3)] + [f"second_p{i}" for i in range(3)]
        self.assertEqual(set(second_batch), set(expected_messages))


if __name__ == '__main__':
    unittest.main()
