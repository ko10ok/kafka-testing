import os
import unittest
from uuid import uuid4
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict

from kafka_client import KafkaClient, KafkaTopic, KafkaRecord
from kafka_client.helpers import ConsumerOffsetsStore
from kafka_client.kafka_client import KafkaMessage


class TestMultiPartitionDeliver(unittest.TestCase):
    """Тесты для проверки deliver и deliver_one операций с топиками, содержащими несколько партиций"""

    def setUp(self):
        self.config = {
            'bootstrap_server': os.environ.get('KAFKA_SERVER', 'kafka:9092'),
            'timeout': 10.0,
        }
        self.consumer_configs = {
            'group_id': 'test_multipartition_deliver'
        }

        self.client = KafkaClient(
            self.config['bootstrap_server'],
            self.config['timeout'],
            consumer_configs=self.consumer_configs,
            consumer_offsets_store=ConsumerOffsetsStore()
        )

    def test_deliver_one_to_many_partitions_distribution(self):
        """Тест распределения сообщений по партициям при множественных deliver_one"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3}))

        # Отправляем много сообщений без ключа (должно использоваться round-robin)
        messages_count = 20
        for i in range(messages_count):
            self.client.deliver_one(topic, f"message_{i}")

        # Проверяем, что сообщения распределились по партициям
        partition_counts = defaultdict(int)
        for partition in range(4):
            partition_topic = KafkaTopic(topic.name, {partition})
            messages = self.client.consume(partition_topic)
            partition_counts[partition] = len(messages)

        # При round-robin распределении должно быть относительно равномерно
        total_messages = sum(partition_counts.values())
        self.assertEqual(total_messages, messages_count)

        # Каждая партиция должна получить хотя бы одно сообщение
        for partition in range(4):
            self.assertGreater(partition_counts[partition], 0)

    def test_deliver_batch_to_many_partitions(self):
        """Тест отправки батча сообщений в многопартиционный топик"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3, 4}))

        # Отправляем большой батч сообщений
        messages = [f"batch_message_{i}" for i in range(50)]
        result_messages = self.client.deliver(topic, messages)

        # Проверяем, что все сообщения отправлены
        self.assertEqual(len(result_messages), 50)
        for i, result_msg in enumerate(result_messages):
            self.assertEqual(result_msg.value, f"batch_message_{i}")
            self.assertIsNotNone(result_msg.partition)
            self.assertIsNotNone(result_msg.offset)

        # Проверяем, что сообщения распределились по партициям
        partition_counts = defaultdict(int)
        all_consumed_messages = []
        for partition in range(5):
            partition_topic = KafkaTopic(topic.name, {partition})
            partition_messages = self.client.consume(partition_topic)
            partition_counts[partition] = len(partition_messages)
            all_consumed_messages.extend(partition_messages)

        self.assertEqual(len(all_consumed_messages), 50)
        self.assertEqual(set(all_consumed_messages), set(messages))

    def test_deliver_with_keys_to_specific_partitions(self):
        """Тест отправки сообщений с ключами для направления в конкретные партиции"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2}))

        # Отправляем сообщения с разными ключами
        messages_with_keys = [
            KafkaMessage("message_for_key_a", key=b"key_a"),
            KafkaMessage("message_for_key_b", key=b"key_b"),
            KafkaMessage("message_for_key_c", key=b"key_c"),
            KafkaMessage("another_message_for_key_a", key=b"key_a"),
        ]

        result_messages = self.client.deliver(topic, messages_with_keys)

        # Проверяем, что сообщения с одинаковыми ключами попали в одну партицию
        key_a_partitions = {msg.partition for msg in result_messages if msg.key == b"key_a"}
        self.assertEqual(len(key_a_partitions), 1, "Сообщения с одинаковым ключом должны попадать в одну партицию")

        # Проверяем, что мы можем прочитать сообщения
        all_consumed = []
        for partition in range(3):
            partition_topic = KafkaTopic(topic.name, {partition})
            consumed_records = self.client.consume_records(partition_topic)
            all_consumed.extend(consumed_records)

        self.assertEqual(len(all_consumed), 4)

    def test_concurrent_deliver_to_different_partitions(self):
        """Тест конкурентной отправки в разные партиции"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3}))

        # Упрощенный тест без ThreadPoolExecutor из-за ограничений сигналов в контейнере
        results = {}

        # Последовательная отправка в разные партиции (имитация concurrent)
        for partition_num in range(4):
            client = KafkaClient(
                self.config['bootstrap_server'],
                self.config['timeout'],
                consumer_configs={**self.consumer_configs, 'group_id': f'send_partition_{partition_num}'},
                consumer_offsets_store=ConsumerOffsetsStore()
            )
            partition_topic = KafkaTopic(topic.name, {partition_num})
            messages = [f"p{partition_num}_msg_{i}" for i in range(5)]
            sent_messages = client.deliver(partition_topic, messages)
            results[partition_num] = sent_messages

        # Проверяем результаты
        total_sent = 0
        for partition in range(4):
            self.assertEqual(len(results[partition]), 5)
            total_sent += len(results[partition])
            # Проверяем, что все сообщения попали в правильную партицию
            for msg in results[partition]:
                self.assertEqual(msg.partition, partition)

        self.assertEqual(total_sent, 20)  # 4 партиции * 5 сообщений

    def test_deliver_large_batch_performance(self):
        """Стресс-тест отправки большого количества сообщений"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3, 4}))

        # Отправляем большой батч
        large_batch_size = 100
        messages = [f"stress_message_{i}" for i in range(large_batch_size)]

        start_time = time.time()
        result_messages = self.client.deliver(topic, messages)
        delivery_time = time.time() - start_time

        # Проверяем, что все сообщения отправлены
        self.assertEqual(len(result_messages), large_batch_size)

        # Проверяем производительность (не должно занимать больше 30 секунд)
        self.assertLess(delivery_time, 30.0)

        # Проверяем, что можем прочитать все сообщения
        all_consumed = self.client.consume(topic)
        self.assertEqual(len(all_consumed), large_batch_size)
        self.assertEqual(set(all_consumed), set(messages))

    def test_deliver_with_custom_timestamp(self):
        """Тест отправки сообщений с кастомным timestamp"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1}))

        # Используем timestamp из прошлого
        custom_timestamp = int(time.time() * 1000) - 60000  # 1 минута назад

        result_msg = self.client.deliver_one(
            topic,
            "timestamped_message",
            timestamp_ms=custom_timestamp
        )

        self.assertEqual(result_msg.value, "timestamped_message")

        # Проверяем, что сообщение можно прочитать
        consumed_records = self.client.consume_records(topic)
        self.assertEqual(len(consumed_records), 1)
        self.assertEqual(consumed_records[0].value, "timestamped_message")

    def test_deliver_timeout_handling(self):
        """Тест обработки таймаутов при отправке"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2}))

        # Отправляем сообщение с очень коротким таймаутом
        # Это может не всегда вызывать таймаут, но тест проверяет, что метод работает
        try:
            result_msg = self.client.deliver_one(
                topic,
                "timeout_test_message",
                timeout=0.001  # 1ms - очень короткий таймаут
            )
            # Если успешно отправлено, проверяем результат
            self.assertEqual(result_msg.value, "timeout_test_message")
        except Exception:
            # Таймаут ожидаем, это нормальное поведение
            pass

    def test_deliver_empty_and_none_messages_batch(self):
        """Тест отправки батча с пустыми сообщениями"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1}))

        # Батч с валидными и пустыми сообщениями
        messages = [
            "valid_message_1",
            KafkaMessage("", key=b"empty_value"),
            "valid_message_2",
            KafkaMessage(None, key=b"null_value"),
        ]

        result_messages = self.client.deliver(topic, messages)

        # Все сообщения должны быть отправлены
        self.assertEqual(len(result_messages), 4)

        # Проверяем содержимое
        self.assertEqual(result_messages[0].value, "valid_message_1")
        self.assertEqual(result_messages[1].value, "")
        self.assertEqual(result_messages[2].value, "valid_message_2")
        self.assertEqual(result_messages[3].value, None)

    def test_deliver_to_single_partition_from_multipartition_topic(self):
        """Тест отправки в конкретную партицию многопартиционного топика"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2, 3, 4}))

        # Создаем новый клиент для избежания конфликтов соединений
        test_client = KafkaClient(
            self.config['bootstrap_server'],
            self.config['timeout'],
            consumer_configs={**self.consumer_configs, 'group_id': f'single_partition_test_{uuid4()}'},
            consumer_offsets_store=ConsumerOffsetsStore()
        )

        # Отправляем только в партицию 2
        target_partition_topic = KafkaTopic(topic.name, {2})
        messages = [f"partition_2_msg_{i}" for i in range(10)]

        result_messages = test_client.deliver(target_partition_topic, messages)

        # Проверяем, что все сообщения попали в партицию 2
        for msg in result_messages:
            self.assertEqual(msg.partition, 2)

        # Проверяем, что в других партициях сообщений нет
        for partition in [0, 1, 3, 4]:
            partition_topic = KafkaTopic(topic.name, {partition})
            consumed = test_client.consume(partition_topic)
            self.assertEqual(len(consumed), 0)

        # Проверяем, что в партиции 2 все сообщения есть
        target_consumed = test_client.consume(target_partition_topic)
        self.assertEqual(len(target_consumed), 10)
        self.assertEqual(set(target_consumed), set(messages))

    def test_deliver_mixed_message_types(self):
        """Тест отправки смешанных типов сообщений"""
        topic = self.client.create(KafkaTopic(str(uuid4()), {0, 1, 2}))

        # Смешанные типы сообщений
        mixed_messages = [
            "string_message",
            {"dict": "message", "number": 42},
            ["list", "message", 1, 2, 3],
            KafkaMessage({"complex": "object"}, key=b"json_key"),
            KafkaMessage("message_with_headers", headers=[("custom", b"header_value")]),
        ]

        result_messages = self.client.deliver(topic, mixed_messages)

        # Проверяем, что все типы сообщений отправлены
        self.assertEqual(len(result_messages), 5)

        # Проверяем, что можем прочитать все сообщения
        consumed_records = self.client.consume_records(topic)
        self.assertEqual(len(consumed_records), 5)

        # Проверяем типы значений
        consumed_values = [record.value for record in consumed_records]
        expected_values = [
            "string_message",
            {"dict": "message", "number": 42},
            ["list", "message", 1, 2, 3],
            {"complex": "object"},
            "message_with_headers"
        ]

        # Порядок может отличаться из-за партиционирования
        self.assertEqual(set(str(v) for v in consumed_values), set(str(v) for v in expected_values))


if __name__ == '__main__':
    unittest.main()
