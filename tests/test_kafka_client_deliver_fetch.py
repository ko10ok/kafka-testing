import os
import unittest
from uuid import uuid4

from kafka import TopicPartition

from kafka_client import KafkaClient, KafkaTopic, KafkaRecord
from kafka_client.helpers import ConsumerOffsetsStore
from kafka_client.kafka_client import KafkaMessage


class TestKafkaClientDeliverFetch(unittest.TestCase):
    def setUp(self):

        self.config = {
            'bootstrap_server': os.environ.get('KAFKA_SERVER', 'kafka:9092'),
            'timeout': 5.0,
        }
        self.consumer_configs = {
            'group_id': 'test'
        }

        self.persistent_store = ConsumerOffsetsStore()

        self.client = KafkaClient(self.config['bootstrap_server'],
                                  self.config['timeout'],
                                  consumer_configs=self.consumer_configs,
                                  consumer_offsets_store=ConsumerOffsetsStore())

    # count

    def test_message_count_in_nonexisting_topic(self):
        topic = KafkaTopic(uuid4())
        self.assertEqual(self.client.count(topic), 0)

    def test_message_count_in_empty_topic(self):
        implicit_topic = KafkaTopic(uuid4())
        self.client.create(implicit_topic)
        self.assertEqual(self.client.count(implicit_topic), 0)

        explicit_topic = KafkaTopic(uuid4(), {0})
        self.assertEqual(self.client.count(explicit_topic), 0)

    def test_message_count_in_topic(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.client.deliver_one(topic, 'message1')
        self.assertEqual(self.client.count(topic), 1)

        self.client.deliver_one(topic, 'message2')
        self.assertEqual(self.client.count(topic), 2)

    def test_message_count_in_topic_with_partitions(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        write_topic = KafkaTopic(topic.name, {1})
        self.client.deliver_one(write_topic, 'message')

        self.assertEqual(self.client.count(write_topic), 1)

        read_topic = KafkaTopic(topic.name, {0})
        self.assertEqual(self.client.count(read_topic), 0)

        implicit_topic = KafkaTopic(topic.name)
        self.assertEqual(self.client.count(implicit_topic), 1)

        explicit_topic = KafkaTopic(topic.name, {0, 1})
        self.assertEqual(self.client.count(explicit_topic), 1)

    # deliver

    def test_deliver_array_message(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        msg = [{'test': 1}]
        result_msg = self.client.deliver_one(topic, msg)
        self.assertEqual(result_msg.value, msg)
        self.assertEqual(self.client.consume(topic), [msg])
        self.assertEqual(self.client.count(topic), 1)

    def test_deliver_not_send_empty_message(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        with self.assertRaises(AssertionError) as context:
            self.client.deliver_one(topic, None)
        self.assertEqual(self.client.count(topic), 0)

    def test_deliver_empty_message_with_key(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.client.deliver_one(topic, KafkaMessage(None, key=b'123'))
        self.assertEqual(self.client.count(topic), 1)

        result_msg = self.client.consume_records(topic)
        self.assertEqual(len(result_msg), 1)
        self.assertEqual(result_msg[0].value, None)

    def test_deliver_messages(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.client.deliver(topic, ['message1', 'message2'])
        self.assertEqual(self.client.consume(topic), ['message1', 'message2'])

    def test_deliver_not_send_empty_messages(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.client.deliver(topic, [])
        self.assertEqual(self.client.count(topic), 0)

    def test_deliver_more_messages(self):
        topic = self.client.create(KafkaTopic(uuid4()))

        result_msg = self.client.deliver_one(topic, 'message1')
        self.assertEqual(result_msg.value, 'message1')
        self.assertEqual(self.client.consume(topic), ['message1'])

        result_msg = self.client.deliver_one(topic, 'message2')
        self.assertEqual(result_msg.value, 'message2')
        self.assertEqual(self.client.consume(topic), ['message1', 'message2'])
        self.assertEqual(self.client.count(topic), 2)

    def test_deliver_send_more_topics(self):
        topic1 = self.client.create(KafkaTopic(uuid4()))
        topic2 = self.client.create(KafkaTopic(uuid4()))
        new_client = KafkaClient(self.config['bootstrap_server'], consumer_offsets_store=ConsumerOffsetsStore())

        result_msg = new_client.deliver_one(topic1, 'message1')
        self.assertEqual(result_msg.value, 'message1')
        self.assertEqual(new_client.consume(topic1), ['message1'])

        another_result_msg = new_client.deliver_one(topic2, 'message2')
        self.assertEqual(another_result_msg.value, 'message2')
        self.assertEqual(new_client.consume(topic2), ['message2'])

    # def test_deliver_message_to_random_partition(self):
    #     topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
    #     write_topic = KafkaTopic(topic.name)
    #     read_topic = KafkaTopic(topic.name, {0, 1})
    #     self.client.deliver_one(write_topic, 'message')
    #
    #     self.assertEqual(self.client.consume(topic), ['message'])
    #     self.assertEqual(self.client.count(read_topic), 1)

    def test_deliver_message_to_specific_partition(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        write_topic = KafkaTopic(topic.name, {1})
        read_topic = KafkaTopic(topic.name, {0})
        self.client.deliver_one(write_topic, 'message')

        self.assertEqual(self.client.consume(topic), ['message'])
        self.assertEqual(self.client.count(write_topic), 1)
        self.assertEqual(self.client.count(read_topic), 0)

    def test_deliver_full_message(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        input_msg = KafkaMessage('message', b'123', [('extra_header', b'header_value')])
        self.client.deliver_one(topic, input_msg)

        result_msgs = self.client.consume_records(topic)

        self.assertEqual(len(result_msgs), 1)
        msg = result_msgs[0]
        self.assertEqual(msg.value, input_msg.value)
        self.assertEqual(input_msg.key, msg.key)
        self.assertIn(input_msg.headers[0], msg.headers)

    # consume

    def test_consume(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.client.deliver_one(topic, '1')
        self.client.deliver_one(topic, '2')
        self.client.deliver_one(topic, '3')

        self.assertEqual(self.client.consume(topic), ['1', '2', '3'])

        with self.assertRaises(AssertionError):
            self.client.consume(topic, limit=0)

        self.assertEqual(self.client.consume(topic, limit=1), ['3'])
        self.assertEqual(self.client.consume(topic, limit=2), ['2', '3'])
        self.assertEqual(self.client.consume(topic, limit=3), ['1', '2', '3'])
        self.assertEqual(self.client.consume(topic, limit=4), ['1', '2', '3'])

        self.assertEqual(self.client.consume(topic, offset=0), ['1', '2', '3'])
        self.assertEqual(self.client.consume(topic, offset=1), ['2', '3'])
        self.assertEqual(self.client.consume(topic, offset=2), ['3'])
        self.assertEqual(self.client.consume(topic, offset=3), [])
        self.assertEqual(self.client.consume(topic, offset=4), [])

        self.assertEqual(self.client.consume(topic, offset=-1), ['3'])
        self.assertEqual(self.client.consume(topic, offset=-2), ['2', '3'])
        self.assertEqual(self.client.consume(topic, offset=-3), ['1', '2', '3'])
        self.assertEqual(self.client.consume(topic, offset=-4), ['1', '2', '3'])

        self.assertEqual(self.client.consume(topic, limit=1, offset=0), ['1'])
        self.assertEqual(self.client.consume(topic, limit=1, offset=-1), ['3'])
        self.assertEqual(self.client.consume(topic, limit=2, offset=1), ['2', '3'])
        self.assertEqual(self.client.consume(topic, limit=2, offset=-1), ['3'])

    def test_consume_one_topic(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        tp0 = topic({0})

        self.client.deliver_one(topic, '1')
        self.client.deliver_one(topic, '2')
        self.client.deliver_one(topic, '3')

        # consume может разделить выдачу по партициям и выдать только чатсть
        # при отправке без ключа для определения партиции используется round-robin
        self.assertIn(sorted(self.client.consume(topic)), [
            ['1', '2', '3'],
            ['2'],
            ['1', '3'],
            ['1'],
            ['2', '3'],
        ])
        self.assertIn(sorted(self.client.consume(tp0)), (
            [],
            ['1'],
            ['2'],
            ['3'],
            ['1', '2'],
            ['1', '3'],
            ['2', '3'],
            ['1', '2', '3'],
        ))

    def test_consume_one_last_from_multiple_partitions_topic(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        tp0 = topic({0})
        tp1 = topic({1})
        self.client.deliver_one(tp0, '1')
        self.client.deliver_one(tp0, '2')
        self.client.deliver_one(tp1, '3')

        msgs = []
        tries = 20
        # consume может вернуть последнее сообщение случайно выбранной партиции
        for i in range(tries):
            msgs += self.client.consume(topic, 1)

        self.assertIn('3', msgs)

    def test_consume_multiple_last_from_multiple_partitions_topic(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        tp0 = topic({0})
        tp1 = topic({1})
        self.client.deliver_one(tp0, '1')
        self.client.deliver_one(tp0, '2')
        self.client.deliver_one(tp1, '3')

        tries = 10
        # consume может разбивать все сообщения по партициям при возврате
        for i in range(tries):
            self.assertIn(self.client.consume(topic, 2), [
                ['1', '2'],
                ['1', '3'],
                ['3'],
            ])
        for i in range(tries):
            self.assertIn(self.client.consume(topic, 3), [
                ['1', '2', '3'],
                ['1', '2'],
                ['3']
            ])

    def test_consume_multiple_topics(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        read_topic = topic({0})
        write_topic = topic({1})

        for i in range(10):
            self.client.deliver_one(write_topic, str(i))

        self.assertEqual(self.client.consume(read_topic), [])
        self.assertEqual(sorted(self.client.consume(topic)), list(map(str, range(10))))

    # prefetch

    def test_prefetch(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])

        self.assertEqual(sorted(self.client.prefetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4'])

        with self.assertRaises(AssertionError):
            self.client.prefetch(topic, min_count=0, morph=KafkaRecord.value)

        self.assertEqual(sorted(self.client.prefetch(topic, min_count=1, morph=KafkaRecord.value)),
                         ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.prefetch(topic, min_count=3, morph=KafkaRecord.value)),
                         ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.prefetch(topic, min_count=4, morph=KafkaRecord.value)),
                         ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.prefetch(topic, min_count=5, morph=KafkaRecord.value)),
                         ['1', '2', '3', '4'])

    def test_prefetch_from_one_partition(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2'])
        self.client.deliver(topic({1}), ['3', '4'])

        self.assertEqual(sorted(self.client.prefetch(topic({0}), morph=KafkaRecord.value)), ['1', '2'])
        self.assertEqual(sorted(self.client.prefetch(topic({1}), morph=KafkaRecord.value)), ['3', '4'])

    def test_prefetch_from_offsets(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2']) + self.client.deliver(topic({1}), ['3', '4'])

        with self.assertRaises(AssertionError):
            self.client.prefetch(topic, offsets={TopicPartition(topic.name, 0): 1}, morph=KafkaRecord.value)

        with self.assertRaises(AssertionError):
            self.client.prefetch(topic({1}), offsets={TopicPartition(topic.name, 0): 1}, morph=KafkaRecord.value)

        self.assertEqual(sorted(self.client.prefetch(topic({0}), offsets={0: 1}, morph=KafkaRecord.value)), ['2'])
        self.assertEqual(sorted(self.client.prefetch(topic({1}), offsets={1: 1}, morph=KafkaRecord.value)), ['4'])
        self.assertEqual(sorted(self.client.prefetch(topic({0}), offsets={0: 0}, morph=KafkaRecord.value)), ['1', '2'])
        self.assertEqual(sorted(self.client.prefetch(topic({1}), offsets={1: 0}, morph=KafkaRecord.value)), ['3', '4'])

        self.assertEqual(sorted(self.client.prefetch(topic, offsets={0: 1, 1: 1}, morph=KafkaRecord.value)), ['2', '4'])

    def test_new_prefetch_client_same(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic, ['1', '2', '3'])
        new_client = KafkaClient(self.config['bootstrap_server'],
                                 self.config['timeout'],
                                 consumer_configs=self.consumer_configs,
                                 consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(self.client.prefetch(topic, morph=KafkaRecord.value)), ['1', '2', '3'])

        another_new_client = KafkaClient(self.config['bootstrap_server'],
                                         self.config['timeout'],
                                         consumer_configs=self.consumer_configs,
                                         consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(another_new_client.prefetch(topic, morph=KafkaRecord.value)), ['1', '2', '3'])

    # fetch

    def test_fetch_less(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])

        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, min_count=1, morph=KafkaRecord.value)), [])

    def test_fetch_zero(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4'])

        with self.assertRaises(AssertionError):
            self.client.fetch(topic, min_count=0, morph=KafkaRecord.value)

    def test_fetch_exact(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, min_count=4, morph=KafkaRecord.value)), [])

    def test_fetch_more(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, min_count=5, morph=KafkaRecord.value)), [])

    def test_fetch_after_prefetch(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.prefetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, min_count=5, morph=KafkaRecord.value)), ['1', '2', '3', '4'])

    def test_prefetch_after_fetch(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1, 2}))
        self.client.deliver(topic, ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, min_count=5, morph=KafkaRecord.value)), ['1', '2', '3', '4'])
        self.assertEqual(sorted(self.client.prefetch(topic, morph=KafkaRecord.value)), [])

    def test_fetch_one_first_partition(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2'])
        self.client.deliver(topic({1}), ['3', '4'])

        self.assertEqual(sorted(self.client.fetch(topic({0}), morph=KafkaRecord.value)), ['1', '2'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['3', '4'])

    def test_fetch_one_second_partition(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2'])
        self.client.deliver(topic({1}), ['3', '4'])

        self.assertEqual(sorted(self.client.fetch(topic({1}), morph=KafkaRecord.value)), ['3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2'])

    def test_fetch_from_offsets(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2']) + self.client.deliver(topic({1}), ['3', '4'])

        with self.assertRaises(AssertionError):
            self.client.fetch(topic, offsets={TopicPartition(topic.name, 0): 1}, morph=KafkaRecord.value)

        with self.assertRaises(AssertionError):
            self.client.fetch(topic({1}), offsets={TopicPartition(topic.name, 0): 1}, morph=KafkaRecord.value)

        self.assertEqual(sorted(self.client.fetch(topic, offsets={0: 1, 1: 1}, morph=KafkaRecord.value)), ['2', '4'])

    def test_fetch_one_partition_by_offsets(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2']) + self.client.deliver(topic({1}), ['3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic({0}), offsets={0: 1}, morph=KafkaRecord.value)), ['2'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['3', '4'])

    def test_fetch_one_second_partition_by_offsets(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2']) + self.client.deliver(topic({1}), ['3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic({1}), offsets={1: 1}, morph=KafkaRecord.value)), ['4'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2'])

    def test_fetch_partitions_independently(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic({0}), ['1', '2']) + self.client.deliver(topic({1}), ['3', '4'])
        self.assertEqual(sorted(self.client.fetch(topic({1}), offsets={1: 1}, morph=KafkaRecord.value)), ['4'])
        self.assertEqual(sorted(self.client.fetch(topic({0}), offsets={0: 1}, morph=KafkaRecord.value)), ['2'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), [])

    def test_fetched_topic_new_added_messages(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic, ['1', '2', '3', '4', '5'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4', '5'])

        self.client.deliver(topic({1}), ['5', '6', '7', '8'])
        self.assertEqual(sorted(self.client.fetch(topic, morph=KafkaRecord.value)), ['5', '6', '7', '8'])

    def test_new_fetch_client_same(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic, ['1', '2', '3', '4', '5'])
        new_client = KafkaClient(self.config['bootstrap_server'],
                                 self.config['timeout'],
                                 consumer_configs=self.consumer_configs,
                                 consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(new_client.fetch(topic, morph=KafkaRecord.value)), ['1', '2', '3', '4', '5'])
        another_new_client = KafkaClient(self.config['bootstrap_server'],
                                         self.config['timeout'],
                                         consumer_configs=self.consumer_configs,
                                         consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(another_new_client.fetch(topic, morph=KafkaRecord.value)), [])

    # fetch-prefetch
    def test_fetch_prefetch_fetch_client_same(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.client.deliver(topic, ['1', '2'])

        one_client = KafkaClient(self.config['bootstrap_server'],
                                 self.config['timeout'],
                                 consumer_configs=self.consumer_configs,
                                 consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(one_client.fetch(topic, morph=KafkaRecord.value)), ['1', '2'])

        self.client.deliver(topic, ['3', '4', '5'])
        new_client = KafkaClient(self.config['bootstrap_server'],
                                 self.config['timeout'],
                                 consumer_configs=self.consumer_configs,
                                 consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(new_client.prefetch(topic, morph=KafkaRecord.value)), ['3', '4', '5'])

        another_new_client = KafkaClient(self.config['bootstrap_server'],
                                         self.config['timeout'],
                                         consumer_configs=self.consumer_configs,
                                         consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(another_new_client.prefetch(topic, morph=KafkaRecord.value)), ['3', '4', '5'])

        third_new_client = KafkaClient(self.config['bootstrap_server'],
                                       self.config['timeout'],
                                       consumer_configs=self.consumer_configs,
                                       consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(third_new_client.fetch(topic, morph=KafkaRecord.value)), ['3', '4', '5'])

        fourth_new_client = KafkaClient(self.config['bootstrap_server'],
                                        self.config['timeout'],
                                        consumer_configs=self.consumer_configs,
                                        consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(fourth_new_client.fetch(topic, morph=KafkaRecord.value)), [])

        fifth_new_client = KafkaClient(self.config['bootstrap_server'],
                                       self.config['timeout'],
                                       consumer_configs=self.consumer_configs,
                                       consumer_offsets_store=self.persistent_store)
        self.assertEqual(sorted(fifth_new_client.prefetch(topic, morph=KafkaRecord.value)), [])

    # lag

    def test_empty_topic_not_lag(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.assertEqual(self.client.lag(topic), 0)

    def test_empty_topic_with_partition_not_lag(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        self.assertEqual(self.client.lag(topic), 0)

    def test_new_msg_in_topic_increase_lag(self):
        topic = self.client.create(KafkaTopic(uuid4()))
        self.client.deliver_one(topic, 'message1')
        self.assertEqual(self.client.lag(topic), 1)

        self.client.deliver_one(topic, 'message2')
        self.assertEqual(self.client.lag(topic), 2)

    def test_new_msg_in_topic_with_partition_increase_lag(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        topic_p1 = KafkaTopic(topic.name, {0})
        topic_p2 = KafkaTopic(topic.name, {1})
        self.client.deliver_one(topic_p1, 'message')
        self.assertEqual(self.client.lag(topic), 1)

        self.client.deliver_one(topic_p2, 'message')
        self.assertEqual(self.client.lag(topic), 2)

        self.client.deliver_one(topic_p1, 'message')
        self.assertEqual(self.client.lag(topic), 3)

        self.client.deliver_one(topic_p2, 'message')
        self.assertEqual(self.client.lag(topic), 4)

    def test_group_lag_counted_from_last_commit(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        topic_p1 = KafkaTopic(topic.name, {0})
        topic_p2 = KafkaTopic(topic.name, {1})
        self.client.deliver_one(topic_p1, 'message1')
        self.client.deliver_one(topic_p2, 'message2')
        self.assertEqual(self.client.lag(topic), 2)

        self.client.consume_and_commit(topic, 2)
        self.assertEqual(self.client.lag(topic), 0)

        self.client.deliver_one(topic_p2, 'message3')
        self.assertEqual(self.client.lag(topic), 1)
        self.assertEqual(self.client.count(topic), 3)

    def test_same_consumer_groups_same_lag(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        topic_p1 = KafkaTopic(topic.name, {0})
        topic_p2 = KafkaTopic(topic.name, {1})
        self.client.deliver_one(topic_p1, 'message1')
        self.client.deliver_one(topic_p2, 'message2')
        self.assertEqual(self.client.lag(topic), 2)

        new_client = KafkaClient(self.config['bootstrap_server'], consumer_configs=self.consumer_configs)
        self.assertEqual(new_client.lag(topic), 2)

        self.client.consume_and_commit(topic, 2)
        self.assertEqual(self.client.lag(topic), 0)
        self.assertEqual(new_client.lag(topic), 0)

        self.client.deliver_one(topic_p2, 'message3')
        self.assertEqual(self.client.lag(topic), 1)
        self.assertEqual(new_client.lag(topic), 1)

    def test_some_consumer_groups_some_lag(self):
        topic = self.client.create(KafkaTopic(uuid4(), {0, 1}))
        topic_p1 = KafkaTopic(topic.name, {0})
        topic_p2 = KafkaTopic(topic.name, {1})
        self.client.deliver_one(topic_p1, 'message1')
        self.client.deliver_one(topic_p2, 'message2')
        self.assertEqual(self.client.lag(topic), 2)

        some_client = KafkaClient(self.config['bootstrap_server'], consumer_configs={'group_id': 'some_consumer_group'})
        self.assertEqual(some_client.lag(topic), 2)

        self.client.consume_and_commit(topic, 2)
        self.assertEqual(self.client.lag(topic), 0)
        self.assertEqual(some_client.lag(topic), 2)
