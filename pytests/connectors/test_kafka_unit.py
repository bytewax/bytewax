"""Kafka connector tests that do not need a running broker.

The Kafka client classes the connector instantiates are replaced with
small fakes, so these run everywhere, unlike the broker-backed tests in
`test_kafka.py`.

"""

import json
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import bytewax.connectors.kafka as kafka_mod
import bytewax.operators as op
from bytewax.connectors.kafka import (
    KafkaError,
    KafkaSink,
    KafkaSinkMessage,
    KafkaSource,
    KafkaSourceMessage,
)
from bytewax.connectors.kafka import operators as kop
from bytewax.connectors.kafka.serde import PlainAvroDeserializer, PlainAvroSerializer
from bytewax.dataflow import Dataflow
from bytewax.errors import BytewaxRuntimeError
from bytewax.testing import TestingSink, TestingSource, run_main
from confluent_kafka import OFFSET_BEGINNING, KafkaException, TopicPartition
from confluent_kafka import KafkaError as ConfluentKafkaError
from confluent_kafka.serialization import StringDeserializer, StringSerializer
from prometheus_client import REGISTRY
from pytest import fail, fixture, importorskip, mark, raises

TOPIC = "topic-a"

AVRO_SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "Reading",
        "fields": [
            {"name": "sensor", "type": "string"},
            {"name": "value", "type": "double"},
        ],
    }
)


@dataclass
class _FakeMsg:
    """Stand-in for `confluent_kafka.Message`."""

    _offset: int
    _key: Optional[bytes] = b"key"
    _value: Optional[bytes] = b"value"
    _error: Optional[ConfluentKafkaError] = None
    _headers: Optional[List[Tuple[str, bytes]]] = None
    _partition: int = 0
    _topic: str = TOPIC

    def error(self):
        return self._error

    def headers(self):
        return self._headers

    def key(self):
        return self._key

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def latency(self):
        return 0.5

    def offset(self):
        return self._offset

    def partition(self):
        return self._partition

    def timestamp(self):
        return (1, 1000 + self._offset)


def _eof_msg(offset: int) -> _FakeMsg:
    return _FakeMsg(
        offset, _error=ConfluentKafkaError(ConfluentKafkaError._PARTITION_EOF)
    )


class _FakeConsumer:
    """Stand-in for `confluent_kafka.Consumer`.

    Each `consume` call returns the next pre-loaded batch, then empty
    batches.

    """

    instances: List["_FakeConsumer"] = []
    batches: List[List[_FakeMsg]] = []

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.assigned: List[TopicPartition] = []
        self.closed = False
        self._batches = list(type(self).batches)
        type(self).instances.append(self)

    def assign(self, parts):
        self.assigned = parts

    def consume(self, num_messages, timeout):
        if self._batches:
            return self._batches.pop(0)
        return []

    def close(self):
        self.closed = True


@fixture
def fake_consumer(monkeypatch):
    _FakeConsumer.instances = []
    _FakeConsumer.batches = []
    monkeypatch.setattr(kafka_mod, "Consumer", _FakeConsumer)
    return _FakeConsumer


@dataclass
class _FakePartitionMetadata:
    id: int


@dataclass
class _FakeTopicMetadata:
    partitions: Dict[int, _FakePartitionMetadata]
    error: Optional[ConfluentKafkaError] = None


@dataclass
class _FakeClusterMetadata:
    topics: Dict[str, _FakeTopicMetadata]


class _FakeAdminClient:
    """Stand-in for `confluent_kafka.admin.AdminClient`.

    Like the real client, an unknown topic is still listed, with an
    `UNKNOWN_TOPIC_OR_PART` error and no partitions.

    """

    instances: List["_FakeAdminClient"] = []
    topics: Dict[str, _FakeTopicMetadata] = {}
    list_topics_raises: Optional[KafkaException] = None
    omit_topics: bool = False

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.polled: List[float] = []
        self.listed: List[Tuple[str, float]] = []
        type(self).instances.append(self)

    def poll(self, timeout):
        self.polled.append(timeout)

    def list_topics(self, topic, timeout):
        self.listed.append((topic, timeout))
        if type(self).list_topics_raises is not None:
            raise type(self).list_topics_raises
        if type(self).omit_topics:
            return _FakeClusterMetadata({})
        unknown = _FakeTopicMetadata(
            {}, error=ConfluentKafkaError(ConfluentKafkaError.UNKNOWN_TOPIC_OR_PART)
        )
        return _FakeClusterMetadata({topic: type(self).topics.get(topic, unknown)})


@fixture
def fake_admin(monkeypatch):
    _FakeAdminClient.instances = []
    _FakeAdminClient.topics = {}
    _FakeAdminClient.list_topics_raises = None
    _FakeAdminClient.omit_topics = False
    monkeypatch.setattr(kafka_mod, "AdminClient", _FakeAdminClient)
    return _FakeAdminClient


@dataclass
class _FakeProducer:
    """Stand-in for `confluent_kafka.Producer`.

    Models librdkafka's local queue: `produce` raises `BufferError`
    while `queue_limit` messages are queued, or for every message if
    `too_large` (a message bigger than the whole queue). Messages stay
    counted in `len` until their delivery report is served, as in
    confluent-kafka.

    Delivery reports go to each message's `on_delivery`, or to the
    `on_delivery` in the config like librdkafka's default callback,
    with `delivery_error`. They are served one at a time, so a callback
    that raises leaves the rest for later. Queued messages are only
    delivered while waiting (`poll` with a timeout, or `flush`); this
    is stricter than librdkafka, whose `poll(0)` also serves reports
    that are already done. Messages to `stuck_topics` never get a
    report until they are purged, like messages to unreachable brokers
    with `message.timeout.ms=0`. `flush` returns how many messages are
    still counted, like confluent-kafka's; without a timeout it would
    wait forever for a stuck message, so it fails the test instead.
    `purge` drops queued messages without waiting, like
    confluent-kafka's, and their `_PURGE_QUEUE` reports are served only
    by a later `flush` or `poll` with a timeout. `produce_error` is
    raised synchronously from `produce`, like librdkafka does for e.g.
    a message bigger than `message.max.bytes`.

    """

    config: Dict[str, Any]
    produced: List[Dict[str, Any]] = field(default_factory=list)
    flushes: int = 0
    flush_timeouts: List[Optional[float]] = field(default_factory=list)
    purges: int = 0
    polls: List[float] = field(default_factory=list)
    queue_limit: Optional[int] = None
    too_large: bool = False
    produce_error: Optional[ConfluentKafkaError] = None
    delivery_error: Optional[ConfluentKafkaError] = None
    stuck_topics: Tuple[str, ...] = ()
    _pending: List[Tuple[Any, Dict[str, Any]]] = field(default_factory=list)
    _purged: List[Tuple[Any, Dict[str, Any]]] = field(default_factory=list)
    _buffer_errors: int = 0

    def __len__(self):
        return len(self._pending) + len(self._purged)

    def produce(self, **kwargs):
        if self.produce_error is not None:
            raise KafkaException(self.produce_error)
        if self.too_large or (
            self.queue_limit is not None and len(self._pending) >= self.queue_limit
        ):
            self._buffer_errors += 1
            # Waiting can never make room for a message bigger than
            # the queue; fail the test instead of spinning forever.
            assert self._buffer_errors < 100, "retried a full queue forever"
            msg = "Local: Queue full"
            raise BufferError(msg)
        on_delivery = kwargs.pop("on_delivery", None)
        self.produced.append(kwargs)
        self._pending.append((on_delivery, kwargs))

    def _report(self, queue, err, stuck_topics=()):
        stuck = [m for m in queue if m[1]["topic"] in stuck_topics]
        queue[:] = [m for m in queue if m[1]["topic"] not in stuck_topics]
        try:
            while queue:
                on_delivery, kwargs = queue.pop(0)
                if on_delivery is None:
                    on_delivery = self.config.get("on_delivery")
                if on_delivery is not None:
                    on_delivery(err, _FakeMsg(-1, _topic=kwargs["topic"]))
        finally:
            queue.extend(stuck)

    def _serve(self):
        self._report(
            self._purged, ConfluentKafkaError(ConfluentKafkaError._PURGE_QUEUE)
        )
        self._report(self._pending, self.delivery_error, self.stuck_topics)

    def poll(self, timeout):
        self.polls.append(timeout)
        if timeout > 0:
            self._serve()

    def flush(self, timeout=None):
        self.flushes += 1
        self.flush_timeouts.append(timeout)
        self._serve()
        assert timeout is not None or not self, "flush without a timeout waits forever"
        return len(self)

    def purge(self):
        self.purges += 1
        self._purged.extend(self._pending)
        self._pending = []


@fixture
def fake_producer(monkeypatch):
    producers: List[_FakeProducer] = []

    def build(config):
        producer = _FakeProducer(config)
        producers.append(producer)
        return producer

    monkeypatch.setattr(kafka_mod, "Producer", build)
    return producers


def _parts(n: int) -> Dict[int, _FakePartitionMetadata]:
    return {i: _FakePartitionMetadata(i) for i in range(n)}


def test_list_parts_one_part_per_topic_partition(fake_admin):
    fake_admin.topics = {
        "a": _FakeTopicMetadata(_parts(2)),
        "b": _FakeTopicMetadata(_parts(1)),
    }

    src = KafkaSource(["broker:9092"], ["a", "b"], add_config={"client.id": "test"})

    assert src.list_parts() == ["0-a", "1-a", "0-b"]
    (client,) = fake_admin.instances
    config = dict(client.config)
    assert callable(config.pop("error_cb"))
    assert config == {"bootstrap.servers": "broker:9092", "client.id": "test"}
    # Auth callbacks are kicked off before listing topics.
    assert client.polled == [0]
    assert client.listed == [("a", 30.0), ("b", 30.0)]


def test_list_parts_raises_on_missing_topic(fake_admin):
    src = KafkaSource(["broker:9092"], ["missing"])

    expect = (
        "error listing partitions for Kafka topic 'missing': "
        "Broker: Unknown topic or partition"
    )
    with raises(RuntimeError, match=re.escape(expect)):
        src.list_parts()


def test_list_parts_raises_on_topic_error(fake_admin):
    err = ConfluentKafkaError(ConfluentKafkaError.TOPIC_AUTHORIZATION_FAILED)
    fake_admin.topics = {"a": _FakeTopicMetadata({}, error=err)}
    src = KafkaSource(["broker:9092"], ["a"])

    expect = (
        "error listing partitions for Kafka topic 'a': "
        "Broker: Topic authorization failed"
    )
    with raises(RuntimeError, match=re.escape(expect)):
        src.list_parts()


def test_list_parts_raises_on_unreachable_brokers(fake_admin):
    # What the real client raises once `list_topics` times out
    # without reaching any broker.
    err = KafkaException(
        ConfluentKafkaError(
            ConfluentKafkaError._TRANSPORT,
            "Failed to get metadata: Local: Broker transport failure",
        )
    )
    fake_admin.list_topics_raises = err
    src = KafkaSource(["b1:9092", "b2:9092"], ["a"])

    expect = (
        "could not fetch metadata for Kafka topic 'a' from brokers "
        "'b1:9092,b2:9092' within 30 seconds: "
        "Failed to get metadata: Local: Broker transport failure"
    )
    with raises(RuntimeError, match=re.escape(expect)) as exc_info:
        src.list_parts()
    assert exc_info.value.__cause__ is err


def test_list_parts_names_brokers_from_add_config(fake_admin):
    fake_admin.list_topics_raises = KafkaException(
        ConfluentKafkaError(ConfluentKafkaError._TRANSPORT)
    )
    src = KafkaSource(
        ["ignored:9092"], ["a"], add_config={"bootstrap.servers": "real:9092"}
    )

    with raises(RuntimeError, match=re.escape("from brokers 'real:9092'")):
        src.list_parts()


def test_list_parts_raises_if_metadata_omits_topic(fake_admin):
    # The real client reports a missing topic through the topic's
    # `error` instead; this guards against a response without it.
    fake_admin.omit_topics = True
    src = KafkaSource(["broker:9092"], ["a"])

    with raises(RuntimeError, match=re.escape("Kafka topic 'a' was not found")):
        src.list_parts()


def test_list_parts_raises_on_no_partitions(fake_admin):
    fake_admin.topics = {"a": _FakeTopicMetadata({})}
    src = KafkaSource(["broker:9092"], ["a"])

    with raises(RuntimeError, match="no partitions listed for Kafka topic 'a'"):
        src.list_parts()


def test_build_part_consumer_config(fake_consumer):
    src = KafkaSource(
        ["b1:9092", "b2:9092"],
        [TOPIC],
        tail=False,
        add_config={"client.id": "test", "statistics.interval.ms": "5000"},
    )

    part = src.build_part("step", f"2-{TOPIC}", None)

    (consumer,) = fake_consumer.instances
    config = dict(consumer.config)
    assert callable(config.pop("stats_cb"))
    assert config == {
        "group.id": "BYTEWAX_IGNORED",
        "enable.auto.commit": "false",
        "bootstrap.servers": "b1:9092,b2:9092",
        "enable.partition.eof": "True",
        # User config overrides the defaults.
        "statistics.interval.ms": "5000",
        "client.id": "test",
    }
    assert consumer.assigned == [TopicPartition(TOPIC, 2, OFFSET_BEGINNING)]
    assert part.snapshot() == OFFSET_BEGINNING


def test_build_part_tail_disables_partition_eof(fake_consumer):
    KafkaSource(["b:9092"], [TOPIC]).build_part("step", f"0-{TOPIC}", None)

    (consumer,) = fake_consumer.instances
    assert consumer.config["enable.partition.eof"] == "False"


def test_build_part_topic_with_dash(fake_consumer):
    KafkaSource(["b:9092"], ["my-topic-1"]).build_part("step", "3-my-topic-1", None)

    (consumer,) = fake_consumer.instances
    assert consumer.assigned == [TopicPartition("my-topic-1", 3, OFFSET_BEGINNING)]


def test_build_part_resume_state_overrides_starting_offset(fake_consumer):
    src = KafkaSource(["b:9092"], [TOPIC], starting_offset=7)

    part = src.build_part("step", f"0-{TOPIC}", 42)

    (consumer,) = fake_consumer.instances
    assert consumer.assigned == [TopicPartition(TOPIC, 0, 42)]
    assert part.snapshot() == 42


def test_build_part_starting_offset_without_resume_state(fake_consumer):
    src = KafkaSource(["b:9092"], [TOPIC], starting_offset=7)

    part = src.build_part("step", f"0-{TOPIC}", None)

    (consumer,) = fake_consumer.instances
    assert consumer.assigned == [TopicPartition(TOPIC, 0, 7)]
    assert part.snapshot() == 7


def test_next_batch_converts_messages_and_tracks_offset(fake_consumer):
    fake_consumer.batches = [
        [_FakeMsg(10, _headers=[("h", b"1")]), _FakeMsg(11, _key=None, _value=None)],
        [_FakeMsg(12)],
    ]
    part = KafkaSource(["b:9092"], [TOPIC]).build_part("step", f"0-{TOPIC}", 10)

    assert part.next_batch() == [
        KafkaSourceMessage(
            key=b"key",
            value=b"value",
            topic=TOPIC,
            headers=[("h", b"1")],
            latency=0.5,
            offset=10,
            partition=0,
            timestamp=(1, 1010),
        ),
        KafkaSourceMessage(
            key=None,
            value=None,
            topic=TOPIC,
            headers=[],
            latency=0.5,
            offset=11,
            partition=0,
            timestamp=(1, 1011),
        ),
    ]
    # Resume from the message after the last one emitted.
    assert part.snapshot() == 12

    assert [m.offset for m in part.next_batch()] == [12]
    assert part.snapshot() == 13

    # Nothing new: empty batch and the resume offset doesn't move.
    assert part.next_batch() == []
    assert part.snapshot() == 13


def test_next_batch_emits_messages_before_eof_then_stops(fake_consumer):
    fake_consumer.batches = [[_FakeMsg(0), _FakeMsg(1), _eof_msg(2), _FakeMsg(2)]]
    part = KafkaSource(["b:9092"], [TOPIC], tail=False).build_part(
        "step", f"0-{TOPIC}", None
    )

    assert [m.offset for m in part.next_batch()] == [0, 1]
    assert part.snapshot() == 2
    with raises(StopIteration):
        part.next_batch()


def test_next_batch_raises_on_error(fake_consumer):
    err = ConfluentKafkaError(ConfluentKafkaError._TRANSPORT, "broker went away")
    fake_consumer.batches = [[_FakeMsg(0), _FakeMsg(1, _error=err)]]
    part = KafkaSource(["b:9092"], [TOPIC]).build_part("step", f"0-{TOPIC}", None)

    expect = f"error consuming from Kafka topic {TOPIC!r}"
    with raises(RuntimeError, match=re.escape(expect)):
        part.next_batch()


def test_next_batch_emits_error_when_not_raising(fake_consumer):
    err = ConfluentKafkaError(ConfluentKafkaError._TRANSPORT, "broker went away")
    fake_consumer.batches = [[_FakeMsg(0), _FakeMsg(1, _error=err), _FakeMsg(2)]]
    part = KafkaSource(["b:9092"], [TOPIC], raise_on_errors=False).build_part(
        "step", f"0-{TOPIC}", None
    )

    first, second, third = part.next_batch()

    assert isinstance(first, KafkaSourceMessage)
    assert isinstance(second, KafkaError)
    assert second.err == err
    assert second.msg.offset == 1
    assert isinstance(third, KafkaSourceMessage)
    # Errors don't stop the offset from advancing.
    assert part.snapshot() == 3


def test_close_closes_consumer(fake_consumer):
    part = KafkaSource(["b:9092"], [TOPIC]).build_part("step", f"0-{TOPIC}", None)

    part.close()

    (consumer,) = fake_consumer.instances
    assert consumer.closed


def _lag(step_id: str, partition: int) -> Optional[float]:
    return REGISTRY.get_sample_value(
        "bytewax_kafka_consumer_lag",
        {"step_id": step_id, "topic": TOPIC, "partition": str(partition)},
    )


def _stats(partition: int, ls_offset: int) -> str:
    return json.dumps(
        {"topics": {TOPIC: {"partitions": {str(partition): {"ls_offset": ls_offset}}}}}
    )


def test_stats_callback_sets_consumer_lag(fake_consumer):
    part = KafkaSource(["b:9092"], [TOPIC]).build_part("lag_step", f"1-{TOPIC}", 40)
    stats_cb = fake_consumer.instances[0].config["stats_cb"]

    stats_cb(_stats(1, 100))

    assert _lag("lag_step", 1) == 60
    part.close()


def test_stats_callback_skips_lag_for_logical_offset(fake_consumer):
    KafkaSource(["b:9092"], [TOPIC]).build_part("no_lag_step", f"0-{TOPIC}", None)
    stats_cb = fake_consumer.instances[0].config["stats_cb"]

    # The offset is still the logical `OFFSET_BEGINNING`, so a lag
    # can't be computed.
    stats_cb(_stats(0, 100))

    assert _lag("no_lag_step", 0) is None


def test_sink_build_config(fake_producer):
    sink = KafkaSink(["b1:9092", "b2:9092"], TOPIC, add_config={"acks": "all"})

    sink.build("step", 0, 1)

    (producer,) = fake_producer
    config = dict(producer.config)
    assert callable(config.pop("error_cb"))
    assert config == {"bootstrap.servers": "b1:9092,b2:9092", "acks": "all"}


def test_sink_write_batch_topic_selection(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)

    part.write_batch(
        [
            KafkaSinkMessage(b"k1", b"v1"),
            KafkaSinkMessage(
                b"k2", b"v2", topic="other", headers=[("h", b"1")], timestamp=123
            ),
        ]
    )

    (producer,) = fake_producer
    assert producer.produced == [
        {"value": b"v1", "key": b"k1", "headers": [], "topic": TOPIC, "timestamp": 0},
        {
            "value": b"v2",
            "key": b"k2",
            "headers": [("h", b"1")],
            "topic": "other",
            "timestamp": 123,
        },
    ]
    # Each batch is flushed before returning.
    assert producer.flushes == 1

    part.close()
    assert producer.flushes == 2


def test_sink_write_batch_waits_when_queue_full(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.queue_limit = 1

    part.write_batch([KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")])

    assert [m["value"] for m in producer.produced] == [b"v1", b"v2"]
    # It waited for room in the queue instead of failing the batch.
    assert any(t > 0 for t in producer.polls)


def test_sink_write_batch_raises_on_delivery_failure(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    producer.delivery_error = err

    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v")])

    assert str(exc_info.value) == (
        f"failed to deliver a message to Kafka topic {TOPIC!r}: "
        f"{err.name()}: {err.str()}"
    )
    cause = exc_info.value.__cause__
    assert isinstance(cause, KafkaException)
    assert cause.args[0] == err


def test_sink_write_batch_raises_on_delivery_failure_while_queue_full(
    fake_producer,
):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.queue_limit = 1
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)

    # The first message is queued, the second waits for room, and the
    # first one's failed delivery must stop the wait.
    with raises(RuntimeError, match="failed to deliver"):
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")]
        )

    assert [m["value"] for m in producer.produced] == [b"v1"]


def test_sink_write_batch_raises_on_delivery_failure_while_others_wait(
    fake_producer,
):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    # The other topic's brokers are unreachable, and with
    # `message.timeout.ms=0` librdkafka never gives up on its message.
    producer.stuck_topics = ("other",)

    # The first message's failed delivery must fail the batch without
    # waiting for the other one.
    with raises(RuntimeError, match="failed to deliver"):
        part.write_batch(
            [
                KafkaSinkMessage(b"k1", b"v1"),
                KafkaSinkMessage(b"k2", b"v2", topic="other"),
            ]
        )

    # `close` then purges the stuck message and serves its report.
    part.close()
    assert len(producer) == 0


def test_sink_write_batch_raises_on_message_larger_than_queue(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.too_large = True

    # Nothing is queued, so waiting can't make room: fail right away
    # instead of retrying forever.
    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v" * 10)])

    assert producer.polls == []

    assert str(exc_info.value) == (
        f"message for Kafka topic {TOPIC!r} is larger than the producer's "
        "local queue (`queue.buffering.max.kbytes`)"
    )
    assert isinstance(exc_info.value.__cause__, BufferError)


def test_sink_write_batch_wraps_produce_errors(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError.MSG_SIZE_TOO_LARGE)
    producer.produce_error = err

    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v")])

    assert str(exc_info.value) == (
        f"failed to produce a message to Kafka topic {TOPIC!r}: {err.str()}"
    )
    cause = exc_info.value.__cause__
    assert isinstance(cause, KafkaException)
    assert cause.args[0] == err


def test_sink_close_does_not_raise_on_delivery_failure(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    part.write_batch([KafkaSinkMessage(b"k1", b"v1")])
    # A message is still queued when the sink is closed, and fails.
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    producer.produce(topic=TOPIC, value=b"v2", on_delivery=part._on_delivery)

    # `close` also runs while unwinding from a failed `write_batch`;
    # raising there aborts the whole process.
    part.close()


def test_sink_write_batch_stops_after_poll_zero_delivery_failure(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError.INVALID_RECORD)
    producer.delivery_error = err
    orig_poll = producer.poll

    def poll_serving_zero(timeout):
        orig_poll(timeout)
        if timeout == 0:
            producer._serve()

    producer.poll = poll_serving_zero

    with raises(RuntimeError) as exc_info:
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")]
        )

    assert [m["value"] for m in producer.produced] == [b"v1"]
    assert f"{err.name()}: {err.str()}" in str(exc_info.value)


def test_sink_write_batch_reports_failed_message_count(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    producer.delivery_error = err

    with raises(RuntimeError) as exc_info:
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")]
        )

    assert str(exc_info.value) == (
        f"failed to deliver a message to Kafka topic {TOPIC!r}: "
        f"{err.name()}: {err.str()} (2 messages failed)"
    )


def test_sink_close_logs_purged_and_delivery_errors(fake_producer, caplog):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    producer.delivery_error = err
    producer.stuck_topics = ("other",)

    with raises(RuntimeError):
        part.write_batch(
            [
                KafkaSinkMessage(b"k1", b"v1"),
                KafkaSinkMessage(b"k2", b"v2", topic="other"),
            ]
        )

    with caplog.at_level("WARNING", logger="bytewax.connectors.kafka"):
        part.close()

    assert any(
        "purged 1 queued Kafka messages on close (0 still pending)" in m
        for m in caplog.messages
    )

    caplog.clear()
    part2 = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    producer2 = fake_producer[-1]
    producer2.delivery_error = err
    producer2.produce(topic=TOPIC, value=b"v", on_delivery=part2._on_delivery)
    with caplog.at_level("ERROR", logger="bytewax.connectors.kafka"):
        part2.close()

    assert any(
        f"Kafka delivery failed during close for topic {TOPIC!r}: "
        f"{err.name()}: {err.str()}" in m
        for m in caplog.messages
    )


def test_sink_close_purges_after_failed_write(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    with raises(RuntimeError):
        part.write_batch([KafkaSinkMessage(b"k", b"v")])
    flushes = producer.flushes

    part.close()

    # The dataflow is failing and resuming re-sends anything queued, so
    # don't wait up to `message.timeout.ms` for it: purge, then serve
    # the purged messages' reports with a short flush timeout.
    assert producer.purges == 1
    assert producer.flushes == flushes + 1
    assert 0 < producer.flush_timeouts[-1] <= 5


@mark.parametrize(
    "exc",
    [ValueError("boom"), KeyboardInterrupt("boom"), SystemExit("boom")],
    ids=lambda exc: type(exc).__name__,
)
def test_sink_close_after_user_on_delivery_raises(fake_producer, caplog, exc):
    def on_delivery(err, msg):
        raise exc

    sink = KafkaSink(["b:9092"], TOPIC, add_config={"on_delivery": on_delivery})
    part = sink.build("step", 0, 1)
    (producer,) = fake_producer

    # The user's exception reaches the dataflow...
    with raises(type(exc), match="boom"):
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")]
        )
    flushes = producer.flushes

    # ...and `close`, which also runs while unwinding from it, must
    # neither raise, whatever the callback raises, nor wait on the
    # messages still queued.
    try:
        part.close()
    except BaseException as ex:
        fail(f"close raised {ex!r}")

    assert producer.purges == 1
    assert producer.flushes == flushes + 1
    assert 0 < producer.flush_timeouts[-1] <= 5
    # It logs the error it swallowed instead.
    assert f"error closing Kafka producer: {exc!r}" in caplog.messages


def test_sink_close_serves_every_report_when_user_on_delivery_raises(
    fake_producer, caplog
):
    reports = []

    def on_delivery(err, msg):
        reports.append(err)
        msg = "boom"
        raise ValueError(msg)

    sink = KafkaSink(["b:9092"], TOPIC, add_config={"on_delivery": on_delivery})
    part = sink.build("step", 0, 1)
    (producer,) = fake_producer
    with raises(ValueError, match="boom"):
        part.write_batch(
            [
                KafkaSinkMessage(b"k1", b"v1"),
                KafkaSinkMessage(b"k2", b"v2"),
                KafkaSinkMessage(b"k3", b"v3"),
            ]
        )

    part.close()

    # Each queued message holds a reference to the sink, and through it
    # to the producer, until its report is served; one raising callback
    # must not leave the other reports unserved.
    assert len(reports) == 3
    assert len(producer) == 0
    # It logs the first error it swallowed.
    assert (
        caplog.messages.count("error closing Kafka producer: ValueError('boom')") == 1
    )


def test_sink_close_purges_after_missing_topic_mid_batch(fake_producer):
    reports = []
    sink = KafkaSink(
        ["b:9092"],
        None,
        add_config={"on_delivery": lambda err, msg: reports.append(err)},
    )
    part = sink.build("step", 0, 1)
    (producer,) = fake_producer

    with raises(RuntimeError, match="No topic to produce to"):
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1", topic="t"), KafkaSinkMessage(b"k2", b"v2")]
        )
    flushes = producer.flushes

    part.close()

    assert producer.purges == 1
    assert producer.flushes == flushes + 1
    assert 0 < producer.flush_timeouts[-1] <= 5
    # Delivery reports for the purged message are still served.
    assert [err.code() for err in reports] == [ConfluentKafkaError._PURGE_QUEUE]


def test_sink_calls_user_on_delivery(fake_producer):
    reports = []
    sink = KafkaSink(
        ["b:9092"],
        TOPIC,
        add_config={"on_delivery": lambda err, msg: reports.append((err, msg.topic()))},
    )
    part = sink.build("step", 0, 1)

    part.write_batch(
        [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2", topic="other")]
    )

    assert reports == [(None, TOPIC), (None, "other")]


@mark.parametrize("on_delivery", ["not callable", None])
def test_sink_build_rejects_non_callable_on_delivery(fake_producer, on_delivery):
    sink = KafkaSink(["b:9092"], TOPIC, add_config={"on_delivery": on_delivery})

    with raises(TypeError, match="on_delivery"):
        sink.build("step", 0, 1)


@mark.parametrize("error_cb", ["not callable", None])
def test_kafka_rejects_non_callable_error_cb(fake_admin, fake_producer, error_cb):
    with raises(TypeError, match="error_cb"):
        KafkaSource(["b:9092"], [TOPIC], add_config={"error_cb": error_cb}).list_parts()
    with raises(TypeError, match="error_cb"):
        KafkaSink(["b:9092"], TOPIC, add_config={"error_cb": error_cb}).build(
            "step", 0, 1
        )


def test_source_list_parts_appends_error_cb_and_chains_user_cb(fake_admin):
    user_errs = []
    ssl_err = ConfluentKafkaError(ConfluentKafkaError._SSL)
    all_down = ConfluentKafkaError(ConfluentKafkaError._ALL_BROKERS_DOWN)
    transport_err = ConfluentKafkaError(ConfluentKafkaError._TRANSPORT)

    orig_list = fake_admin.list_topics

    def failing_list(self, topic, timeout):
        self.config["error_cb"](ssl_err)
        self.config["error_cb"](all_down)
        raise KafkaException(transport_err)

    fake_admin.list_topics = failing_list
    try:
        src = KafkaSource(
            ["b:9092"], [TOPIC], add_config={"error_cb": user_errs.append}
        )
        with raises(RuntimeError) as exc_info:
            src.list_parts()
    finally:
        fake_admin.list_topics = orig_list

    assert f"(last broker error: {ssl_err.str()})" in str(exc_info.value)
    assert user_errs == [ssl_err, all_down]


def test_sink_appends_error_cb_and_clears_on_success(fake_producer):
    user_errs = []
    ssl_err = ConfluentKafkaError(ConfluentKafkaError._SSL)
    all_down = ConfluentKafkaError(ConfluentKafkaError._ALL_BROKERS_DOWN)
    timeout_err = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    invalid_err = ConfluentKafkaError(ConfluentKafkaError.INVALID_RECORD)

    part = KafkaSink(
        ["b:9092"], TOPIC, add_config={"error_cb": user_errs.append}
    ).build("step", 0, 1)
    (producer,) = fake_producer

    # A broker error followed by _ALL_BROKERS_DOWN reports the real cause.
    producer.config["error_cb"](ssl_err)
    producer.config["error_cb"](all_down)
    producer.delivery_error = timeout_err
    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v")])
    assert f"(last broker error: {ssl_err.str()})" in str(exc_info.value)
    assert user_errs == [ssl_err, all_down]

    # A later successful delivery clears stale broker errors so an unrelated
    # poison-record failure does not report an old transport error.
    part2 = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    producer2 = fake_producer[-1]
    producer2.config["error_cb"](ssl_err)
    part2.write_batch([KafkaSinkMessage(b"k1", b"v1")])
    producer2.delivery_error = invalid_err
    with raises(RuntimeError) as exc_info2:
        part2.write_batch([KafkaSinkMessage(b"k2", b"v2")])
    assert "last broker error" not in str(exc_info2.value)


def test_sink_write_batch_raises_without_topic(fake_producer):
    part = KafkaSink(["b:9092"], None).build("step", 0, 1)

    with raises(RuntimeError, match="No topic to produce to"):
        part.write_batch([KafkaSinkMessage(b"k", b"v")])


def test_source_message_to_sink():
    msg = KafkaSourceMessage(
        b"k",
        b"v",
        topic=TOPIC,
        headers=[("h", b"1")],
        offset=5,
        partition=2,
        timestamp=(1, 99),
    )

    assert msg.to_sink() == KafkaSinkMessage(b"k", b"v", headers=[("h", b"1")])


def _source_msg(key: Any, value: Any, offset: int = 0) -> KafkaSourceMessage:
    return KafkaSourceMessage(
        key, value, topic=TOPIC, headers=[("h", b"1")], offset=offset, partition=1
    )


class _FailOn:
    """Deserializer that fails on one input and decodes the rest."""

    def __init__(self, bad: bytes):
        self.bad = bad

    def __call__(self, data, ctx=None):
        if data == self.bad:
            msg = f"can't decode {data!r}"
            raise ValueError(msg)
        return data.decode()


def _run_deserialize(build, inp):
    oks: List[Any] = []
    errs: List[Any] = []
    flow = Dataflow("test_df")
    s = op.input("inp", flow, TestingSource(inp))
    out = build(s)
    op.output("oks", out.oks, TestingSink(oks))
    op.output("errs", out.errs, TestingSink(errs))
    run_main(flow)
    return oks, errs


def test_deserialize_key():
    good = _source_msg(b"a", b"x", offset=0)
    bad = _source_msg(b"bad", b"y", offset=1)

    oks, errs = _run_deserialize(
        lambda s: kop.deserialize_key("de", s, _FailOn(b"bad")), [good, bad]
    )

    # Everything except the key is preserved.
    assert oks == [_source_msg("a", b"x", offset=0)]
    (err,) = errs
    assert err.err.code() == ConfluentKafkaError._KEY_DESERIALIZATION
    assert "can't decode b'bad'" in err.err.str()
    assert err.msg == bad


def test_deserialize_value():
    good = _source_msg(b"a", b"x", offset=0)
    bad = _source_msg(b"b", b"bad", offset=1)

    oks, errs = _run_deserialize(
        lambda s: kop.deserialize_value("de", s, _FailOn(b"bad")), [good, bad]
    )

    assert oks == [_source_msg(b"a", "x", offset=0)]
    (err,) = errs
    assert err.err.code() == ConfluentKafkaError._VALUE_DESERIALIZATION
    assert err.msg == bad


def test_deserialize_key_and_value():
    good = _source_msg(b"a", b"x", offset=0)
    bad_key = _source_msg(b"bad", b"y", offset=1)
    bad_value = _source_msg(b"c", b"bad", offset=2)

    oks, errs = _run_deserialize(
        lambda s: kop.deserialize(
            "de",
            s,
            key_deserializer=_FailOn(b"bad"),
            val_deserializer=_FailOn(b"bad"),
        ),
        [good, bad_key, bad_value],
    )

    assert oks == [_source_msg("a", "x", offset=0)]
    # The original, undecoded message is attached to each error.
    assert [(e.err.code(), e.msg) for e in errs] == [
        (ConfluentKafkaError._KEY_DESERIALIZATION, bad_key),
        (ConfluentKafkaError._VALUE_DESERIALIZATION, bad_value),
    ]


def _run_serialize(build, inp):
    out: List[Any] = []
    flow = Dataflow("test_df")
    s = op.input("inp", flow, TestingSource(inp))
    op.output("out", build(s), TestingSink(out))
    run_main(flow)
    return out


def test_serialize_key_value_and_both_convert_source_messages():
    ser = StringSerializer()
    inp = [
        _source_msg("k", "v"),
        KafkaSinkMessage("k2", "v2", topic="other", partition=3, timestamp=7),
    ]

    assert _run_serialize(lambda s: kop.serialize_key("ser", s, ser), inp) == [
        KafkaSinkMessage(b"k", "v", headers=[("h", b"1")]),
        KafkaSinkMessage(b"k2", "v2", topic="other", partition=3, timestamp=7),
    ]
    assert _run_serialize(lambda s: kop.serialize_value("ser", s, ser), inp) == [
        KafkaSinkMessage("k", b"v", headers=[("h", b"1")]),
        KafkaSinkMessage("k2", b"v2", topic="other", partition=3, timestamp=7),
    ]
    assert _run_serialize(
        lambda s: kop.serialize("ser", s, key_serializer=ser, val_serializer=ser), inp
    ) == [
        KafkaSinkMessage(b"k", b"v", headers=[("h", b"1")]),
        KafkaSinkMessage(b"k2", b"v2", topic="other", partition=3, timestamp=7),
    ]


def test_serialize_raises_on_serializer_error():
    def fail(obj, ctx=None):
        msg = "can't encode"
        raise ValueError(msg)

    flow = Dataflow("test_df")
    s = op.input("inp", flow, TestingSource([_source_msg("k", "v")]))
    op.output("out", kop.serialize_value("ser", s, fail), TestingSink([]))

    with raises(BytewaxRuntimeError) as exc_info:
        run_main(flow)

    causes = []
    ex: Optional[BaseException] = exc_info.value
    while ex is not None:
        causes.append(ex)
        ex = ex.__cause__
    assert any(isinstance(c, ValueError) and "can't encode" in str(c) for c in causes)


def test_string_serde_round_trip():
    inp = [_source_msg("k1", "v1", offset=0), _source_msg("k2", "v2", offset=1)]
    serialized = _run_serialize(
        lambda s: kop.serialize(
            "ser",
            s,
            key_serializer=StringSerializer(),
            val_serializer=StringSerializer(),
        ),
        inp,
    )
    as_source = [
        _source_msg(m.key, m.value, offset=i) for i, m in enumerate(serialized)
    ]

    oks, errs = _run_deserialize(
        lambda s: kop.deserialize(
            "de",
            s,
            key_deserializer=StringDeserializer(),
            val_deserializer=StringDeserializer(),
        ),
        as_source,
    )

    assert oks == inp
    assert errs == []


def test_plain_avro_round_trip():
    readings = [{"sensor": "a", "value": 1.5}, {"sensor": "b", "value": -2.0}]
    ser = PlainAvroSerializer(AVRO_SCHEMA)
    de = PlainAvroDeserializer(AVRO_SCHEMA)

    encoded = [ser(r) for r in readings]

    assert all(isinstance(b, bytes) for b in encoded)
    assert [de(b) for b in encoded] == readings


def test_plain_avro_accepts_schema_object():
    # Building a real `Schema` needs `confluent_kafka.schema_registry`,
    # which needs the `schemaregistry` extra on confluent-kafka >= 2.7.
    schema_registry = importorskip(
        "confluent_kafka.schema_registry",
        reason="needs the confluent-kafka `schemaregistry` extra",
    )
    schema = schema_registry.Schema(AVRO_SCHEMA, "AVRO")
    reading = {"sensor": "a", "value": 3.0}

    encoded = PlainAvroSerializer(schema)(reading)

    assert PlainAvroDeserializer(schema)(encoded) == reading
    # No schema registry framing: same bytes as with a plain schema str.
    assert encoded == PlainAvroSerializer(AVRO_SCHEMA)(reading)


def test_plain_avro_deserializer_raises_on_none():
    with raises(ValueError, match="Can't deserialize None data"):
        PlainAvroDeserializer(AVRO_SCHEMA)(None)


def test_plain_avro_deserializer_accepts_str():
    schema = json.dumps({"type": "string"})

    # A `str` payload is UTF-8 encoded first; "\x06" is the Avro
    # length prefix for 3 chars.
    assert PlainAvroDeserializer(schema)("\x06abc") == "abc"


def test_plain_avro_deserialize_value_operator_errors():
    good = _source_msg(
        b"k", PlainAvroSerializer(AVRO_SCHEMA)({"sensor": "a", "value": 1.0})
    )
    bad = _source_msg(b"k", None, offset=1)

    oks, errs = _run_deserialize(
        lambda s: kop.deserialize_value("de", s, PlainAvroDeserializer(AVRO_SCHEMA)),
        [good, bad],
    )

    assert [m.value for m in oks] == [{"sensor": "a", "value": 1.0}]
    (err,) = errs
    assert err.err.code() == ConfluentKafkaError._VALUE_DESERIALIZATION
    assert err.msg == bad
