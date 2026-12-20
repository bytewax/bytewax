"""Connectors for [Kafka](https://kafka.apache.org).

Importing this module requires the
[`confluent-kafka`](https://github.com/confluentinc/confluent-kafka-python)
package to be installed.

The input source returns a stream of
{py:obj}`~bytewax.connectors.kafka.KafkaSourceMessage`. See the
docstring for its use.

You can use {py:obj}`~bytewax.connectors.kafka.KafkaSource` and
{py:obj}`~bytewax.connectors.kafka.KafkaSink` directly:

```{testcode}
from bytewax.connectors.kafka import KafkaSource, KafkaSink, KafkaSinkMessage
from bytewax import operators as op
from bytewax.dataflow import Dataflow

brokers = ["localhost:19092"]
flow = Dataflow("example")
kinp = op.input("kafka-in", flow, KafkaSource(brokers, ["in-topic"]))
processed = op.map("map", kinp, lambda x: KafkaSinkMessage(x.key, x.value))
op.output("kafka-out", processed, KafkaSink(brokers, "out-topic"))
```

Or the custom operators:

```{testcode}
from bytewax.connectors.kafka import operators as kop, KafkaSinkMessage
from bytewax import operators as op
from bytewax.dataflow import Dataflow

brokers = ["localhost:19092"]
flow = Dataflow("example")
kinp = kop.input("kafka-in", flow, brokers=brokers, topics=["in-topic"])
errs = op.inspect("errors", kinp.errs).then(op.raises, "crash-on-err")
processed = op.map("map", kinp.oks, lambda x: KafkaSinkMessage(x.key, x.value))
kop.output("kafka-out", processed, brokers=brokers, topic="out-topic")
```

"""

import json
import logging
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    Iterable,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka import KafkaError as ConfluentKafkaError
from confluent_kafka.admin import AdminClient
from prometheus_client import Gauge

from bytewax.inputs import FixedPartitionedSource, StatefulSourcePartition
from bytewax.outputs import DynamicSink, StatelessSinkPartition

_logger = logging.getLogger(__name__)

K = TypeVar("K")
"""Type of key in Kafka message."""

V = TypeVar("V")
"""Type of value in a Kafka message."""

K_co = TypeVar("K_co", covariant=True)
"""Type of key in Kafka message."""

V_co = TypeVar("V_co", covariant=True)
"""Type of value in a Kafka message."""

K2 = TypeVar("K2")
"""Type of key in a modified Kafka message."""

V2 = TypeVar("V2")
"""Type of value in a modified Kafka message."""

# Set up metrics for Kafka
#
# This is a global var, since the Prometheus REGISTRY
# is also global.
BYTEWAX_CONSUMER_LAG_GAUGE = Gauge(
    "bytewax_kafka_consumer_lag",
    "Difference between last offset on the broker and the currently consumed offset.",
    ["step_id", "topic", "partition"],
)


@dataclass(frozen=True)
class KafkaSourceMessage(Generic[K, V]):
    """Message read from Kafka."""

    key: K
    value: V

    topic: Optional[str] = field(default=None)
    headers: List[Tuple[str, bytes]] = field(default_factory=list)
    latency: Optional[float] = field(default=None)
    offset: Optional[int] = field(default=None)
    partition: Optional[int] = field(default=None)
    timestamp: Optional[Tuple[int, int]] = field(default=None)

    def to_sink(self) -> "KafkaSinkMessage[K, V]":
        """Convert a source message to be used with a sink.

        Only {py:obj}`key`, {py:obj}`value` and {py:obj}`timestamp`
        are used.

        """
        return KafkaSinkMessage(key=self.key, value=self.value, headers=self.headers)

    def _with_key(self, key: K2) -> "KafkaSourceMessage[K2, V]":
        """Returns a new instance with the specified key."""
        # Can't use `dataclasses.replace` directly since it requires
        # the fields you change to be the same type.
        return KafkaSourceMessage(
            key=key,
            value=self.value,
            topic=self.topic,
            headers=self.headers,
            latency=self.latency,
            offset=self.offset,
            partition=self.partition,
            timestamp=self.timestamp,
        )

    def _with_value(self, value: V2) -> "KafkaSourceMessage[K, V2]":
        """Returns a new instance with the specified value."""
        return KafkaSourceMessage(
            key=self.key,
            value=value,
            topic=self.topic,
            headers=self.headers,
            latency=self.latency,
            offset=self.offset,
            partition=self.partition,
            timestamp=self.timestamp,
        )

    def _with_key_and_value(self, key: K2, value: V2) -> "KafkaSourceMessage[K2, V2]":
        """Returns a new instance with the specified key and value."""
        return KafkaSourceMessage(
            key=key,
            value=value,
            topic=self.topic,
            headers=self.headers,
            latency=self.latency,
            offset=self.offset,
            partition=self.partition,
            timestamp=self.timestamp,
        )


@dataclass(frozen=True)
class KafkaError(Generic[K, V]):
    """Error from a {py:obj}`KafkaSource`."""

    err: ConfluentKafkaError
    """Underlying error from the consumer."""

    msg: KafkaSourceMessage[K, V]
    """Message attached to that error."""


_LIST_TOPICS_TIMEOUT_S = 30.0
"""How long to wait for topic metadata when listing partitions."""


def _wrap_error_cb(config: Dict[str, Any]) -> List[ConfluentKafkaError]:
    last_err: List[ConfluentKafkaError] = []
    user_error_cb: Optional[Callable[[ConfluentKafkaError], None]] = None
    if "error_cb" in config:
        user_error_cb = config["error_cb"]
        if not callable(user_error_cb):
            msg = f"`error_cb` in `add_config` must be callable; got {user_error_cb!r}"
            raise TypeError(msg)

    def _on_error(err: ConfluentKafkaError) -> None:
        if err.code() != ConfluentKafkaError._ALL_BROKERS_DOWN:
            last_err[:] = [err]
        if user_error_cb is not None:
            user_error_cb(err)

    config["error_cb"] = _on_error
    return last_err


def _list_parts(
    client: AdminClient,
    brokers: str,
    topics: Iterable[str],
    last_broker_err: Optional[List[ConfluentKafkaError]] = None,
) -> Iterable[str]:
    for topic in topics:
        # List topics one-by-one so if auto-create is turned on,
        # we respect that.
        try:
            cluster_metadata = client.list_topics(topic, timeout=_LIST_TOPICS_TIMEOUT_S)
        except KafkaException as ex:
            # E.g. `_TRANSPORT` when no broker could be reached
            # before the timeout.
            err = ex.args[0] if ex.args else None
            reason = err.str() if isinstance(err, ConfluentKafkaError) else str(ex)
            detail = (
                f" (last broker error: {last_broker_err[0].str()})"
                if last_broker_err
                else ""
            )
            msg = (
                f"could not fetch metadata for Kafka topic {topic!r} "
                f"from brokers {brokers!r} within "
                f"{_LIST_TOPICS_TIMEOUT_S:g} seconds: {reason}{detail}"
            )
            raise RuntimeError(msg) from ex
        assert cluster_metadata.topics is not None
        topic_metadata = cluster_metadata.topics.get(topic)
        # A missing topic is normally still listed, with its `error`
        # set (handled below); this only guards against a response
        # that leaves it out entirely.
        if topic_metadata is None:
            msg = f"Kafka topic {topic!r} was not found"
            raise RuntimeError(msg)
        if topic_metadata.error is not None:
            msg = (
                f"error listing partitions for Kafka topic {topic!r}: "
                f"{topic_metadata.error.str()}"
            )
            raise RuntimeError(msg)
        assert topic_metadata.partitions is not None
        if not topic_metadata.partitions:
            msg = f"no partitions listed for Kafka topic {topic!r}"
            raise RuntimeError(msg)
        part_idxs = topic_metadata.partitions.keys()
        for i in part_idxs:
            yield f"{i}-{topic}"


class _KafkaSourcePartition(
    StatefulSourcePartition[
        Union[
            KafkaSourceMessage[Optional[bytes], Optional[bytes]],
            KafkaError[Optional[bytes], Optional[bytes]],
        ],
        Optional[int],
    ]
):
    def __init__(
        self,
        step_id: str,
        config: dict,
        topic: str,
        part_idx: int,
        starting_offset: int,
        resume_state: Optional[int],
        batch_size: int,
        raise_on_errors: bool,
    ):
        self._offset = starting_offset if resume_state is None else resume_state
        # Collect metrics from Kafka every 1s
        config.update({"stats_cb": self._process_stats})
        consumer = Consumer(config)
        # Assign does not activate consumer grouping.
        consumer.assign([TopicPartition(topic, part_idx, self._offset)])
        self._consumer = consumer
        self._topic = topic
        self._part_idx = part_idx
        self._batch_size = batch_size
        self._eof = False
        self._raise_on_errors = raise_on_errors
        # Labels to use when recording metrics
        self._metrics_labels = {
            "step_id": step_id,
            "topic": topic,
            "partition": part_idx,
        }

    def _process_stats(self, json_stats: str):
        """Process stats collected by librdkafka.

        This function is called by librdkafka based on the
        `statistics.interval.ms` config setting.

        For more information about the `json_stats` payload, see
        https://github.com/confluentinc/librdkafka/blob/master/STATISTICS.md
        """
        partition_stats = json.loads(json_stats)["topics"][self._topic]["partitions"][
            str(self._part_idx)
        ]
        # The lag value here would be calculated incorrectly when using values
        # like OFFSET_STORED, or OFFSET_BEGINNING
        if self._offset > 0:
            BYTEWAX_CONSUMER_LAG_GAUGE.labels(**self._metrics_labels).set(
                partition_stats["ls_offset"] - self._offset
            )

    def next_batch(
        self,
    ) -> List[
        Union[
            KafkaSourceMessage[Optional[bytes], Optional[bytes]],
            KafkaError[Optional[bytes], Optional[bytes]],
        ]
    ]:
        if self._eof:
            raise StopIteration()

        msgs = self._consumer.consume(self._batch_size, 0.001)

        batch: List[
            Union[
                KafkaSourceMessage[Optional[bytes], Optional[bytes]],
                KafkaError[Optional[bytes], Optional[bytes]],
            ]
        ] = []
        last_offset = None
        for msg in msgs:
            error = msg.error()
            if error is not None:
                if error.code() == ConfluentKafkaError._PARTITION_EOF:
                    # Set self._eof to True and only raise StopIteration
                    # at the next cycle, so that we can emit messages in
                    # this batch
                    self._eof = True
                    error = None
                    break
                elif self._raise_on_errors:
                    # Discard all the messages in this batch too
                    err_msg = (
                        f"error consuming from Kafka topic {self._topic!r}: {error}"
                    )
                    raise RuntimeError(err_msg)

            headers = msg.headers()
            if headers is None:
                headers = []
            kafka_msg = KafkaSourceMessage(
                key=msg.key(),
                value=msg.value(),
                topic=msg.topic(),
                headers=headers,
                latency=msg.latency(),
                offset=msg.offset(),
                partition=msg.partition(),
                timestamp=msg.timestamp(),
            )
            if error is None:
                batch.append(kafka_msg)
            else:
                batch.append(KafkaError(error, kafka_msg))
            last_offset = msg.offset()

        # Resume reading from the next message, not this one.
        if last_offset is not None:
            self._offset = last_offset + 1
        return batch

    def snapshot(self) -> Optional[int]:
        return self._offset

    def close(self) -> None:
        self._consumer.close()


class KafkaSource(
    FixedPartitionedSource[
        Union[
            KafkaSourceMessage[Optional[bytes], Optional[bytes]],
            KafkaError[Optional[bytes], Optional[bytes]],
        ],
        Optional[int],
    ]
):
    """Use a set of Kafka topics as an input source.

    Partitions are the unit of parallelism.
    Can support exactly-once processing.

    Messages are emitted into the dataflow as
    {py:obj}`KafkaSourceMessage` objects with both keys and values as
    optional bytes.

    """

    def __init__(
        self,
        brokers: Iterable[str],
        topics: Iterable[str],
        tail: bool = True,
        starting_offset: int = OFFSET_BEGINNING,
        add_config: Optional[Dict[str, str]] = None,
        batch_size: int = 1000,
        raise_on_errors: bool = True,
    ):
        """Init.

        :arg brokers: List of `host:port` strings of Kafka brokers.

        :arg topics: List of topics to consume from.

        :arg tail: Whether to wait for new data on this topic when the end
            is initially reached.

        :arg starting_offset: Can be either
            `confluent_kafka.OFFSET_BEGINNING` or
            `confluent_kafka.OFFSET_END`. Defaults to beginning of
            topic.

        :arg add_config: Any additional configuration properties. See
            [the `rdkafka`
            documentation](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
            for options.

        :arg batch_size: How many messages to consume at most at each
            poll. This is 1000 by default. The default setting is a
            suitable starting point for higher throughput dataflows,
            but can be tuned lower to potentially decrease individual
            message processing latency.

        :arg raise_on_errors: If set to False, errors won't stop the
            dataflow, and will be emitted into the dataflow.

        """
        if isinstance(brokers, str):
            msg = "brokers must be an iterable and not a string"
            raise TypeError(msg)
        self._brokers = brokers
        if isinstance(topics, str):
            msg = "topics must be an iterable and not a string"
            raise TypeError(msg)
        self._topics = topics
        self._tail = tail
        self._starting_offset = starting_offset
        self._add_config = {} if add_config is None else add_config
        self._batch_size = batch_size
        self._raise_on_errors = raise_on_errors

    def list_parts(self) -> List[str]:
        """Each Kafka partition is an input partition."""
        config: Dict[str, Any] = {
            "bootstrap.servers": ",".join(self._brokers),
        }
        config.update(self._add_config)
        last_err = _wrap_error_cb(config)
        client = AdminClient(config)
        # Workaround for https://github.com/confluentinc/librdkafka/issues/3753#issuecomment-1058272987
        # to start any configured auth callbacks.
        client.poll(0)

        return list(
            _list_parts(client, config["bootstrap.servers"], self._topics, last_err)
        )

    def build_part(
        self, step_id: str, for_part: str, resume_state: Optional[int]
    ) -> _KafkaSourcePartition:
        """See ABC docstring."""
        idx, topic = for_part.split("-", 1)
        part_idx = int(idx)
        # TODO: Warn and then return None. This might be an indication
        # of dataflow continuation with a new topic (to enable
        # re-partitioning), which is fine.
        assert topic in self._topics, "Can't resume from different set of Kafka topics"

        config = {
            # We'll manage our own "consumer group" via the recovery
            # system.
            "group.id": "BYTEWAX_IGNORED",
            "enable.auto.commit": "false",
            "bootstrap.servers": ",".join(self._brokers),
            "enable.partition.eof": str(not self._tail),
            "statistics.interval.ms": 1000,
        }
        config.update(self._add_config)
        return _KafkaSourcePartition(
            step_id,
            config,
            topic,
            part_idx,
            self._starting_offset,
            resume_state,
            self._batch_size,
            self._raise_on_errors,
        )


@dataclass(frozen=True)
class KafkaSinkMessage(Generic[K_co, V_co]):
    """Message to be written to Kafka."""

    key: K_co
    value: V_co

    topic: Optional[str] = None
    headers: List[Tuple[str, bytes]] = field(default_factory=list)
    partition: Optional[int] = None
    timestamp: int = 0

    def _with_key(self, key: K2) -> "KafkaSinkMessage[K2, V_co]":
        """Returns a new instance with the specified key."""
        # Can't use `dataclasses.replace` directly since it requires
        # the fields you change to be the same type.
        return KafkaSinkMessage(
            key=key,
            value=self.value,
            topic=self.topic,
            headers=self.headers,
            partition=self.partition,
            timestamp=self.timestamp,
        )

    def _with_value(self, value: V2) -> "KafkaSinkMessage[K_co, V2]":
        """Returns a new instance with the specified value."""
        return KafkaSinkMessage(
            key=self.key,
            value=value,
            topic=self.topic,
            headers=self.headers,
            partition=self.partition,
            timestamp=self.timestamp,
        )

    def _with_key_and_value(self, key: K2, value: V2) -> "KafkaSinkMessage[K2, V2]":
        """Returns a new instance with the specified key and value."""
        return KafkaSinkMessage(
            key=key,
            value=value,
            topic=self.topic,
            headers=self.headers,
            partition=self.partition,
            timestamp=self.timestamp,
        )


_WAIT_S = 1.0
"""`poll`/`flush` timeout while waiting; a failed delivery is checked after each."""

_CLOSE_FLUSH_S = 5.0
"""`flush` timeout in `close` after a failure (a slow `on_delivery` can exceed it)."""


class _KafkaSinkPartition(
    StatelessSinkPartition[KafkaSinkMessage[Optional[bytes], Optional[bytes]]]
):
    def __init__(
        self,
        producer: Producer,
        topic: Optional[str],
        user_on_delivery: Optional[
            Callable[[Optional[ConfluentKafkaError], Any], None]
        ] = None,
        last_broker_err: Optional[List[ConfluentKafkaError]] = None,
    ) -> None:
        self._producer = producer
        self._topic = topic
        # An `on_delivery` from `add_config`; ours replaces it per
        # message, so call it from ours.
        self._user_on_delivery = user_on_delivery
        self._last_broker_err = last_broker_err
        self._delivery_err: Optional[Tuple[str, ConfluentKafkaError]] = None
        self._delivery_err_count = 0
        self._failed = False
        self._closing = False
        self._close_err: Optional[BaseException] = None

    def _on_delivery(self, err: Optional[ConfluentKafkaError], msg) -> None:
        # Called from `poll` and `flush` once librdkafka is done with a
        # message: delivered, or failed (`message.timeout.ms` or the
        # retries ran out, a broker rejected it, or it was purged).
        # Keep the first failure.
        if self._user_on_delivery is not None:
            try:
                self._user_on_delivery(err, msg)
            except BaseException as ex:
                if not self._closing:
                    raise
                # In `close`, keep serving the other reports: each
                # queued message holds a reference to this partition,
                # and through it to the producer, until its report is
                # served. `close` logs the first error.
                if self._close_err is None:
                    self._close_err = ex
        if err is not None:
            self._delivery_err_count += 1
            if self._delivery_err is None:
                self._delivery_err = (msg.topic(), err)
        elif self._last_broker_err:
            self._last_broker_err.clear()

    def _raise_on_delivery_err(self) -> None:
        if self._delivery_err is not None:
            topic, err = self._delivery_err
            count = self._delivery_err_count
            self._delivery_err = None
            self._delivery_err_count = 0
            suffix = f" ({count} messages failed)" if count > 1 else ""
            detail = (
                f" (last broker error: {self._last_broker_err[0].str()})"
                if self._last_broker_err
                else ""
            )
            msg = (
                f"failed to deliver a message to Kafka topic {topic!r}: "
                f"{err.name()}: {err.str()}{suffix}{detail}"
            )
            raise RuntimeError(msg) from KafkaException(err)

    def _produce(
        self, msg: KafkaSinkMessage[Optional[bytes], Optional[bytes]], topic: str
    ) -> None:
        while True:
            try:
                self._producer.produce(
                    value=msg.value,
                    key=msg.key,
                    headers=msg.headers,
                    topic=topic,
                    timestamp=msg.timestamp,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError as ex:
                if len(self._producer) == 0:
                    # Messages stay counted until `poll`/`flush` serves
                    # their delivery reports, so with nothing queued
                    # waiting can't make room: this message alone is
                    # bigger than the queue.
                    err = (
                        f"message for Kafka topic {topic!r} is larger than the "
                        "producer's local queue (`queue.buffering.max.kbytes`)"
                    )
                    raise RuntimeError(err) from ex
                # librdkafka's local queue is full. Wait for it to
                # drain instead of failing the batch; stop if a
                # queued message has failed meanwhile.
                self._producer.poll(_WAIT_S)
                self._raise_on_delivery_err()
            except KafkaException as ex:
                # Raised before queueing, e.g. a message bigger than
                # `message.max.bytes`.
                kerr = ex.args[0] if ex.args else None
                reason = (
                    kerr.str() if isinstance(kerr, ConfluentKafkaError) else str(ex)
                )
                err = f"failed to produce a message to Kafka topic {topic!r}: {reason}"
                raise RuntimeError(err) from ex

    def write_batch(
        self, items: List[KafkaSinkMessage[Optional[bytes], Optional[bytes]]]
    ) -> None:
        try:
            for msg in items:
                topic = self._topic if msg.topic is None else msg.topic
                if topic is None:
                    err = f"No topic to produce to for {msg}"
                    raise RuntimeError(err)

                self._produce(msg, topic)
                self._producer.poll(0)
                self._raise_on_delivery_err()
            # Every item must be delivered before returning so the
            # epoch isn't committed with lost output; a failure fails
            # the dataflow and, with recovery, resuming re-sends it.
            # With `acks=0` brokers don't confirm writes, so a lost
            # message is reported as delivered. Wait in steps, so a
            # failure already reported doesn't wait for the other
            # messages.
            while self._producer.flush(_WAIT_S) > 0:
                self._raise_on_delivery_err()
            self._raise_on_delivery_err()
        except BaseException:
            # Whatever failed (including an `on_delivery` from
            # `add_config`), `close` must drop the messages still
            # queued instead of waiting for them to be delivered.
            self._failed = True
            raise

    def close(self) -> None:
        # Log errors instead of raising them, including a
        # `KeyboardInterrupt` or `SystemExit` from an `on_delivery`:
        # `close` also runs while unwinding from a failed
        # `write_batch`, where a second exception aborts the process.
        # A `write_batch` that returned has already flushed and raised
        # on failures.
        self._closing = True
        try:
            if self._failed:
                # The dataflow is failing and, with recovery, resuming
                # re-sends anything still queued, so don't wait up to
                # `message.timeout.ms` for it. `purge` doesn't wait
                # either; `flush` with a timeout serves the purged
                # messages' delivery reports.
                queued = len(self._producer)
                self._producer.purge()
                remaining = self._producer.flush(_CLOSE_FLUSH_S)
                if queued or remaining:
                    _logger.warning(
                        "purged %d queued Kafka messages on close (%d still pending)",
                        queued,
                        remaining,
                    )
            else:
                self._producer.flush()
                if self._delivery_err is not None:
                    topic, err = self._delivery_err
                    _logger.error(
                        "Kafka delivery failed during close for topic %r: %s: %s",
                        topic,
                        err.name(),
                        err.str(),
                    )
        except BaseException as ex:
            if self._close_err is None:
                self._close_err = ex
        if self._close_err is not None:
            _logger.error(
                "error closing Kafka producer: %r",
                self._close_err,
                exc_info=self._close_err,
            )


class KafkaSink(DynamicSink[KafkaSinkMessage[Optional[bytes], Optional[bytes]]]):
    """Use a single Kafka topic as an output sink.

    Items consumed from the dataflow must be
    {py:obj}`KafkaSinkMessage` with both keys and values as optional
    bytes.

    Workers are the unit of parallelism.

    Can support at-least-once processing, but only when the dataflow
    runs with recovery (see {py:obj}`~bytewax.recovery.RecoveryConfig`)
    and brokers acknowledge writes (the default; not `acks=0`).
    Messages from the resume epoch may be duplicated right after
    resume. Without recovery, messages can be lost or repeated.

    Each batch is fully delivered before the sink moves on. If a
    message isn't delivered (e.g. librdkafka gives up after
    `message.timeout.ms`), the dataflow fails with a `RuntimeError`;
    with recovery, resuming re-sends it. If the producer's local queue
    fills up, writing waits for it to drain; a single message larger
    than the whole queue fails once nothing else is queued.

    """

    def __init__(
        self,
        brokers: Iterable[str],
        # Optional with no defaults, so you have to explicitly pass
        # `topic=None` if you want to use the topic from the messages
        topic: Optional[str],
        add_config: Optional[Dict[str, str]] = None,
    ):
        """Init.

        :arg brokers: List of `host:port` strings of Kafka brokers.

        :arg topic: Topic to produce to. If it's `None`, the topic to
            produce to will be read in each
            {py:obj}`~bytewax.connectors.kafka.KafkaSinkMessage`.

        :arg add_config: Any additional configuration properties. See
            [the `rdkafka`
            documentation](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
            for options.

        """
        self._brokers = brokers
        self._topic = topic
        self._add_config = {} if add_config is None else add_config

    def build(
        self, _step_id: str, worker_index: int, worker_count: int
    ) -> _KafkaSinkPartition:
        """See ABC docstring."""
        config: Dict[str, Any] = {
            "bootstrap.servers": ",".join(self._brokers),
        }
        config.update(self._add_config)
        user_on_delivery = None
        if "on_delivery" in config:
            user_on_delivery = config.pop("on_delivery")
            if not callable(user_on_delivery):
                msg = (
                    "`on_delivery` in `add_config` must be callable; "
                    f"got {user_on_delivery!r}"
                )
                raise TypeError(msg)
        last_err = _wrap_error_cb(config)
        producer = Producer(config)

        return _KafkaSinkPartition(
            producer, self._topic, user_on_delivery, last_broker_err=last_err
        )
