from app.broker.retry import (
    get_attempt_number,
    route_transient_to_retry_or_dlq,
    send_to_dlq,
    send_to_retry,
)
from app.broker.topology import (
    MAX_RETRIES,
    RETRY_DELAYS_MS,
    RETRY_HEADER,
    retry_queues,
)

from tests.conftest import make_message


class FakeBroker:
    def __init__(self):
        self.published = []

    async def publish(self, body, *, exchange=None, routing_key=None, headers=None):
        self.published.append(
            {"body": body, "exchange": exchange, "routing_key": routing_key, "headers": headers}
        )


def test_backoff_delays_are_exponential_and_not_astronomical():
    # Старая формула давала [2000, 4_000_000, 8_000_000_000]; корректная — 2s/4s/8s.
    expected = [2_000, 4_000, 8_000]
    assert RETRY_DELAYS_MS == expected[:MAX_RETRIES]
    assert len(retry_queues) == MAX_RETRIES


def test_attempt_number_defaults_to_one():
    assert get_attempt_number(make_message()) == 1


def test_attempt_number_reads_retry_header():
    assert get_attempt_number(make_message({RETRY_HEADER: "2"})) == 3


async def test_send_to_retry_uses_delay_queue_headers():
    broker = FakeBroker()
    body = {"payment_id": "abc"}

    await send_to_retry(broker, body, attempt_number=2)

    call = broker.published[0]
    assert call["routing_key"] == "retry.2"
    assert call["headers"] == {RETRY_HEADER: 2}


async def test_send_to_dlq_uses_dlx():
    broker = FakeBroker()
    body = {"payment_id": "abc"}

    await send_to_dlq(broker, body, attempt_number=1)

    call = broker.published[0]
    assert call["routing_key"] == "payments.new.dlq"
    assert call["headers"] == {RETRY_HEADER: 1}


async def test_transient_route_retries_until_budget_exhausted():
    broker = FakeBroker()
    body = {"payment_id": "abc"}

    for attempt in range(1, MAX_RETRIES + 1):
        await route_transient_to_retry_or_dlq(broker, body, attempt)
    await route_transient_to_retry_or_dlq(broker, body, MAX_RETRIES + 1)

    routing_keys = [c["routing_key"] for c in broker.published]
    print(routing_keys[:MAX_RETRIES], [f"retry.{i}" for i in range(1, MAX_RETRIES + 1)] )
    assert routing_keys[:MAX_RETRIES] == [f"retry.{i}" for i in range(1, MAX_RETRIES + 1)]
    assert routing_keys[MAX_RETRIES:] == ["payments.new.dlq"]