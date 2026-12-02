"""Payment fault control and confirmed AMQP duplication."""

import asyncio
import hashlib
import json
import time

from pathlib import Path

import httpx

from shared.messaging.envelope import (
    decode_event,
    encode_event,
)

from shared.messaging.publisher import ConfirmedPublisher
from shared.messaging.routing import routing_key_for

from .guards import GuardError


PAYMENT_PORTS = {
    "A": 8000,
    "B": 8001,
    "C": 8003,
}

PAYMENT_MODES = frozenset({
    "normal",
    "slow",
    "unavailable",
})


def require(condition, message):
    if not condition:
        raise GuardError(message)


class PaymentFaultControl:
    def __init__(
        self,
        scenario,
        authorize,
        *,
        post=None,
        sleep=time.sleep,
    ):
        require(
            scenario in PAYMENT_PORTS,
            "Unsupported payment scenario",
        )

        self.authorize = authorize
        self.url = (
            f"http://127.0.0.1:{PAYMENT_PORTS[scenario]}"
            "/test/payment-fault"
        )

        self.post = post or self._post
        self.sleep = sleep

    @staticmethod
    def _post(url, **kwargs):
        with httpx.Client(
            trust_env=False,
            follow_redirects=False,
        ) as client:
            return client.post(url, **kwargs)

    def set_mode(self, mode, *, on_request=None, note=None):
        require(
            mode in PAYMENT_MODES,
            "Unsupported payment fault mode",
        )

        # O contrato define uma atribuição de modo, não uma compra.
        # Repetir somente HTTP 503, com limite explícito e nova autorização.
        for attempt in range(1, 4):
            self.authorize()
            if on_request is not None:
                on_request()
            started = time.monotonic()
            if note is not None:
                note(f"payment mode={mode} attempt={attempt} request_monotonic={started}")
            response = self.post(
                self.url,
                json={"mode": mode},
                timeout=5.0,
            )
            if note is not None:
                note(f"payment mode={mode} attempt={attempt} HTTP={response.status_code} "
                     f"response_monotonic={time.monotonic()}")
                if response.status_code == 503:
                    try:
                        error = response.json()
                    except ValueError:
                        error = None
                    if isinstance(error, dict):
                        note(f"payment HTTP 503 code={error.get('code')} reason={error.get('reason')}")
            if response.status_code != 503 or attempt == 3:
                break
            self.sleep(0.25)

        require(
            response.status_code == 200,
            f"Payment configuration returned {response.status_code}",
        )

        payload = response.json()

        require(
            isinstance(payload, dict)
            and payload.get("mode") == mode,
            "Payment mode confirmation mismatch",
        )

        return True

    def run(
        self,
        fault,
        timeline,
        *,
        sleep=time.sleep,
    ):
        modes = {
            "payment_slow": "slow",
            "payment_unavailable": "unavailable",
        }

        require(
            fault.name in modes,
            "Unsupported payment fault",
        )

        require(
            fault.duration_s is not None
            and fault.duration_s > 0,
            "Invalid payment fault duration",
        )

        mode = modes[fault.name]

        timeline.mark("intervention_start")

        requested = False
        activated = False
        original_error = None

        def mark_requested():
            nonlocal requested
            requested = True

        try:
            self.set_mode(mode, on_request=mark_requested, note=timeline.note)
            activated = True

            timeline.note(
                f"Payment mode confirmed: {mode}. "
                "This confirms configuration, not "
                "observed failure of a purchase."
            )

            timeline.mark("unavailability_confirmed")
            sleep(fault.duration_s)

        except BaseException as exc:
            original_error = exc
            raise

        finally:
            # Se houve POST, a alteração pode ter ocorrido mesmo sem resposta.
            # Uma falha anterior ao POST não exige restauração.
            if requested:
                timeline.mark("restore_start")
                try:
                    self.set_mode("normal", note=timeline.note)
                    if activated:
                        timeline.mark("ready_effective")
                    else:
                        timeline.note("Modo normal confirmado sem ativação comprovada.")
                except BaseException as exc:
                    timeline.note(f"Falha de restauração: {type(exc).__name__}: {exc}")
                    if original_error is None:
                        raise


def validate_duplicate_candidate(row):
    """Only accept an original, already published outbox event."""

    require(
        row.get("published_at") is not None,
        "Outbox event has not been published",
    )

    payload = row.get("payload")

    if isinstance(payload, dict):
        payload = json.dumps(
            payload,
            separators=(",", ":"),
        )

    if isinstance(payload, str):
        payload = payload.encode("utf-8")

    require(
        isinstance(payload, bytes),
        "Invalid original event payload",
    )

    event = decode_event(payload)

    require(
        str(event.message_id) == str(row.get("message_id")),
        "Original message ID mismatch",
    )

    require(
        str(event.aggregate_id)
        == str(row.get("aggregate_id")),
        "Original aggregate ID mismatch",
    )

    require(
        routing_key_for(event) == row.get("routing_key"),
        "Original routing key mismatch",
    )

    return event


class AmqpDuplicateControl:
    """Republish an original event without creating a new business event."""

    def __init__(
        self,
        authorize,
        select_candidates,
        channel_factory,
        evidence_path,
        *,
        expected_count,
        publisher_factory=ConfirmedPublisher,
        authorize_connected=None,
        clock=time.monotonic,
    ):
        require(
            type(expected_count) is int
            and expected_count > 0,
            "AMQP duplicate count must be explicit",
        )

        self.authorize = authorize
        self.select_candidates = select_candidates
        self.authorize_connected = (
            authorize_connected
            if authorize_connected is not None
            else authorize
        )
        self.channel_factory = channel_factory

        self.path = Path(evidence_path)

        self.expected_count = expected_count
        self.publisher_factory = publisher_factory
        self.clock = clock

    async def publish_duplicates(self):
        # As sondas síncronas podem abrir um loop próprio para o Redis.
        # Executá-las fora do loop de publicação evita asyncio.run aninhado.
        await asyncio.to_thread(self.authorize)

        candidates = await asyncio.to_thread(
            lambda: list(self.select_candidates(self.expected_count))
        )

        require(
            len(candidates) == self.expected_count,
            "Insufficient published outbox candidates",
        )

        validated = []
        ids = set()

        for row in candidates:
            event = validate_duplicate_candidate(row)

            require(
                event.message_id not in ids,
                "Duplicate candidate selection",
            )

            ids.add(event.message_id)

            service = row.get("service")

            require(
                service in ("reservation", "payment"),
                "Invalid original publisher service",
            )

            validated.append((service, event))

        with self.path.open(
            "x", encoding="utf-8"
        ) as stream:

            async with self.channel_factory() as channel:

                for service, event in validated:
                    await asyncio.to_thread(self.authorize_connected)

                    record = {
                        "message_id": str(event.message_id),
                        "aggregate_id": str(event.aggregate_id),
                        "correlation_id": event.correlation_id,
                        "event_type": event.event_type,
                        "routing_key": routing_key_for(event),
                        "service": service,
                        "envelope_sha256": hashlib.sha256(
                            encode_event(event)
                        ).hexdigest(),
                        "started_monotonic": self.clock(),
                        "confirmed": False,
                        "error": None,
                    }

                    try:
                        # O papel SQL não é o nome do serviço de mensageria.
                        publisher = self.publisher_factory(
                            channel,
                            service_name=f"{service}-service",
                        )
                        await publisher.publish_event(event)
                        record["confirmed"] = True

                    except BaseException as exc:
                        record["error"] = (
                            f"{type(exc).__name__}: {exc}"
                        )
                        raise

                    finally:
                        record["ended_monotonic"] = (
                            self.clock()
                        )

                        stream.write(
                            json.dumps(record) + "\n"
                        )

                        stream.flush()

        await asyncio.to_thread(self.authorize)

        return len(validated)

    def run(self, fault, timeline):
        require(
            fault.name == "amqp_duplicate",
            "Unsupported AMQP fault",
        )

        timeline.mark("intervention_start")

        confirmed = asyncio.run(
            self.publish_duplicates()
        )

        timeline.note(
            f"Confirmed duplicate publications: {confirmed}. "
            "Intervention mode: point batch. "
            "The nominal profile duration does not "
            "represent a dependency outage."
        )

        timeline.mark("ready_effective")


class CommercialFaultControl:
    def __init__(self, payment, amqp=None):
        self.payment = payment
        self.amqp = amqp

    def __call__(self, fault, timeline):
        if fault.name in (
            "payment_slow",
            "payment_unavailable",
        ):
            self.payment.run(fault, timeline)
            return

        if fault.name == "amqp_duplicate":
            require(
                self.amqp is not None,
                "AMQP duplication not configured",
            )

            self.amqp.run(fault, timeline)
            return

        raise GuardError(
            f"Unsupported commercial fault: {fault.name}"
        )
