from uuid import UUID

import pytest


pytestmark = pytest.mark.all


def test_create_event(scenario_client):
    payload = {
        "name": "Test event",
        "description": "Test event description",
        "event_date": "2030-01-01T18:00:00Z",
        "capacity": 20,
        "price": "25.50",
    }

    response = scenario_client.create_event(payload)

    assert response.status_code == 201, response.text

    event = response.json()

    assert UUID(event["id"]).version == 4
    assert event["name"] == payload["name"]
    assert event["capacity"] == 20
    assert event["available_quantity"] == 20
    assert event["price"] == "25.50"

    persisted = scenario_client.get_event(
        event["id"]
    )

    assert persisted.status_code == 200
    assert persisted.json() == event


@pytest.mark.parametrize(
    "capacity,price",
    [
        (0, "20.00"),
        (-1, "20.00"),
        (20, "-1.00"),
        (20, "0.001"),
        (100, "100000000.00"),
    ],
)
def test_reject_invalid_event(
    scenario_client,
    capacity,
    price,
):
    response = scenario_client.create_event({
        "name": "Invalid event",
        "description": "Invalid event description",
        "event_date": "2030-01-01T18:00:00Z",
        "capacity": capacity,
        "price": price,
    })

    assert response.status_code == 422

    assert (
        response.json()["error"]["code"]
        == "VALIDATION_ERROR"
    )

    events = scenario_client.list_events()

    assert events.status_code == 200
    assert events.json()["items"] == []