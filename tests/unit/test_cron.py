from datetime import UTC, datetime

import pytest

from runrill import ConfigurationError, InvalidPayload, Runrill
from runrill._scheduler import Scheduler, _Cron


@pytest.mark.parametrize(
    ("expression", "start", "expected"),
    [
        ("* * * * *", "2026-12-31T23:59:59.999", "2027-01-01T00:00"),
        ("*/15 */2 * * *", "2026-12-14T00:30", "2026-12-14T00:45"),
        ("00 8 * * 0", "2026-12-13T08:00", "2026-12-20T08:00"),
        ("0 0 29 2 *", "2096-02-29T00:00", "2104-02-29T00:00"),
        ("5 3 */2 */3 *", "2026-04-30T23:59", "2026-07-01T03:05"),
        ("0 0 31 * *", "2026-01-31T00:00", "2026-03-31T00:00"),
    ],
)
def test_utc_cron(expression, start, expected):
    def ms(value):
        return round(datetime.fromisoformat(value).replace(tzinfo=UTC).timestamp() * 1000)

    assert _Cron.parse(expression).next_ms(ms(start)) == ms(expected)


@pytest.mark.parametrize(
    "rule",
    [
        "0 0 * *",
        "0 0 * * * *",
        "0 0 1 * 1",
        "1,2 * * * *",
        "0-5 * * * *",
        "*/0 * * * *",
        "*/61 * * * *",
        "60 * * * *",
        "* 24 * * *",
        "0 0 0 * *",
        "0 0 30 2 *",
        "0 0 31 4 *",
        "0 0 * 13 *",
        "0 0 * * 7",
        "0 0 * * SUN",
        "٠ 0 * * *",
        "0 0 * * *" + " " * 65,
    ],
)
def test_unsupported_cron(rule):
    with pytest.raises(ConfigurationError):
        _Cron.parse(rule)


def test_registration():
    app = Runrill()

    @app.task()
    async def daily(value: int):
        return value

    scheduler = Scheduler(app)
    for options in (
        {},
        {"interval": 0},
        {"interval": True},
        {"interval": float("inf")},
        {"interval": 1, "cron": "* * * * *"},
        {"interval": 1, "overlap": "invalid"},
    ):
        with pytest.raises(ValueError):
            scheduler.add("daily", "daily", [42], **options)
    with pytest.raises(InvalidPayload):
        scheduler.add("daily", "missing", interval=1)
    with pytest.raises(TypeError):
        scheduler.add("daily", "daily", interval=1)
    scheduler.add("daily", "daily", [42], cron="0 0 * * *")
    with pytest.raises(ConfigurationError):
        scheduler.add("daily", "daily", [42], interval=1)
