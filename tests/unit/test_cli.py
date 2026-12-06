import pytest

from relay.cli import CronSpec, _cron_job, build_parser
from relay.handlers import effect_handler, get_handler, noop_handler
from relay.jobs import Job


def test_command_options() -> None:
    parser = build_parser()
    worker = parser.parse_args(
        [
            "worker",
            "--queue",
            "urgent",
            "--handler",
            "effect",
            "--concurrency",
            "3",
            "--metrics-port",
            "9200",
        ]
    )
    assert worker.command == "worker"
    assert worker.queue == "urgent"
    assert worker.handler is effect_handler
    assert worker.concurrency == 3
    assert worker.metrics_port == 9200
    api = parser.parse_args(["api", "--host", "0.0.0.0", "--port", "8080"])
    assert (api.host, api.port) == ("0.0.0.0", 8080)
    assert parser.parse_args(["reaper"]).command == "reaper"
    assert parser.parse_args(["scheduler"]).command == "scheduler"


def test_help(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        build_parser().parse_args(["--help"])
    assert exc.value.code == 0
    output = capsys.readouterr().out
    assert all(name in output for name in ("api", "worker", "reaper", "scheduler"))


def test_handler_specs() -> None:
    assert get_handler("noop") is noop_handler
    assert get_handler("effect") is effect_handler
    assert callable(get_handler("delay:10"))
    for spec in ("unknown", "delay:", "delay:-1", "delay:nan"):
        with pytest.raises(ValueError, match="invalid handler"):
            get_handler(spec)


async def test_delay_handler() -> None:
    await get_handler("delay:0")(Job())


def test_invalid_options() -> None:
    for args in (["worker", "--handler", "delay:-1"], ["worker", "--concurrency", "0"]):
        with pytest.raises(SystemExit):
            build_parser().parse_args(args)


def test_scheduler_cron_options() -> None:
    parser = build_parser()
    assert parser.parse_args(["scheduler"]).cron is None
    args = parser.parse_args(
        [
            "scheduler",
            "--cron",
            "nightly",
            "0 3 * * *",
            "report",
            "--cron",
            "tick",
            "* * * * *",
            "ping",
        ]
    )
    assert args.cron == [
        CronSpec("nightly", "0 3 * * *", "report"),
        CronSpec("tick", "* * * * *", "ping"),
    ]


def test_cron_job_factory_builds_fresh_jobs() -> None:
    make_job = _cron_job("urgent", "report")
    first, second = make_job(), make_job()
    assert first.id != second.id
    assert (first.queue, first.payload) == ("urgent", {"type": "report"})


def test_invalid_cron_options(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        build_parser().parse_args(["scheduler", "--cron", "bad", "not a cron", "report"])
    assert "invalid cron expression" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            ["scheduler", "--cron", "a", "* * * * *", "x", "--cron", "a", "0 * * * *", "y"]
        )
    assert "duplicate name" in capsys.readouterr().err
