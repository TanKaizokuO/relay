from prometheus_client import CollectorRegistry

from relay.metrics import Metrics


def test_metrics_render_values_and_isolate_queue_labels() -> None:
    metrics = Metrics()
    metrics.job_enqueued("alpha")
    metrics.job_enqueued("alpha")
    metrics.job_enqueued("beta")
    metrics.job_finished("alpha", "succeeded", 0.007)
    metrics.job_finished("alpha", "dead", None)
    metrics.job_finished("beta", "succeeded", 2.0)
    metrics.job_retried("alpha")
    metrics.job_dead("beta")
    metrics.set_depth("alpha", 3)
    metrics.set_depth("beta", 7)
    metrics.set_depth("alpha", 2)
    text = metrics.render().decode()
    assert 'relay_jobs_enqueued_total{queue="alpha"} 2.0' in text
    assert 'relay_jobs_enqueued_total{queue="beta"} 1.0' in text
    assert 'relay_jobs_finished_total{queue="alpha",status="succeeded"} 1.0' in text
    assert 'relay_jobs_finished_total{queue="alpha",status="dead"} 1.0' in text
    assert 'relay_job_retries_total{queue="alpha"} 1.0' in text
    assert 'relay_dead_letters_total{queue="beta"} 1.0' in text
    assert 'relay_queue_depth{queue="alpha"} 2.0' in text
    assert 'relay_queue_depth{queue="beta"} 7.0' in text
    assert 'relay_job_latency_seconds_bucket{le="0.005",queue="alpha"} 0.0' in text
    assert 'relay_job_latency_seconds_bucket{le="0.01",queue="alpha"} 1.0' in text
    assert 'relay_job_latency_seconds_bucket{le="30.0",queue="beta"} 1.0' in text
    assert 'relay_job_latency_seconds_count{queue="alpha"} 1.0' in text
    assert 'relay_job_latency_seconds_sum{queue="alpha"} 0.007' in text


def test_metrics_default_registries_are_independent_and_custom_registry_is_used() -> None:
    first = Metrics()
    second = Metrics()
    registry = CollectorRegistry()
    custom = Metrics(registry)
    first.job_enqueued("first")
    custom.job_enqueued("custom")
    assert b'queue="first"' not in second.render()
    assert b'queue="custom"' in custom.render()
    assert registry.get_sample_value("relay_jobs_enqueued_total", {"queue": "custom"}) == 1
