"""Event timestamps can be Kubernetes ISO strings or datetimes from the server."""

from datetime import datetime, timedelta, timezone

import pytest


@pytest.fixture(scope="module")
def analysis():
    # src.helpers imports all integrations. Keep those out of test collection.
    from src.helpers import event_analysis

    return event_analysis


@pytest.mark.parametrize(
    "text",
    [
        "2025-01-15T10:30:00Z",
        "2025-01-15T10:30:00",
        "2025-01-15 10:30:00",
        "2025-01-15T16:00:00+05:30",
        "2025-01-15 06:30:00-04:00",
    ],
)
def test_extract_timestamp_returns_the_same_utc_instant(analysis, text):
    timestamp = analysis.extract_timestamp_from_string(f"[{text}] Normal: Started")
    assert timestamp.tzinfo == timezone.utc
    assert timestamp == datetime(2025, 1, 15, 10, 30, tzinfo=timezone.utc)


def test_missing_timestamp_falls_back_to_aware_utc(analysis):
    assert analysis.extract_timestamp_from_string("Normal: Started").tzinfo == timezone.utc
    result = analysis.ProgressiveEventAnalyzer([{"severity": "HIGH"}]).get_overview()
    assert result["recent_high_impact"][0]["timestamp"].endswith("+00:00")


def test_time_range_compares_aware_timestamps_with_an_aware_cutoff(analysis):
    now = datetime.now(timezone.utc)
    events = [{"timestamp": now}, {"timestamp": now - timedelta(hours=2)}]
    result = analysis.ProgressiveEventAnalyzer(events).get_detailed_analysis({"time_range": 1})
    assert result["total_analyzed"] == 1


def test_time_range_and_trends_use_elapsed_time_across_offsets(analysis):
    now = datetime.now(timezone.utc)
    recent = now - timedelta(minutes=30)
    stale = now - timedelta(hours=2)
    events = [
        {"timestamp": stale.astimezone(timezone(timedelta(hours=8)))},
        {"timestamp": recent.replace(tzinfo=None), "severity": "HIGH"},
        {"timestamp": recent.astimezone(timezone(timedelta(hours=-5)))},
    ]
    analyzer = analysis.ProgressiveEventAnalyzer(events)
    assert analyzer.get_detailed_analysis({"time_range": 1})["total_analyzed"] == 2
    indicators = analysis.MLPatternDetector(events)._generate_predictive_indicators()
    assert indicators["escalation_risk"] == "HIGH"
    assert events[1]["timestamp"].tzinfo is None


def test_timeline_orders_mixed_inputs_and_measures_the_span_in_utc(analysis):
    later = {"timestamp": datetime(2025, 1, 15, 10, 30), "severity": "HIGH"}
    earlier = {"timestamp": "2025-01-15T12:00:00+02:00", "severity": "HIGH"}
    analyzer = analysis.ProgressiveEventAnalyzer([later, earlier])
    assert analyzer.timeline_sorted == [earlier, later]
    assert analyzer.get_overview()["quick_patterns"]["time_span"] == "0:30:00"
    details = analyzer.get_detailed_analysis()
    assert details["temporal_analysis"]["time_span"] == "0:30:00"


def test_correlation_keeps_the_seed_id_and_uses_elapsed_minutes_for_cascades(analysis):
    seed = {
        "timestamp": "2025-01-15T12:00:00+02:00",
        "severity": "CRITICAL",
        "category": "NETWORK",
    }
    events = [
        {"timestamp": datetime(2025, 1, 15, 10, minute), "category": "NETWORK"}
        for minute in (5, 15, 30, 31)
    ]
    analyzer = analysis.ProgressiveEventAnalyzer([seed, *events])
    result = analyzer.get_correlation_analysis(seed["timestamp"])
    related = result["event_correlations"][0]["related_events"]
    assert [event["time_difference_seconds"] for event in related] == [300]
    assert result["failure_cascades"][0]["cascade_events"] == 3
