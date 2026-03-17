"""Tests for delivery queue — scheduling, timezone, suppression."""

from __future__ import annotations

import pytest
from datetime import datetime, timezone
from pipeline.delivery import (
    resolve_timezone,
    US_TIMEZONE_MAP,
    should_suppress,
    build_delivery_entries,
)


class TestTimezoneResolution:
    def test_uk_lead(self):
        assert resolve_timezone("UK", state=None) == "Europe/London"

    def test_usa_texas(self):
        assert resolve_timezone("USA", state="TX") == "America/Chicago"

    def test_usa_california(self):
        assert resolve_timezone("USA", state="CA") == "America/Los_Angeles"

    def test_usa_new_york(self):
        assert resolve_timezone("USA", state="NY") == "America/New_York"

    def test_usa_unknown_defaults_eastern(self):
        assert resolve_timezone("USA", state="XX") == "America/New_York"

    def test_usa_indiana_defaults_eastern(self):
        assert resolve_timezone("USA", state="IN") == "America/New_York"


class TestSuppression:
    @pytest.mark.asyncio
    async def test_suppressed_email_blocks(self, db_conn):
        await db_conn.execute(
            "INSERT INTO suppression_list (email, reason) VALUES ($1, $2)",
            "blocked@example.com", "opt_out",
        )
        result = await should_suppress(db_conn, "blocked@example.com", "Test Corp")
        assert result is True

    @pytest.mark.asyncio
    async def test_unsuppressed_email_passes(self, db_conn):
        result = await should_suppress(db_conn, "clean@example.com", "Test Corp")
        assert result is False


class TestBuildDeliveryEntries:
    def test_creates_email_and_linkedin_entries(self):
        outreach = {
            "id": "test-outreach-id",
            "email_subject": "Subject",
            "email_touch_1": "Hello",
            "linkedin_connect": "Hi there",
        }
        lead = {"id": "test-lead-id", "country": "UK", "tier": 1}

        entries = build_delivery_entries(outreach, lead, timezone_str="Europe/London")
        channels = [e["channel"] for e in entries]
        assert "email" in channels
        assert "linkedin_connect" in channels

    def test_priority_matches_tier(self):
        outreach = {
            "id": "test-outreach-id",
            "email_subject": "Subject",
            "email_touch_1": "Hello",
            "linkedin_connect": "Hi",
        }
        lead = {"id": "test-lead-id", "country": "UK", "tier": 2}
        entries = build_delivery_entries(outreach, lead, timezone_str="Europe/London")
        assert all(e["priority"] == 2 for e in entries)
