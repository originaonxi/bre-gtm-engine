"""Tests for outreach generation — validation logic."""

from __future__ import annotations

import pytest
from pipeline.outreach_generator import (
    validate_outreach,
    select_model,
    build_system_prompt,
    build_user_prompt,
)


class TestValidation:
    def test_valid_outreach(self):
        outreach = {
            "email_subject": "BREEAM for Canary Wharf Tower 3",
            "email_touch_1": " ".join(["word"] * 99) + " call",  # 100 words, includes CTA
            "email_touch_2": " ".join(["word"] * 80),
            "email_touch_3": " ".join(["word"] * 80),
            "linkedin_connect": "a" * 250,
            "linkedin_inmail": "a" * 350,
        }
        result = validate_outreach(outreach)
        assert result["valid"] is True

    def test_subject_too_long(self):
        outreach = {
            "email_subject": "a" * 65,
            "email_touch_1": "Hello",
            "email_touch_2": "Follow up",
            "email_touch_3": "Final touch",
            "linkedin_connect": "Hi",
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False
        assert "email_subject" in result["errors"]

    def test_touch1_too_long(self):
        outreach = {
            "email_subject": "Subject",
            "email_touch_1": " ".join(["word"] * 160),  # >150 words
            "email_touch_2": "Follow up",
            "email_touch_3": "Final",
            "linkedin_connect": "Hi",
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False

    def test_linkedin_connect_too_long(self):
        outreach = {
            "email_subject": "Subject",
            "email_touch_1": "Hello",
            "email_touch_2": "Follow up",
            "email_touch_3": "Final",
            "linkedin_connect": "a" * 310,
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False

    def test_competitor_negativity_detected(self):
        outreach = {
            "email_subject": "Subject",
            "email_touch_1": "LEED is inferior to BREEAM and you should switch",
            "email_touch_2": "Follow up",
            "email_touch_3": "Final",
            "linkedin_connect": "Hi",
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False
        assert "competitor_negativity" in result["errors"]


class TestModelSelection:
    def test_tier1_gets_opus(self):
        assert select_model(tier=1) == "claude-opus-4-6"

    def test_tier2_gets_sonnet(self):
        assert select_model(tier=2) == "claude-sonnet-4-6"

    def test_tier3_gets_sonnet(self):
        assert select_model(tier=3) == "claude-sonnet-4-6"


class TestPromptBuilding:
    def test_system_prompt_contains_statistics(self):
        prompt = build_system_prompt()
        assert "600,000" in prompt
        assert "BREEAM" in prompt
        assert "3-12%" in prompt

    def test_user_prompt_includes_variables(self):
        prompt = build_user_prompt(
            persona="The Planning Permission Pursuer",
            trigger_event="filed planning application PA/2026/1234",
            company_name="Meridian Developments",
            project_name="Canary Wharf Tower 3",
            project_size="45,000 sqm",
            location="London",
            contact_name="Sarah Mitchell",
            contact_title="Head of Planning",
            pain_point="LPA requiring BREEAM as planning condition",
            bre_product_fit=["breeam_new"],
            country="UK",
        )
        assert "Meridian Developments" in prompt
        assert "PA/2026/1234" in prompt
        assert "Sarah Mitchell" in prompt
