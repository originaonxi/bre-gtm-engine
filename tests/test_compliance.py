"""Tests for GDPR and CAN-SPAM compliance."""

import pytest
import pytest_asyncio
from compliance.gdpr import (
    generate_lia,
    handle_opt_out,
    check_retention,
    handle_sar,
    privacy_notice_footer,
)
from compliance.canspam import (
    validate_email,
    opt_out_footer,
    check_subject_deceptive,
)


class TestGDPR:
    def test_generate_lia_returns_markdown(self):
        lia = generate_lia()
        assert "BRE Group" in lia
        assert "legitimate interest" in lia.lower()
        assert "BREEAM" in lia

    def test_privacy_notice_footer_contains_required_text(self):
        footer = privacy_notice_footer()
        assert "unsubscribe" in footer.lower() or "opt out" in footer.lower()
        assert "BRE" in footer


class TestCANSPAM:
    def test_validate_email_passes_valid(self):
        result = validate_email(
            subject="BREEAM certification for your project",
            body="Hello, we'd like to discuss...",
            physical_address="BRE Group, Bucknalls Lane, Watford, WD25 9XX, UK",
        )
        assert result["valid"] is True

    def test_validate_email_fails_no_address(self):
        result = validate_email(
            subject="BREEAM certification",
            body="Hello",
            physical_address="",
        )
        assert result["valid"] is False
        assert "physical_address" in result["errors"]

    def test_opt_out_footer_contains_unsubscribe(self):
        footer = opt_out_footer("https://example.com/unsubscribe")
        assert "unsubscribe" in footer.lower()
        assert "https://example.com/unsubscribe" in footer

    def test_check_subject_not_deceptive_passes(self):
        assert check_subject_deceptive("BREEAM for your logistics project", "We noticed your permit...") is False

    def test_check_subject_deceptive_catches_re(self):
        assert check_subject_deceptive("Re: Our conversation", "First cold email...") is True

    def test_check_subject_deceptive_catches_fwd(self):
        assert check_subject_deceptive("Fwd: Important document", "Cold outreach...") is True
