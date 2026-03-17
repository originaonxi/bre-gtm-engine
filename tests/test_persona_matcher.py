"""Tests for persona matching — one per persona + edge cases."""

import pytest
from pipeline.persona_matcher import match_persona, PERSONAS


class TestGreenFinanceBorrower:
    def test_matches_green_bond_signal(self):
        signal = {
            "source": "green_finance",
            "country": "UK",
            "raw_data": {"text": "Company raised a green bond for sustainable development"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 1
        assert result["confidence"] > 0.5
        assert "breeam_new" in result["product_fit"]


class TestPlanningPermissionPursuer:
    def test_matches_planning_application(self):
        signal = {
            "source": "planning",
            "country": "UK",
            "raw_data": {"text": "planning application submitted to local planning authority"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 2
        assert result["confidence"] > 0.5


class TestESGReportBuilder:
    def test_matches_esg_report(self):
        signal = {
            "source": "green_finance",
            "country": "UK",
            "raw_data": {"text": "published annual ESG report with TCFD disclosure and GRESB submission"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 3
        assert "breeam_inuse" in result["product_fit"]


class TestLEEDSwitcher:
    def test_matches_leed_certified(self):
        signal = {
            "source": "leed",
            "country": "USA",
            "raw_data": {"text": "LEED Gold certified office building"},
        }
        lead = {"leed_status": "certified"}
        result = match_persona(signal, lead=lead)
        assert result["persona_id"] == 4
        assert result["confidence"] > 0.5


class TestAssetValueMaximizer:
    def test_matches_reit(self):
        signal = {
            "source": "sec_edgar",
            "country": "USA",
            "raw_data": {"text": "REIT with commercial property portfolio seeking to refinance assets"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 5
        assert "breeam_inuse" in result["product_fit"]


class TestPublicSectorComplier:
    def test_matches_contracts_finder(self):
        signal = {
            "source": "contracts",
            "country": "UK",
            "raw_data": {"text": "NHS trust construction project requiring sustainability assessment"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 6
        assert "academy" in result["product_fit"]


class TestIndustrialESGPioneer:
    def test_matches_industrial_permit(self):
        signal = {
            "source": "permits",
            "country": "USA",
            "raw_data": {"text": "warehouse distribution centre logistics facility ESG certified"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 7
        assert "breeam_new" in result["product_fit"]


class TestEdgeCases:
    def test_low_confidence_flags_manual_review(self):
        signal = {
            "source": "linkedin",
            "country": "UK",
            "raw_data": {"text": "generic office administrator position"},
        }
        result = match_persona(signal, lead={})
        assert result["confidence"] < 0.3
        assert result["needs_review"] is True

    def test_multi_persona_returns_highest(self):
        signal = {
            "source": "green_finance",
            "country": "UK",
            "raw_data": {"text": "green bond raised, ESG report published with GRESB submission"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] in (1, 3)
        assert result["confidence"] > 0.3
        assert len(result["all_matches"]) >= 2
