"""Tests for intent scoring — all 5 dimensions and two-pass logic."""

import pytest
from pipeline.scorer import (
    score_project_signal_strength,
    score_esg_mandate,
    score_competitor_awareness,
    score_decision_maker_reachability,
    score_project_scale,
    score_pre_enrichment,
    score_post_enrichment,
    compute_tier,
    load_scoring_weights,
    DEFAULT_WEIGHTS,
)


class TestProjectSignalStrength:
    def test_large_planning_application(self):
        signal = {"source": "planning", "raw_data": {"project_size_sqm": 6000}}
        assert score_project_signal_strength(signal) == 20

    def test_medium_planning_application(self):
        signal = {"source": "planning", "raw_data": {"project_size_sqm": 2000}}
        assert score_project_signal_strength(signal) == 15

    def test_large_building_permit(self):
        signal = {"source": "permits", "raw_data": {"permit_value": 6000000}}
        assert score_project_signal_strength(signal) == 18

    def test_new_company_incorporation(self):
        signal = {"source": "companies_house", "raw_data": {"sic_codes": ["41100"]}}
        assert score_project_signal_strength(signal) == 12

    def test_linkedin_job_posting(self):
        signal = {"source": "linkedin", "raw_data": {"job_title": "Sustainability Manager"}}
        assert score_project_signal_strength(signal) == 10

    def test_esg_news_mention(self):
        signal = {"source": "green_finance", "raw_data": {}}
        assert score_project_signal_strength(signal) == 5


class TestESGMandate:
    def test_green_finance_raised(self):
        raw = {"text": "company raised a green bond for property development"}
        assert score_esg_mandate(raw) == 20

    def test_net_zero_commitment(self):
        raw = {"text": "committed to net zero by 2030"}
        assert score_esg_mandate(raw) == 18

    def test_esg_report_published(self):
        raw = {"text": "published annual ESG report"}
        assert score_esg_mandate(raw) == 10

    def test_no_esg_signals(self):
        raw = {"text": "new warehouse development announced"}
        assert score_esg_mandate(raw) == 0


class TestCompetitorAwareness:
    def test_leed_certified(self):
        raw = {"text": "LEED Gold certified building"}
        assert score_competitor_awareness(raw) == 20

    def test_generic_sustainability_certification(self):
        raw = {"text": "pursuing sustainability certification for the project"}
        assert score_competitor_awareness(raw) == 15

    def test_no_competitor_mention(self):
        raw = {"text": "new office building under construction"}
        assert score_competitor_awareness(raw) == 5


class TestDecisionMakerReachability:
    def test_direct_email_found(self):
        lead = {"contact_email": "jane@company.com", "contact_title": "Sustainability Director"}
        assert score_decision_maker_reachability(lead) == 20

    def test_linkedin_found(self):
        lead = {"contact_linkedin": "https://linkedin.com/in/jane", "contact_email": None}
        assert score_decision_maker_reachability(lead) == 15

    def test_domain_only(self):
        lead = {"contact_email": None, "contact_linkedin": None, "company_domain": "company.com"}
        assert score_decision_maker_reachability(lead) == 8

    def test_no_contact(self):
        lead = {"contact_email": None, "contact_linkedin": None}
        assert score_decision_maker_reachability(lead) == 0


class TestProjectScale:
    def test_very_large_project(self):
        raw = {"project_value": 60000000}
        assert score_project_scale(raw) == 20

    def test_large_project(self):
        raw = {"project_value": 25000000}
        assert score_project_scale(raw) == 15

    def test_medium_project(self):
        raw = {"project_value": 5000000}
        assert score_project_scale(raw) == 10

    def test_small_project(self):
        raw = {"project_value": 1000000}
        assert score_project_scale(raw) == 5


class TestTwoPassScoring:
    def test_pre_enrichment_score_excludes_dimension4(self):
        signal = {
            "source": "planning",
            "raw_data": {
                "project_size_sqm": 6000,
                "text": "green bond raised for LEED certified building",
                "project_value": 60000000,
            },
        }
        score = score_pre_enrichment(signal)
        assert 0 <= score <= 80

    def test_post_enrichment_adds_dimension4(self):
        lead = {"contact_email": "jane@co.com", "contact_title": "Sustainability Director"}
        final = score_post_enrichment(pre_enrichment_score=60, lead=lead)
        assert final == 60 + 20

    def test_post_enrichment_no_contact(self):
        lead = {"contact_email": None, "contact_linkedin": None}
        final = score_post_enrichment(pre_enrichment_score=60, lead=lead)
        assert final == 60


class TestTierComputation:
    def test_tier_1(self):
        assert compute_tier(85) == 1

    def test_tier_2(self):
        assert compute_tier(70) == 2

    def test_tier_3(self):
        assert compute_tier(50) == 3

    def test_tier_4(self):
        assert compute_tier(30) == 4

    def test_tier_boundary_80(self):
        assert compute_tier(80) == 1

    def test_tier_boundary_60(self):
        assert compute_tier(60) == 2

    def test_tier_boundary_40(self):
        assert compute_tier(40) == 3


class TestWeights:
    def test_default_weights_all_one(self):
        for v in DEFAULT_WEIGHTS.values():
            assert v == 1.0
