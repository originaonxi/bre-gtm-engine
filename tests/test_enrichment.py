"""Tests for enrichment pipeline — merge logic, scoring."""

from __future__ import annotations

import pytest
from pipeline.enrichment import (
    calculate_enrichment_score,
    merge_enrichment_data,
)


class TestEnrichmentScore:
    def test_full_enrichment(self):
        data = {
            "contact_email": "jane@co.com",
            "contact_phone": "+44123456789",
            "contact_linkedin": "https://linkedin.com/in/jane",
            "company_size": "500-1000",
            "company_revenue_est": "\u00a350M",
            "breeam_status": "assessor",
            "additional_contacts": [{"name": "John"}],
        }
        score = calculate_enrichment_score(data)
        # email(30) + phone(10) + linkedin(15) + size(10) + revenue(10) + breeam(15) + multi(10) = 100
        assert score == 100

    def test_email_only(self):
        data = {"contact_email": "jane@co.com"}
        score = calculate_enrichment_score(data)
        assert score == 30

    def test_no_data(self):
        score = calculate_enrichment_score({})
        assert score == 0


class TestMergeLogic:
    def test_apollo_takes_priority(self):
        apollo = {"contact_email": "apollo@co.com", "contact_name": "Apollo Jane"}
        companies_house = {"contact_name": "CH Director", "contact_title": "Director"}
        result = merge_enrichment_data(apollo=apollo, companies_house=companies_house)
        assert result["contact_email"] == "apollo@co.com"
        assert result["contact_name"] == "Apollo Jane"

    def test_companies_house_fallback(self):
        apollo = {}
        companies_house = {"contact_name": "CH Director", "contact_title": "Director"}
        result = merge_enrichment_data(apollo=apollo, companies_house=companies_house)
        assert result["contact_name"] == "CH Director"

    def test_empty_merge(self):
        result = merge_enrichment_data()
        assert result["contact_email"] is None
