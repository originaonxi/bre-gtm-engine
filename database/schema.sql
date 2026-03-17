-- BRE GTM Engine Database Schema

CREATE TYPE country_enum AS ENUM ('UK', 'USA');
CREATE TYPE signal_source_enum AS ENUM (
    'planning', 'companies_house', 'contracts', 'green_finance', 'linkedin',
    'permits', 'sec_edgar', 'leed'
);
CREATE TYPE breeam_status_enum AS ENUM ('assessor', 'registered', 'certified', 'none');
CREATE TYPE leed_status_enum AS ENUM ('registered', 'certified', 'none');
CREATE TYPE delivery_channel_enum AS ENUM ('email', 'linkedin_connect', 'linkedin_inmail');
CREATE TYPE delivery_status_enum AS ENUM ('queued', 'sent', 'delivered', 'bounced', 'replied');
CREATE TYPE compliance_basis_enum AS ENUM ('legitimate_interest', 'consent');
CREATE TYPE suppression_reason_enum AS ENUM ('existing_customer', 'opt_out', 'gdpr_deletion');

-- signals table
CREATE TABLE signals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    country country_enum NOT NULL,
    source signal_source_enum NOT NULL,
    signal_type TEXT,
    company_name TEXT NOT NULL,
    project_name TEXT,
    project_size_sqm NUMERIC,
    location TEXT,
    postcode TEXT,
    state TEXT,
    contact_name TEXT,
    contact_title TEXT,
    pre_enrichment_score INTEGER,
    intent_score INTEGER,
    raw_data JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    enriched BOOLEAN NOT NULL DEFAULT FALSE,
    run_id UUID,
    UNIQUE(source, company_name, project_name)
);

CREATE INDEX idx_signals_country ON signals(country);
CREATE INDEX idx_signals_source ON signals(source);
CREATE INDEX idx_signals_company ON signals(company_name);
CREATE INDEX idx_signals_intent ON signals(intent_score);
CREATE INDEX idx_signals_created ON signals(created_at);
CREATE INDEX idx_signals_processed ON signals(processed);
CREATE INDEX idx_signals_enriched ON signals(enriched);

-- personas table (before leads, for FK)
CREATE TABLE personas (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    signals_keywords TEXT[] NOT NULL,
    pain_points TEXT[] NOT NULL,
    bre_product_fit TEXT NOT NULL,
    message_angle TEXT NOT NULL,
    statistics JSONB NOT NULL DEFAULT '{}'
);

-- leads table
CREATE TABLE leads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    signal_id UUID REFERENCES signals(id),
    company_name TEXT NOT NULL,
    company_size TEXT,
    company_revenue_est TEXT,
    contact_name TEXT,
    contact_title TEXT,
    contact_email TEXT,
    contact_linkedin TEXT,
    contact_phone TEXT,
    location TEXT,
    country country_enum,
    breeam_status breeam_status_enum DEFAULT 'none',
    leed_status leed_status_enum DEFAULT 'none',
    project_details JSONB NOT NULL DEFAULT '{}',
    intent_score INTEGER,
    enrichment_score INTEGER,
    tier INTEGER,
    persona_id INTEGER REFERENCES personas(id),
    persona_confidence REAL,
    bre_product_fit TEXT[],
    run_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_leads_signal_id ON leads(signal_id);
CREATE INDEX idx_leads_intent ON leads(intent_score);
CREATE INDEX idx_leads_tier ON leads(tier);
CREATE INDEX idx_leads_persona ON leads(persona_id);
CREATE INDEX idx_leads_country ON leads(country);

-- outreach table
CREATE TABLE outreach (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    lead_id UUID REFERENCES leads(id),
    persona_id INTEGER REFERENCES personas(id),
    model_used TEXT,
    email_subject TEXT,
    email_touch_1 TEXT,
    email_touch_2 TEXT,
    email_touch_3 TEXT,
    linkedin_connect TEXT,
    linkedin_inmail TEXT,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ,
    opened_at TIMESTAMPTZ,
    replied_at TIMESTAMPTZ,
    meeting_booked_at TIMESTAMPTZ
);

-- delivery_queue table
CREATE TABLE delivery_queue (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    lead_id UUID REFERENCES leads(id),
    outreach_id UUID REFERENCES outreach(id),
    channel delivery_channel_enum NOT NULL,
    subject TEXT,
    message TEXT NOT NULL,
    scheduled_at TIMESTAMPTZ,
    timezone TEXT,
    status delivery_status_enum NOT NULL DEFAULT 'queued',
    priority INTEGER NOT NULL DEFAULT 4,
    compliance_basis compliance_basis_enum,
    country country_enum
);

-- performance_metrics table
CREATE TABLE performance_metrics (
    id SERIAL PRIMARY KEY,
    metric_type TEXT NOT NULL,
    dimension TEXT NOT NULL,
    value NUMERIC NOT NULL,
    sample_size INTEGER,
    period_start TIMESTAMPTZ,
    period_end TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- suppression_list table
CREATE TABLE suppression_list (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email TEXT UNIQUE NOT NULL,
    company_name TEXT,
    reason suppression_reason_enum NOT NULL,
    added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    added_by TEXT
);

-- updated_at trigger function
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_signals_updated_at BEFORE UPDATE ON signals
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();
CREATE TRIGGER trg_leads_updated_at BEFORE UPDATE ON leads
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- Seed 7 personas
INSERT INTO personas (id, name, description, signals_keywords, pain_points, bre_product_fit, message_angle, statistics) VALUES
(1, 'The Green Finance Borrower',
 'Raised sustainability-linked loan or green bond with ESG covenant in financing',
 ARRAY['green bond', 'sustainability-linked loan', 'ESG covenant', 'green finance', 'sustainable finance', 'green mortgage'],
 ARRAY['Must certify to comply with loan covenants or face margin step-up', 'Investors demanding proof of ESG credentials'],
 'breeam_new',
 'BREEAM as fastest path to certification satisfying major green finance frameworks',
 '{"rental_premium": "3-12%", "sale_premium": "8-10%", "global_buildings": "600,000+"}'::jsonb),
(2, 'The Planning Permission Pursuer',
 'Active planning application where LPA requires sustainability credentials',
 ARRAY['planning application', 'planning permission', 'local planning authority', 'LPA', 'planning condition', 'sustainability assessment'],
 ARRAY['Local authority requiring BREEAM as planning condition', 'Planning approval delayed without certification'],
 'breeam_new',
 'BREEAM is the only certification most UK LPAs accept as planning condition',
 '{"lpa_mandate_rate": "majority of major UK LPAs", "planning_approval_boost": "significant"}'::jsonb),
(3, 'The ESG Report Builder',
 'Published ESG/sustainability report with net zero commitment or TCFD disclosure',
 ARRAY['ESG report', 'sustainability report', 'net zero', 'TCFD', 'carbon disclosure', 'GRESB', 'sustainability index'],
 ARRAY['Needs third-party verified data for ESG reporting', 'Investors demanding credible certification not self-reported'],
 'breeam_inuse',
 'BREEAM provides independent verification recognized by GRESB, UNPRI, EU Taxonomy',
 '{"gresb_recognition": true, "unpri_recognition": true, "eu_taxonomy_aligned": true}'::jsonb),
(4, 'The LEED Switcher',
 'Currently LEED certified/registered, expanding to UK/EU market or frustrated with LEED process',
 ARRAY['LEED', 'LEED certified', 'LEED registered', 'green building certification', 'dual certification', 'USGBC'],
 ARRAY['LEED not recognized in UK planning', 'Needs UK-compatible certification for EU market access'],
 'breeam_new',
 'BREEAM global recognition, mandatory for many UK/EU planning applications',
 '{"global_buildings": "600,000+", "countries": "90+", "north_america_growth": "90%+ YoY"}'::jsonb),
(5, 'The Asset Value Maximizer',
 'Real estate fund or REIT with portfolio of commercial assets looking to enhance value',
 ARRAY['REIT', 'real estate fund', 'portfolio', 'asset value', 'refinance', 'commercial property', 'investment fund'],
 ARRAY['Uncertified assets trading at discount vs certified', 'Need to demonstrate ESG for investor reporting'],
 'breeam_inuse',
 'ROI case: certification cost vs asset value uplift (3-12% rental premium, 8-10% sale premium)',
 '{"rental_premium": "3-12%", "sale_premium": "8-10%", "roi_typical": "10-20x certification cost"}'::jsonb),
(6, 'The Public Sector Complier',
 'Government body, housing association, or NHS trust with mandatory BREEAM requirements',
 ARRAY['government', 'public sector', 'NHS', 'housing association', 'council', 'Homes England', 'HM Treasury', 'Green Book'],
 ARRAY['Government mandates BREEAM for public buildings', 'Compliance is not optional for public sector projects'],
 'academy',
 'BREEAM mandated for >£2M public sector projects UK — compliance pathway + training',
 '{"public_sector_mandate": ">£2M projects", "hm_treasury": "Green Book requirement", "nhs_mandate": true}'::jsonb),
(7, 'The Industrial ESG Pioneer',
 'Industrial/logistics developer in USA with ESG-conscious tenants demanding sustainability',
 ARRAY['industrial', 'logistics', 'warehouse', 'distribution centre', 'distribution center', '3PL', 'triple-net lease', 'industrial ESG'],
 ARRAY['Tenants demanding sustainability credentials in leases', 'Competitive pressure from certified industrial peers'],
 'breeam_new',
 'BREEAM USA fastest-growing certification in US industrial — tenant demand driver',
 '{"north_america_growth": "90%+ YoY", "tenant_demand": "Amazon, DHL, major 3PLs", "sector": "fastest-growing"}'::jsonb);
