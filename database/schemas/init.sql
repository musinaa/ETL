-- Staging schema
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.forms (
    uid VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255),
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.submissions (
    id SERIAL PRIMARY KEY,
    form_uid VARCHAR(50) REFERENCES staging.forms(uid),
    submission_data JSONB,
    submitted_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Warehouse schema
CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.cleaned_submissions (
    id SERIAL PRIMARY KEY,
    form_uid VARCHAR(50),
    submission_id INT,
    cleaned_data JSONB,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_submissions_form_uid ON staging.submissions(form_uid);
CREATE INDEX IF NOT EXISTS idx_cleaned_form_uid ON warehouse.cleaned_submissions(form_uid);