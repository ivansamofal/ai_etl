-- V002: Clean NaN values in salary and experience fields

ALTER TABLE job_market.stg_postings
    UPDATE salary_min = NULL WHERE isNaN(salary_min);

ALTER TABLE job_market.stg_postings
    UPDATE salary_max = NULL WHERE isNaN(salary_max);

ALTER TABLE job_market.stg_postings
    UPDATE experience_years = NULL WHERE isNaN(experience_years);
