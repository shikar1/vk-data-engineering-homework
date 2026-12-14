CREATE OR REPLACE TEMPORARY VIEW bronze_sql USING iceberg OPTIONS (path 'file:///runs/20261209-051151-212/warehouse/bronze/vacancies/metadata/00115-677e7e9e-68bc-4ac6-bc49-41b4c135bb5b.metadata.json');
CREATE OR REPLACE TEMPORARY VIEW silver_sql USING iceberg OPTIONS (path 'file:///runs/20261209-051151-212/warehouse/silver/vacancies/metadata/00002-1e110fd7-8dd7-4404-829c-2e3b36bd7499.metadata.json');
CREATE OR REPLACE TEMPORARY VIEW gold_sql USING iceberg OPTIONS (path 'file:///runs/20261209-051151-212/warehouse/gold/stacks/metadata/00003-38aecacb-01fd-48b6-a0e0-2a4e51c0e745.metadata.json');
SELECT stack_size, count(*) AS stacks, count(median_salary_rub) AS with_median FROM gold_sql GROUP BY stack_size ORDER BY stack_size;
CREATE OR REPLACE TEMPORARY VIEW gold_hw3_sql USING iceberg OPTIONS (path 'file:///runs/20261209-051151-212/warehouse/gold/stacks/metadata/00003-38aecacb-01fd-48b6-a0e0-2a4e51c0e745.metadata.json', 'snapshot-id' '3961640410762115272');
