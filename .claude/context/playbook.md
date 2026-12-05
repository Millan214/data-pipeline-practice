# Data Engineering Playbook: Fast Feedback and Calm Delivery

Prepared 19 October 2026. This is the single reference document for this notebook. It merges a web-research report with a review of that report by a source-grounded assistant, and it records where the evidence is strong, weak, or disputed.

## Purpose and audience

A developer with four years of experience (two years building data processes and ETLs in Python, pandas and PySpark, then two years in front-end work with Next.js and TypeScript) is starting a new data project after two years away. The environment is corporate: Azure cloud, restricted software installs, a move toward Databricks and PySpark with medallion architecture. The developer also manages junior developers and works with business stakeholders.

The material is meant for three audiences: the developer (personal learning), a team of junior engineers (onboarding and standards), and business stakeholders (expectations and definition of done).

## The problem this playbook addresses

In earlier data work, pipelines processing very large volumes would fail on one random bad row hours into a run, sometimes after five hours. Debugging felt slow and remote, and failures surfaced at 1 AM before a deadline. Front-end work was the opposite: changes appear instantly, errors show at the moment of the edit, and TypeScript catches mistakes before the page even loads. Jupyter notebooks did not fix the data problem. The goal is to design a project so that late, expensive failures stop happening, and to handle the human side (timelines, expectations, communication) so deadlines do not force heroics.

## How to read the evidence labels

- **Strong:** official documentation, or several independent sources.
- **Moderate:** several practitioner sources that are not fully independent.
- **Weak:** a single blog or vendor page.
- **Synthesis:** a recommendation drawn by the author of this playbook from the sources, not stated by any single source.

## Executive summary

1. **Late failures are structural.** Spark evaluates lazily, so a bad row surfaces only when an action runs. A task that fails four times (the default setting) aborts the job and throws away intermediate results.
2. **Develop on a sample and test locally.** Databricks documents plain pytest for functions that take and return DataFrames, and Databricks Connect for tests that need the cluster.
3. **Make ingestion unable to crash on bad rows.** Read in PERMISSIVE mode and capture malformed records. Avoid DROPMALFORMED, which drops them silently.
4. **Quarantine row-level defects; fail only on what makes the output untrustworthy.** A consistent rule across sources: block on schema breaks, quarantine on row-quality errors, alert on volume drift.
5. **Gate each batch before publishing (Write-Audit-Publish).** Write-Audit-Publish and quarantine work at different granularity and combine well.
6. **Make every stage idempotent and parameterised by date or partition.** A rerun then redoes only what failed, and a retry cannot duplicate rows.
7. **Count rows in and out of every stage.** A pipeline can succeed and still produce wrong data, so success status is not a quality signal.
8. **Estimate with a spike first, then give ranges.** Unknown source data is the main uncertainty. Define "done" as executable tests plus stakeholder acceptance.
9. **Run blameless postmortems with owned, dated actions.** Onboard juniors through a first merged change protected by automated tests.
10. **Evidence is uneven.** It is strong for Spark and Databricks mechanics, Write-Audit-Publish and idempotency. It is thin for leading junior engineers and avoiding last-night heroics.

## Part A. Technical practices

### A1. Shorten the feedback loop

- Run logic tests locally. Databricks documents pytest for functions that take and return DataFrames in local memory, and Databricks Connect for tests that need Spark APIs on a remote cluster. Support: strong.
- Split giant transformation functions into small ones with a DataFrame in and a DataFrame out. One article notes PySpark pipelines tend to be written as one giant function, which makes focused tests hard. Support: moderate.
- Test on small, targeted DataFrames with production-like synthetic data, and run the tests in CI. PySpark ships built-in test helpers such as assertDataFrameEqual, and the chispa library adds readable error messages. Support: moderate.
- Reproduce failures on a small sample before rerunning the full job. Practitioner blogs advise testing ingestion jobs on small sample files. Support: weak.
- Databricks says that with small adjustments, notebooks can follow code review, modularity, testing and CI. Support: strong.
- Ideas reported by sources cited in a later review, not evaluated here: marimo reactive notebooks (they track variable dependencies and avoid hidden state), SQLMesh virtual data environments, and zero-copy data branching (Iceberg branches, lakeFS) for production-like test environments without copying data. A restricted corporate environment may rule some out.

### A2. Fail fast and cheaply

The read mode decides what a malformed record does to a run:

| Mode | What happens | Risk |
| --- | --- | --- |
| PERMISSIVE (default for CSV) | Unparseable fields become null; the raw record can go to a corrupt-record column or to a badRecordsPath | Nulls flow downstream unless checked |
| DROPMALFORMED | Bad records are dropped silently | Data loss nobody sees |
| FAILFAST | The read aborts on the first malformed record | Cheap on a sample, expensive hours into a full run |

One caveat from the Databricks documentation: with a rescued data column, data type mismatches are not treated as corrupt records, so type errors need their own check. Support: strong.

After reading, three expectation actions decide what happens to row-level defects (Databricks pipeline expectations):

- **Warn** keeps invalid records and records metrics. This is the default.
- **Drop** removes them before they reach the target.
- **Fail** stops the update.

For quarantine without losing data, Databricks documents adding an is_quarantined flag and splitting valid and invalid rows into separate views or tables. Support: strong.

Three cautions from the same documentation: store rules separately from pipeline code; a failing expectation in a triggered pipeline rolls back only its own flow; and a validation table does not gate downstream tables. To stop downstream work, split validation and downstream into separate pipelines and make one job task depend on the other.

Two more practices. Databricks advises against writing to silver directly from ingestion, because those writes break when schemas change or records arrive corrupt. And a quarantine table needs alerting and a triage process, or it becomes a junk drawer. Support: moderate.

A quarantine table should keep the original payload, the validation error or reason code, the layer where it was caught, and a timestamp, so engineers can investigate without data loss. A sound invariant: for every run, source rows = good rows + quarantined rows.

### A3. Avoid five-hour reruns

- **Idempotency.** A pipeline that sets a partition to a known value can be rerun safely; one that appends duplicates on retry cannot. The simplest pattern is to replace the partition rather than append. Support: moderate.
- **Parameterise by date.** Read a given partition, not "whatever is new", so a backfill is just a run for a past date range. Support: weak.
- **Checkpoint stages.** A chapter on economical pipelines covers idempotency, checkpointing, retries and validation together. Checkpointing batch stages also gives a cache of the source data, and can be enabled selectively to capture intermediate data when debugging a failed job. Support: moderate.
- **Retries need idempotency.** Airflow's own guide calls idempotency the foundation for safe retries. Support: strong.
- **Materialise intermediate tables** instead of writing monolithic queries. This gives explicit checkpoints for debugging and partial reprocessing. One vendor describes "functional, idempotent chunks": bounded slices of data that can be rebuilt on their own. Support: weak to moderate.
- **State-aware schedulers** (SQLMesh) track processed time intervals and backfill gaps automatically. Reported by a cited source, not evaluated.

### A4. Observability and finding the failing record

- Track row counts in and out at every stage, and log pipeline, stage, batch id, timestamp, action, row count and error message. Support: weak.
- Use rolling baselines instead of fixed thresholds; for example, alert when today's count deviates more than 20% from the 7-day average. This is one guide's example, not a standard. Support: weak.
- Alert on symptoms users feel (freshness, volume, lag, quality), not just job status, because jobs often "succeed" while producing wrong numbers. Support: moderate.
- Databricks shows a row-count validation pattern that fails when two tables disagree, to prove no rows were lost. Support: strong.
- Frameworks such as Databricks Labs DQX and dlt capture failing rows with the original record and an error code, so an engineer can see which rows failed and why. Support: moderate.
- Known gap: Spark has no native way to route a failing row when a transformation error occurs (a Python UDF throws, or a strict cast fails). Read-mode handling covers only file parsing. The practical response is to validate before transforming, avoid Python UDFs, and use a framework. Support: moderate.
- Academic tools such as BigSift find a minimal set of failure-inducing input records, which shows how hard this is in Spark, but they are research prototypes.

### A5. Code structure

- Medallion layers: bronze keeps data as it arrived, silver is validated, gold is business-ready. Databricks calls the pattern a recommended practice, not a requirement. Support: strong.
- Keep pure transformations apart from input and output, and name each step. The sources support the testing benefit of this separation. Support: moderate.
- Orchestration pitfall: Airflow runs everything at the top level of a DAG file on every parse, every 30 seconds by default, so keep queries and API calls inside tasks. Support: strong.

### A6. Tooling

| Tool | Fits | Note |
| --- | --- | --- |
| pandas | Getting started, small data | Suggested for a quick first version of a transform |
| Polars | Single-node production transforms | Recommended as the default by one platform vendor; lazy and streaming modes handle larger-than-memory data |
| DuckDB | SQL on a single node | Needs raw SQL; no Python DataFrame API |
| PySpark | Data too big for one machine | Typically above 50 GB per one vendor; moving from pandas to Spark often means a refactor |
| Pandera | Lightweight schema checks in code | Non-invasive; maintainers' discussion mentions running it on Spark through Fugue |
| Great Expectations | Rich reporting and documentation | Heavier; works with Spark DataFrames |
| Databricks Labs DQX, Lakeflow expectations | Inline validation and quarantine inside Spark jobs | DQX is a Labs project, so check its support status before depending on it; the advice to prefer it comes from a DQX author's blog |

Size thresholds are vendor guidance and vary: one benchmark shows Spark ahead at about 12.7 GB compressed, others put the single-node limit at 50 to 100 GB, and one practitioner post says 100 to 250 GB on a large machine. Treat them as orders of magnitude and test with your own data. Support: moderate.

## Part B. Decisions

### B1. Write-Audit-Publish and quarantine: alternatives or complements?

Complements. Write-Audit-Publish gates a whole batch; quarantine diverts individual rows. Sources describe each separately, and an independent Snowflake and Iceberg guide describes the combination: "quarantine the bad records, publish the clean ones."

- **Write-Audit-Publish:** write to a staging location (a branch or staging table), audit it, publish only if the checks pass. With Iceberg or lakeFS, publishing is a metadata pointer swap, so it is cheap and atomic. A failed audit halts the pipeline and alerts people, so the price is delayed data. Support: strong.
- **Quarantine:** route failing rows to a separate table while valid rows continue. Support: strong.
- **Multi-table batches:** Write-Audit-Publish works per table. If one batch writes several interdependent tables, audit and publish them together, which needs catalog-level branching (lakeFS, Nessie). One of the sources says the same: validate several tables, then publish all at once.

Pipeline flow in words: Sources feed Bronze, which keeps data raw and as-is and never crashes on a bad row. Silver build applies row-level checks and splits good rows from bad. Bad rows go to the Quarantine table with a reason. Good rows go to a batch audit that checks row counts, the quarantine rate against an agreed threshold, and key uniqueness. If the audit passes, Silver is published to consumers. If it fails, the pipeline halts, alerts, and leaves Silver unchanged.

### B2. Data contracts: when are they worth it?

- **Benefit:** a version-controlled way to manage change and document expectations, even if enforcement is imperfect.
- **Cost:** producer teams take on daily overhead to maintain their data.
- **Fit:** they help most when internal data changes schema or meaning often. When a central data team is itself the producer, strong testing gets much of the benefit.
- **Recommendation (synthesis):** skip any platform. Keep one small schema-and-checks file per source, agreed with its owner, and run it at ingestion.
- A common enforcement rule across sources: choose a response per term, not per contract. Block on schema breaks, quarantine on quality errors, alert on volume drift.

### B3. Fail the run or continue?

| Defect | Action | Why |
| --- | --- | --- |
| Null in an optional field | Warn: keep the row and count it | Cheap to fix later; metrics show trends |
| Row fails parsing or a business rule | Quarantine and continue | One bad row should not cost a run |
| Duplicate keys, schema break, row count collapse, quarantine rate above threshold | Fail the batch before publishing | The output would be untrustworthy |
| Any defect, silently discarded | Never | DROPMALFORMED hides data loss |

Thresholds must be agreed with stakeholders. One case study halts a critical financial pipeline when the row count drops unexpectedly, a "circuit breaker". Support: moderate (synthesis built on documented actions).

### B4. Unit tests or validation frameworks?

Both, because they check different things. Unit tests prove the logic on small known inputs. Validation checks the real data as it arrives. Some people argue validation alone is enough; the sources reviewed favour doing both.

### B5. PySpark or single-node tools?

- Keep Spark code for the Databricks target, but build and test it on a sample so Spark's startup cost does not slow every edit.
- If a stage's data is small, ask whether it needs Spark at all.
- Check early whether pip install of pyspark, duckdb, polars and pandera is allowed on the machine; the answer shapes the rest.

## Part C. The human side

### C1. Estimating uncertain data work

- Start each new pipeline with a time-boxed spike. The unknowns are source format, fetch frequency and history depth; after the spike, plan incremental load, full load and transformation as separate tasks. Support: moderate.
- A spike's product is reduced uncertainty. A bigger estimate acknowledges the unknown but does not answer the question behind it. Support: weak.
- When uncertainty is high, commitments stay flexible, and a spike that shows an approach will not work counts as a win. Support: weak.
- Give a range of outcomes, not one number. A precise-looking figure raises expectations of accuracy, so a small miss reads as failure. Support: moderate.
- A sentence to adapt (synthesis): "I need a three-day spike on the source data. After it I will give a range; today it is X to Y weeks, and these three unknowns could move it."

### C2. Expectation management

- **Show the iceberg.** Business stakeholders expect visible progress, yet sourcing and cleaning produce nothing visible. Show a data-project iceberg at kickoff and remind them later. Support: moderate.
- **Define "done" up front.** One data-warehouse team's definition requires acceptance criteria as executable tests, passing tests, detection and reporting of data errors, and a demo accepted by stakeholders. Another vendor defines done as released to production with end-to-end tests and automated deployment. These complement each other. Support: moderate.
- **Start SLAs small.** Pick one critical pipeline and one measurable target, usually freshness or completeness, with numeric thresholds such as a null rate below 0.5%. An SLA is the promise to users; an SLO is the internal target that keeps it. Keep the set of SLOs minimal to avoid alert fatigue. Support: weak to moderate.
- **Report regularly:** progress, problems and scope changes. Support: weak.
- **Saying no and avoiding last-night heroics:** no direct source found. Synthesis: if stakeholders agree in advance that a failed audit delays publication, a late batch is a planned outcome, not a surprise.

### C3. Postmortems

Blameless postmortems look at contributing system causes, not at who made a change. Every action needs an owner and a deadline, and "improve the pipeline" does not count as an action. A data example of the reframing: not "someone shipped a bad change" but "the pipeline had no check on null rates". Sources add that a postmortem should turn the incident into an automated detector. Support: moderate, with one author carrying much of it.

### C4. Leading junior engineers

- Use a first merged change as the onboarding exercise, backed by automated tests and an onboarding buddy. Support: weak.
- Introduce code review with short written guidelines, review before merge, and revise the process as the team learns. Support: weak.
- Put coding standards in a linter in CI to reduce friction in reviews, and treat tests as living documentation of edge cases. Support: weak to moderate.
- A review checklist drawn from the failure modes above (synthesis): Does it rerun safely? What happens to a bad row? Does it log row counts in and out? Is there a test with a bad-row case?

Evidence on data-specific junior leadership is thin; treat this as a starting point to test with a team.

## Part D. Learning resources, Excel and Kaggle

### D1. Resources

- **Fundamentals of Data Engineering** (Joe Reis, Matt Housley): lifecycle plus undercurrents such as DataOps and software engineering. Reis posted a retrospective in July 2026 on what he would change.
- **Building Medallion Architectures** (Piethein Strengholt): written around Azure Databricks and Microsoft Fabric.
- **Cost-Effective Data Pipelines, chapter 4:** idempotency, checkpointing, retries and validation together.
- **Databricks documentation:** expectation patterns, pytest and Databricks Connect testing, malformed record handling, medallion architecture.
- **Paid, not reviewed:** a four-day workshop on testing PySpark and Lakeflow pipelines; a Udemy course with production-like synthetic data on Databricks.
- **Talks:** a July 2026 MotherDuck talk on robust pipelines with AI; a PyCon DE 2026 talk on declarative validation for PySpark and pandas.
- One 2025 "best books" list contained titles that could not be verified and was not used.

### D2. Excel in data work

Excel and CSV remain common handoff formats, and the sources agree on the pitfalls:

- Someone opens the file in Excel and saves it, or reorders columns; the import then fails or silently writes wrong data.
- Excel can reformat long numbers into scientific notation. Check the raw CSV in a text editor and export as CSV UTF-8.
- Write the rules down: types, date format, and what empty means. Empty is no data, zero is a value, and "N/A" or "-" should be forbidden.
- Do not open a CSV in Excel and save it before it goes to another system.

Support: moderate. Professional handling (synthesis): treat an Excel file as an untrusted source, keep the original untouched in bronze, validate it like any other input, and send the sender an error report plus a template.

### D3. Kaggle as deliberate practice

- Spaceship Titanic is a Kaggle practice dataset whose test file has 4,277 rows. Two columns are composite and worth parsing and validating: PassengerId has the form gggg_pp, and Cabin has the form deck/num/side.
- Kaggle is built around modelling. A community thread asking whether there is a "Kaggle for data engineering" got mixed answers, and hiring guidance asks whether portfolio projects use messy or large-scale data.
- Synthesis: add the production constraints yourself. Skip the model; build bronze, silver and gold; inject faults into the file (malformed rows, wrong types, duplicate keys, an empty file); time every stage; and require that running the pipeline twice gives identical output.
- Pass mark: after minute two nothing may fail, and for every run the counts satisfy source = good + quarantined.

## Part E. First two weeks of a new data project (checklist, synthesis)

### Week 1: learn the ground, protect the loop

1. Confirm what can be installed and reached: pyspark, pandera, pytest, Databricks Connect, access to the cloud cluster.
2. Run a time-boxed spike on every source: format, frequency, history depth, volume, null rates, odd values. Write down the unknowns.
3. Agree "done" with stakeholders: acceptance criteria as tests, one SLA metric with a number, and what happens when an audit fails.
4. Show the data-project iceberg at kickoff, and give the estimate as a range.
5. Build a 1% sample and a fault-injected copy of it.
6. Set up the repository: pure transformations apart from input and output, pytest on tiny DataFrames, a CI job for the tests.
7. Write a bronze ingest that cannot crash on a bad row, and log row counts in and out.

### Week 2: validation, reruns, first full run

1. Build silver with quarantine for row-level defects, and assert source = good + quarantined.
2. Add a batch audit before publishing: row counts, quarantine rate against an agreed threshold, key uniqueness.
3. Make writes idempotent and parameterised by date. Prove it by running a day twice and comparing outputs.
4. Materialise each stage so a failure reruns only that stage.
5. Run at 1%, then 10%, timing every stage. Fix what the sample runs reveal before any full run.
6. Write the postmortem template and the data-issue escalation message before they are needed.
7. Review everything against the four review questions.

## Part F. Top 10 reading list, ranked

1. Databricks: expectation recommendations and advanced patterns (quarantine, row-count checks, what a failed expectation stops).
2. Databricks: run Python tests with the VS Code extension (local pytest versus Databricks Connect).
3. Databricks: malformed CSV records (read modes, corrupt-record capture, badRecordsPath).
4. Cost-Effective Data Pipelines, chapter 4.
5. Fundamentals of Data Engineering.
6. Write-Audit-Publish: Tabular recipe and lakeFS overview.
7. Xebia: an agile approach to building data pipelines (spikes).
8. Data Insights Iceberg and Agile Data's definition of done.
9. Astronomer: DAG writing best practices.
10. Building Medallion Architectures.

## Part G. Disagreements and gaps

| Topic | One view | Other view | Read |
| --- | --- | --- | --- |
| Data contracts | Version-controlled change management that aligns stakeholders | Heavy daily overhead for producer teams | Use a light version; skip a platform |
| Where Spark stops | Typically above 50 GB; Spark faster at about 12.7 GB in one benchmark | DuckDB and Polars up to 100 to 250 GB on a big machine | Vendor guidance; test with your own data |
| Fail, quarantine or drop | Fail on the first bad record | Quarantine and continue | No source ranks them; decide per defect type |
| Unit tests for pipelines | Worth it for design and speed | Some argue validation is enough | Do both |
| Write-Audit-Publish | Bad data never reaches consumers | Publication is delayed when an audit fails | Agree the delay in advance with stakeholders |
| Rebuild or incremental | Full rebuilds from raw are cheaper and safer than incremental logic under about 100 TB (one vendor) | Full refreshes cause multi-hour failures; incremental loads are essential (other sources) | A rebuild works only if it is fast; with multi-hour jobs, keep partitioned stages |
| Contracts at the producer or gates at the pipeline | Post-write checks arrive too late; enforce at the producer boundary | Producer contracts cannot catch runtime issues such as volume drops or freshness delays | Use both: a light contract at ingestion plus a batch audit |

Where evidence is thin:

- Leading juniors on data teams and avoiding last-night heroics: no direct sources found; those parts are synthesis.
- Golden-dataset testing in Spark: only blog posts, no authoritative guide beyond the Databricks documentation.
- Observability numbers such as the 20% deviation alert come from one guide's example.
- Most human-side sources are practitioner or vendor blogs, several selling a related product, and one author (Dmitry Shirokov) accounts for much of the postmortem, estimation and on-call material.
- Posts from a social platform attributed claims to a well-known data educator, including that data contracts are "mostly hype". These could not be verified and nothing here relies on them. Write-Audit-Publish itself is independently documented.

Claims deliberately excluded or downgraded:

- The "10x production multiplier" and "90% invisible effort" figures. The 10x rule is one blog's heuristic about AI projects, and the 90% figure was traced to a document that appears to be a research prompt, not a source. The iceberg idea itself is supported elsewhere and is kept without the number.
- A sentence claiming "modern lakehouses combine both" Write-Audit-Publish and quarantine came from an AI-written report, not independent evidence. The combination is supported by the Snowflake and Iceberg guide.
- Links between SQL window-function style posts and junior review standards were stretched and are not used.
- Source-count is not independence: many "strong" ratings in the reviewed answers rested on vendors (DataKitchen, dagctl, Datus, Ataccama, Soda, dltHub).

## Glossary (plain-language definitions)

- **Bronze, silver, gold (medallion architecture):** three layers of data quality. Bronze is raw and as-received, silver is cleaned and validated, gold is shaped for business use.
- **Idempotent:** running a step twice produces the same result as running it once, so retries and reruns cannot create duplicates.
- **Backfill:** rerunning a pipeline for past dates, usually to fix a bug or load history.
- **Quarantine table:** a separate table that holds rows that failed validation, with the reason, so the rest of the data can continue.
- **Write-Audit-Publish:** write a batch to a staging area, run quality checks on it, and publish it to consumers only if the checks pass.
- **Data contract:** a recorded agreement between whoever produces data and whoever consumes it, covering schema, quality and freshness.
- **Expectation:** a rule about the data, such as "this column is never null", with an action when it fails: warn, drop or fail.
- **Spike:** a short, time-boxed investigation whose output is knowledge, not finished work, used to reduce uncertainty before estimating.
- **SLA and SLO:** a service-level agreement is the promise made to users (for example, data ready by 8 a.m.); a service-level objective is the internal target that keeps the promise.
- **Definition of done:** the written criteria that work must meet before anyone calls it finished.
- **Blameless postmortem:** a review of an incident that looks for system causes and ends in owned, dated actions, not blame.
- **Lazy evaluation:** Spark records transformations and only runs them when a result is needed, so errors can appear late.
- **Data iceberg:** a picture used with stakeholders: the visible results are the tip, and the sourcing and cleaning work is the large hidden part below the waterline.

## Sources

Research ran on 19 October 2026. One page (the Databricks expectation patterns page) was opened in full; everything else was read as search excerpts, and the pages cited by the later review were not opened. A notebook cannot open these links, so the claims above are what this document carries.

Official documentation and vendor docs:
- Databricks, expectation recommendations and advanced patterns: https://docs.databricks.com/aws/en/ldp/expectation-patterns
- Databricks, manage data quality with pipeline expectations: https://docs.databricks.com/aws/en/ldp/expectations
- Databricks, run Python tests with the VS Code extension: https://docs.databricks.com/aws/en/dev-tools/vscode-ext/pytest
- Databricks, malformed CSV records: https://docs.databricks.com/spark/latest/data-sources/read-csv.html
- Spark API options (Azure): https://learn.microsoft.com/azure/databricks/spark/api-options
- Databricks, medallion architecture: https://docs.databricks.com/aws/lakehouse/medallion
- Databricks, full refresh for streaming tables: https://docs.databricks.com/aws/en/ldp/full-refresh-st
- Databricks blog, software engineering best practices with notebooks: https://www.databricks.com/blog/2022/06/25/software-engineering-best-practices-with-databricks-notebooks.html
- Astronomer, DAG writing best practices: https://www.astronomer.io/docs/learn/airflow-3/dag-best-practices
- Palantir, compute engines: https://palantir.com/docs/foundry/transforms-python/compute-engines/
- Polars, comparison with other tools: https://docs.pola.rs/user-guide/misc/comparison/
- Pandera discussion, Great Expectations versus Pandera: https://github.com/unionai-oss/pandera/discussions/598

Patterns and practice:
- Write-Audit-Publish: Tabular https://www.tabular.io/?p=549 ; lakeFS https://lakefs.io/blog/data-engineering-patterns-write-audit-publish/ ; Astronomer https://www.astronomer.io/blog/building-data-pipelines-like-assembly-lines/ ; dbt, Airflow and BigQuery example https://newstoretech.substack.com/p/implementing-the-write-audit-publish
- Capital One, data contracts and quarantine: https://www.capitalone.com/software/blog/data-contracts-become-default-data-quality/
- O'Reilly, Cost-Effective Data Pipelines, chapter 4: https://oreilly.com/library/view/cost-effective-data-pipelines/9781492098638/ch04.html
- DataDriven, idempotency: https://datadriven.io/learn/pa_idempotency_beginner ; backfill design: https://datavidhya.com/learn/de-system-design/core-concepts/backfill-reprocessing/
- Pipeline observability guide: https://datalakehousehub.com/blog/2026-02-de-best-practices-09-observability-monitoring
- DZone, PySpark error handling: https://dzone.com/articles/pyspark-error-handling-production-pipelines
- BigDebug slides: https://people.cs.vt.edu/~gulzar/assets/pdf/icse2016-bigdebug-slides.pdf ; BigSift talk: https://vimeo.com/274492699
- CloudThat, corrupt records: https://www.cloudthat.com/resources/blog/handling-unexpected-data-issues-in-spark-ingestion
- Towards Data Science, unit testing PySpark: https://towardsdatascience.com/?p=104613 ; validating PySpark with Great Expectations: https://towardsdatascience.com/how-to-test-pyspark-etl-data-pipeline-1c5a6ab6a04b/
- Databricks community, unit tests for PySpark: https://community.databricks.com/t5/technical-blog/writing-unit-tests-for-pyspark-in-databricks-approaches-and-best/bc-p/123186/highlight/true
- Towards AI, Pandas, Polars, DuckDB and PySpark: https://pub.towardsai.net/beyond-pandas-the-modern-data-processing-toolkit-for-data-engineering-part-1-33471b80cccb

Human side:
- Xebia, agile approach to data pipelines: https://xebia.com/blog/an-agile-approach-to-building-data-pipelines/
- StoryPointLab, spikes: https://www.storypointlab.com/docs/backlog/when-to-use-a-spike-instead-of-a-bigger-estimate
- Data Engineer Things, uncertainty in data teams: https://blog.dataengineerthings.org/managing-uncertainty-and-experimentation-in-data-teams-8312346924cf
- Towards Data Science, stakeholder management: https://towardsdatascience.com/3-critical-aspects-of-effective-stakeholder-management-for-data-science-projects-b2bf3a472da3
- ProjectManager, estimation: https://projectmanager.com.au/?p=3087
- Secoda, data communication: https://www.secoda.co/blog/data-communication-enhancing-stakeholder-engagement
- Data Science Central, iceberg: https://datasciencecentral.com/?p=42856 ; GovLoop: https://govloop.com/community/blog/data-projects
- Agile Data, definition of done: https://agiledata.org/essays/definition-of-done.html
- Galaxy, SLA versus SLO: https://www.getgalaxy.io/learn/glossary/data-sla-vs-slo-how-to-define-and-measure-reliability-for-data-products ; Data Engineer Academy, SLAs: https://dataengineeracademy.com/?p=12740
- incident.io: https://incident.io/blog/sre-incident-postmortem-best-practices ; Rootly: https://rootly.com/incident-postmortems/blameless ; Google SRE example postmortem: https://sre.google/sre-book/example-postmortem/
- Datafold, onboarding: https://www.datafold.com/blog/how-to-onboard-analytics-engineers/ ; Secoda, code review: https://www.secoda.co/blog/how-to-introduce-code-review-to-your-data-engineering-team
- Contracts: https://dataproducts.substack.com/p/your-data-contracts-are-in-the-wrong/comments ; https://pmdata.substack.com/p/a-pms-thoughts-on-data-contracts ; https://dataopsleadership.substack.com/p/should-data-teams-care-about-data ; https://pl.player.fm/1BbZNER

Resources, Excel and Kaggle:
- Fundamentals of Data Engineering: https://oreilly.com/library/view/fundamentals-of-data/9781098108298 ; Joe Reis retrospective: https://joereis.substack.com/p/the-data-engineering-lifecycle-and ; Building Medallion Architectures: https://ebookpoint.pl/ksiazki/building-medallion-architectures-piethein-strengholt,e_4dab.htm
- Untested Data Pipelines workshop: https://www.waitingforcode.com/index_tests_de_light.html ; Databricks Real World Simulator (Udemy): https://www.udemy.com/course/databricks-data-engineering-the-real-world-simulator/
- MotherDuck talk: https://motherduck.com/videos/robust-data-pipelines-ai/ ; PyCon DE 2026 talk: https://2026.pycon.de/talks/93SXWY/ ; SQLBits 2026 session: https://sqlbits.com/sessions/event2026/Speed_vs_Scale_DuckDB_Polars_Pandas_and_PySpark_in_Practice
- Excel and CSV: https://gse.kz/en/blog/csv-excel-integration-schema-pitfalls ; https://support.blueconic.com/en/articles/247584-best-practices-for-exchanging-customer-data-via-csv-files ; https://querio.ai/blogs/how-to-create-a-csv-file
- Kaggle: https://blissray.notion.site/Kaggle-Seminar-Spaceship-Titanic-da1e89ab4712417683ca96e5997e5b3e ; https://redlib.ssps.io/r/dataengineering/comments/1iysytw/is_there_a_kaggle_for_de ; https://dataengineeracademy.com/blog/data-engineer-portfolio-review-checklist-2026-what-hiring-managers-actually-score/

Sources cited by the later review, not opened: "9 Apache Spark Alternatives You Should Know in 2026" (ITNEXT); "Testing PySpark Code" (MungingData); PySpark testing documentation; "Stop the Garbage Before It Lands: Databricks Labs DQX" (Florian Zeba); "Write-Audit-Publish with Iceberg Tables in Snowflake"; "Write-Audit-Publish (WAP) Pattern" (Iceberg Knowledge Base); "Data Contracts: Guide to Enforcement and Recovery"; "Shifting Data Quality Left with Data Contracts" (Make and Soda); "Building production-ready data pipelines in Microsoft Fabric" (dltHub); "FITT vs. Fragile" (DataKitchen); "ETL Process Optimization in 2026" (BigData Boutique); "dbt vs SQLMesh in 2026" (dagctl); several posts by Dmitry Shirokov.
