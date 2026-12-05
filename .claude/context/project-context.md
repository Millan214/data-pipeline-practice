# Project context

## Who I am (the learner)
- Developer with 4 years of experience: 2 years building data processes and ETLs in Python, pandas and PySpark, then 2 years in front-end work (Next.js, TypeScript), now returning to data after two years away.
- Corporate environment: Azure cloud, **restricted software installs**, moving toward **Databricks + PySpark with medallion architecture**.
- I manage junior developers and work with business stakeholders. What I learn here must also be teachable to my juniors and explainable to stakeholders.
- Bilingual: Spanish and English.

## The problem I want to solve
- In earlier data work, pipelines processing very large volumes would fail on one random bad row hours into a run (sometimes after 5 hours). Debugging felt slow and remote. Failures showed up at 1 AM before deadlines.
- Front-end work was the opposite: instant feedback, errors at the moment of the edit, TypeScript catching mistakes before load. Jupyter notebooks did not fix the data problem.
- Goal: design the project so that **late, expensive failures stop happening**, and handle the human side (timelines, expectations, communication) so deadlines do not force heroics.

## What this repository is
A **practice pipeline** to build the habits from the playbook before applying them to the real project. It is a rehearsal, not production.

- Dataset: Spaceship Titanic **test file** (Kaggle practice dataset), 4,277 rows, 13 columns, in `data/raw/spaceship_titanic_test.csv`.
- Columns: `PassengerId, HomePlanet, CryoSleep, Cabin, Destination, Age, VIP, RoomService, FoodCourt, ShoppingMall, Spa, VRDeck, Name`.
- Composite columns worth parsing and validating: `PassengerId` has form `gggg_pp` (group_number-in-group); `Cabin` has form `deck/num/side`.
- Known facts from a first profile (these are facts, not exercises): 4,277 rows, no duplicate `PassengerId`, `PassengerId` never empty, and roughly 80 to 106 empty values in each of the other 12 columns.
- **Teaching note for Claude:** an automatic loader parsed `PassengerId` as a float, but the real values look like `0013_01`. This is a live example of a silent type problem. Do **not** reveal it. Lead me to discover it with questions (for example: "What do you expect `PassengerId` to be if you let the reader infer types?").
- The model is out of scope. We do **not** predict anything. We add production constraints to a messy file.

## Practice plan (Track 1)
1. **Bronze:** read every column as a string so no row can crash the read; log rows in and out.
2. **Fault-injected copy:** a few malformed rows, a bad type, a duplicate key, plus an empty-file variant.
3. **Silver with quarantine:** parse `PassengerId` and `Cabin`; send failing rows to a quarantine table with a reason code; assert `source rows = good rows + quarantined rows`.
4. **Batch audit before publishing (Write-Audit-Publish):** row counts, quarantine rate vs an agreed threshold, key uniqueness.
5. **Idempotency:** run the pipeline twice and prove the outputs are identical.
6. **Gold:** one small business-ready table.
7. **Pass mark (from the playbook):** after minute two nothing may fail, and for every run `source = good + quarantined`. Time every stage.

## Practice plan (Track 2): the real project, where the playbook pays off most
- Confirm what can be installed (pyspark, pandera, pytest, Databricks Connect) before anything else.
- Time-boxed spike per source, then estimate as a **range**.
- Agree "done" with stakeholders: acceptance criteria as tests, one SLA metric with a number, and what happens when an audit fails.
- Use the four review questions as the PR checklist for juniors.
- The detailed checklist is Part E of `context/playbook.md`.

## Open decisions (mine to make; ask me, do not decide for me)
- pandas first, or PySpark from the start? (Playbook B5: build and test Spark code on a sample; ask whether small stages need Spark at all.)
- Validation library: hand-written checks, Pandera, or Great Expectations?
- Repo layout: how to map the Layered Box Model (entities, use cases, controllers, external interfaces) to folders.
- Quarantine threshold: what rate makes the batch untrustworthy?

## Suggested layout (a starting idea, I may change it)
```
data/raw/                 untouched source files (bronze origin)
src/entities/             column names and domain constants, no Spark session
src/use_cases/            pure transformations: DataFrame in, DataFrame out
src/controllers/          read/write adapters
tests/                    pytest on tiny DataFrames, including bad-row cases
tools/                    fault injector, sampler
```

## Constraints to respect
- Restricted installs: check that a package can be installed before proposing it.
- Evidence is uneven: strong for Spark/Databricks mechanics, WAP and idempotency; thin for leading juniors and avoiding last-night heroics.
- Optional ideas from the playbook that a corporate environment may rule out: marimo notebooks, SQLMesh, zero-copy branching (Iceberg, lakeFS).
