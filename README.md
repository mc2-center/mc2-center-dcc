# mc2-center-dcc

Data coordination resources for CCKP (and MC2 in general)

This repo holds the data coordination code of the MC2 Center for the Cancer Complexity Knowledge Portal (CCKP).
The code loads curated metadata into Synapse RecordSets. It then builds the CCKP portal tables from them.

## Safety rules

- Every script that writes to Synapse is a dry run unless you pass `--execute`.
  `portal_tables/union_qc.py` uses `--upload` instead.
- Only `portal_tables/promote_staging.py` writes the production portal tables.
- The sync scripts (`portal_tables/sync_*.py`, `run_sync.sh`) write the staging tables only.

## Repo map

- `annotations/`: load the curated manifests into the grant RecordSets.
- `portal_tables/`: build the merged manifests, sync the staging portal tables and promote them to production.
- `utils/`: shared helpers and small tools, for example `tally_themes.py`.
- `migration/`: one-time tools that moved the tables to data model 14.
- `orchestration/`: the runbook for one curation cycle.
- `tests/`: the automated tests.
- `deprecated/`: scripts that the pipeline no longer uses. We keep them for reference. We do not maintain them.

## Setup

- Use Python 3.13.
- Run `pip install -r requirements.txt`.
- `requirements.txt` installs `geo-synapse`. This is a private repo
  (https://github.com/sagebio-ada/geo_dataset_creation). Ask the DCC lead for access.
- Synapse commands need the `SYNAPSE_AUTH_TOKEN` environment variable and membership in the MC2 Admin team.
  The runbook has the details.

## Run the tests

```bash
pip install -r requirements-ci.txt -r requirements-dev.txt
python -m pytest -q
```

The tests need no Synapse access.

## Runbook

See [orchestration/README.md](orchestration/README.md) for the steps of one curation cycle.
