# Manifest Processing and Upload Workflow

## `upload_workflow.py`

`upload_workflow.py` chains, for one component:
`split` -> `paths` -> `reshape` -> `links` (DatasetView/ToolView only) -> `upload`.

```bash
python annotations/upload_workflow.py --manifest publication.csv --type PublicationView \
    --out-dir runs/2026-10                                          # dry run (default)
python annotations/upload_workflow.py ... --execute              # write to Synapse
python annotations/upload_workflow.py ... --from-stage reshape   # resume
```

- `--target recordset` (default) calls `upload_recordsets.py`. `--write-log-table` and `--removals-table` default to
  the production tables (`syn78404341`, and `syn78404342` = `MC2Center_RecordSet_Removals`) and are always passed on.
  A dry run reads the two tables and writes nothing;
  `--target schematic-table` runs `upload-manifests.py` as a subprocess (needs `--schematic-config`
  with `--execute`; it has no dry-run mode, so a dry run only prints the command).
- Each stage writes `<out-dir>/<NN>_<stage>/`; `<out-dir>/run.json` records stages, outputs and timestamps.
- `links` creates Synapse entities, so it only runs with `--execute`. Before it, rows with an empty
  link column are dropped (`04_links/dropped_rows.csv`) and GEO/SRA accessions that already have a
  Dataset entity in the central project are reused instead of recreated (`04_links/reused_entities.csv`).
- `SYNAPSE_AUTH_TOKEN`, when set, is passed to subprocesses (never logged).

The full cycle (AI pipeline output, RecordSet upload, curation, removals, merged manifests, portal sync) is in
[`orchestration/README.md`](../orchestration/README.md).

## `rebind_recordsets.py`

Binds each RecordSet that the sync reads to the new schema version (`MC2Center-<Component>-<version>`). Then it makes
one logged Grid export of the same data. Run it after the pin `model_contract.MODEL_REF` moves.

```bash
python annotations/rebind_recordsets.py --out-dir runs/rebind                                  # dry run (default)
python annotations/rebind_recordsets.py --write-log-table syn78404341 --removals-table syn78404342 \
    --execute --out-dir runs/rebind
```

- `--schema-version` defaults to `MODEL_REF`. `--components` and `--recordsets` limit the run.
- `<out-dir>/summary.csv` has one row per RecordSet. The column `edited_since` is True when a person edited the
  RecordSet after the last logged pipeline write. This does not stop the re-bind.
- Status `rebound_with_changes` (or `exported_with_changes`) means that the export changed some cells. A person must
  look at `<out-dir>/<component>/<RecordSet>_changes.txt`. These cells count as pipeline-owned in the next replay.
- For the components that `upload_recordsets.py` writes (not ProjectView or PersonView), the script replays the
  RecordSet history before it binds. If the replayed state differs from the stored latest version, the status is
  `needs_review` (`would_need_review` in a dry run). Nothing is bound. A curator sets the cells in
  `<out-dir>/<component>/<RecordSet>_replay_differs.txt` to the expected values in Curator. Then rerun with
  `--recordsets <RecordSet>`.
- `--accept-stored <RecordSet> ...` binds despite the differences, when the stored values are right. The pipeline then
  owns these cells.
- `check_failed` means that the export is done but a step after it failed. The binding stays.
- `--execute` needs `--write-log-table` and `--removals-table`.
- Exit status is 1 when a row has the status `failed`, `locked`, `retry`, `needs_review` or `check_failed`.
