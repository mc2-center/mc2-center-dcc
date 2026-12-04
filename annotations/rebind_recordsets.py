"""
rebind_recordsets.py

The recurring schema re-bind step. After a data-models release, and after the pin
``portal_tables/model_contract.MODEL_REF`` moves, every RecordSet that the DCC
sync reads must be bound to the new JSON Schema version
``MC2Center-<Component>-<version>``. Binding alone does not re-validate the
stored data. This script binds the new version, then makes one logged Grid export
of the same data, so Synapse validates the data against the new schema.

The RecordSets are found as the sync finds them: for each grant project
(``merge_tables.list_grant_projects``), the PublicationView, DatasetView,
ToolView and EducationalResource RecordSets, and the three admin RecordSets
(GrantView, ProjectView, PersonView). A project listed twice is processed once.
A project without a RecordSet for a component is skipped.

Per RecordSet the script reads the schema binding and the latest version, then
decides:

- ``already_bound``: the target schema is bound, and a version was validated
  against it. Nothing to do.
- ``export_only``: the target schema is bound, but the binding is newer than the
  latest version (a run died between the bind and the export, or a person bound
  it by hand). Only the export is missing.
- ``rebind``: another schema version, another schema, or no schema is bound.

A dry run (the default) writes nothing and reports ``would_rebind`` or
``would_export``. With ``--write-log-table`` it also reports ``edited_since``:
True when the latest version is not the newest logged pipeline version, which
means a person edited the RecordSet after the last pipeline write.

``--execute`` needs ``--write-log-table`` and ``--removals-table``. Per RecordSet
it refuses while another run holds the write-log lock (``locked``) and recovers
a version of a dead run (``recover_pending``). For the components that
``upload_recordsets.py`` can write (``UPLOAD_COMPONENTS``) it then replays the
history of the RecordSet as the upload does and compares the replayed state
with the stored latest version. The logged export has base = the latest version,
so the pipeline would take over every cell where the two differ (for example the
value of a stale Grid session that overwrote a curator edit). If they differ, the
status is ``needs_review``: nothing is bound or exported, the differences go to
``<out-dir>/<component>/<rs_id>_replay_differs.txt`` and ``replay_differs``
counts them. A curator sets those cells to the expected values in Curator, then
a run with ``--recordsets <rs_id>`` binds the RecordSet. If the stored values
are right, ``--accept-stored <rs_id>`` binds it despite the differences. ProjectView
and PersonView have no replay check: no upload writes them, so the export cannot
take anything away. If they do not differ, the script binds the schema (for ``rebind``), then makes one
logged Grid export (``write_logged``, base = the latest version). If the export
fails and another schema was bound before, that binding is restored. With no
schema bound before, the target stays bound and a rerun finds the RecordSet as
``export_only``. An edit made after the last pipeline write does not stop the
re-bind; it is recorded in the ``edited_since`` column.

A dry run makes the replay check too (read-only) when both tables are given. It
then reports ``would_need_review`` for a RecordSet that differs.

After the export the script reads the version before it and the new version, and
compares them. Equal data gives ``rebound`` (``exported`` for ``export_only``).
A difference gives ``rebound_with_changes`` (``exported_with_changes``), writes
the lines to ``<out-dir>/<component>/<rs_id>_changes.txt`` and counts them in
``changed_cells``. Synapse validation results, when there are any, go to
``<out-dir>/<component>/<rs_id>_validation.csv`` (``invalid_rows`` counts them).

``--recordsets`` limits a run to some RecordSet IDs (for a retry). An ID that
discovery does not find is an error.

If a step after the export fails, the status is ``check_failed`` (the export is
done and the binding stays).

Output: ``<out-dir>/summary.csv``, one row per RecordSet. The exit status is 1
when a row has the status ``failed``, ``locked``, ``retry``, ``needs_review`` or
``check_failed``, else 0.

author: orion.banks
"""

import argparse
import logging
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd

# removed when the mc2dcc package (CLI consolidation plan) lands
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "portal_tables"))
import merge_tables
import model_contract
import recordsets
import utils

logger = logging.getLogger(__name__)

GRANT_COMPONENTS = ["PublicationView", "DatasetView", "ToolView", "EducationalResource"]
ADMIN_VIEWS = list(utils.ADMIN_COMPONENTS.items())  # [("grant", "GrantView"), ...]
# The components that annotations/upload_recordsets.py can write: its --component choices. Keep this list equal to them.
UPLOAD_COMPONENTS = ["PublicationView", "DatasetView", "ToolView", "EducationalResource", "GrantView"]
ALL_COMPONENTS = GRANT_COMPONENTS + [component for _, component in ADMIN_VIEWS]
NEEDS_ATTENTION = frozenset({"failed", "locked", "retry", "needs_review", "check_failed"})
PROCESS_START = pd.Timestamp.now(tz="UTC")  # a pending row of our runId older than this is not ours
SUMMARY_COLUMNS = ["component", "project", "recordset", "latest", "bound", "target", "edited_since", "status",
                   "new_version", "replay_differs", "changed_cells", "invalid_rows", "message"]


def get_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.strip().split("\n")[0])
    parser.add_argument("--schema-version", default=model_contract.MODEL_REF.lstrip("v"),
                        help="schema version to bind, X.Y.Z; default: %(default)s (model_contract.MODEL_REF)")
    parser.add_argument("--components", nargs="+", choices=ALL_COMPONENTS, default=ALL_COMPONENTS,
                        help="components to re-bind; default: all")
    parser.add_argument("--recordsets", nargs="+", metavar="synID", help="only these RecordSet IDs (for a retry)")
    parser.add_argument("--accept-stored", nargs="+", metavar="synID",
                        help="RecordSet IDs whose stored values are right: a replay difference does not stop the re-bind")
    parser.add_argument("--write-log-table", help="Synapse ID of the write-log table; required with --execute")
    parser.add_argument("--removals-table", help="Synapse ID of the removals table; required with --execute")
    parser.add_argument("--cache-dir", default=str(recordsets.DEFAULT_CACHE_DIR),
                        help="on-disk cache of downloaded RecordSet versions (immutable); default: %(default)s")
    parser.add_argument("--execute", action="store_true", help="write to Synapse; the default is a dry run")
    parser.add_argument("--run-id", default=recordsets.new_run_id("rebind-"),
                        help="write-log run ID; default: rebind- plus a timestamp")
    parser.add_argument("--out-dir", help="default: output/rebind/<run-id>")
    args = parser.parse_args(argv)
    if args.execute and not (args.write_log_table and args.removals_table):
        parser.error("--execute needs --write-log-table and --removals-table")
    args.out_dir = Path(args.out_dir or Path("output") / "rebind" / args.run_id)
    return args


def discover(syn, components) -> tuple[list[dict], list[dict], int]:
    """``(found, errors, missing)`` as the sync reads them.

    ``found`` is ``[{component, project, recordset}, ...]``, ``errors`` the summary rows of admin RecordSets that
    do not exist (logged here), ``missing`` the number of project/component pairs without a RecordSet.
    """
    found, errors, missing = [], [], 0
    wanted = [c for c in GRANT_COMPONENTS if c in components]
    if wanted:
        for project in dict.fromkeys(merge_tables.list_grant_projects(syn)):
            for component in wanted:
                _, rs_id = merge_tables.find_component_recordset(syn, project, component)
                if rs_id is None:
                    missing += 1
                    logger.info("%s: no %s RecordSet; skipped", project, component)
                    continue
                found.append({"component": component, "project": project, "recordset": rs_id})
    for resource, component in ADMIN_VIEWS:
        if component not in components:
            continue
        try:
            found.append({"component": component, "project": "admin",
                          "recordset": utils.find_admin_recordset(syn, resource)})
        except LookupError as err:
            logger.error("%s: %s", component, err)
            errors.append({"component": component, "project": "admin", "recordset": "", "status": "failed",
                           "message": str(err)})
    return found, errors, missing


def _bound_after_version(syn, rs_id, version, bound_on) -> bool:
    """True when the schema binding was created after RecordSet ``version``, so nothing validated that version against it."""
    if pd.isna(bound_on):
        return False
    _, modified_on = recordsets.recordset_version_meta(syn, rs_id, version)
    return bool(pd.notna(modified_on) and modified_on <= bound_on)


def _edited_since(write_log, rs_id, latest, recovered=None):
    """True when ``latest`` is not the newest logged pipeline version; blank when nothing is logged."""
    logged = {**write_log.pipeline_map(rs_id), **(recovered or {})} if write_log is not None else {}
    return (latest != max(logged)) if logged else ""


def _rebind_and_export(syn, rs_id, bound, target, action, write_log, run_id, principal, rows, latest) -> list[int]:
    """Bind ``target`` (for ``rebind``), then re-validate with one logged export. On failure restore the old binding."""
    if action == "rebind":
        recordsets.bind_schema(syn, rs_id, target)
    try:
        created = recordsets.write_logged(syn, rs_id, None, write_log, run_id, principal, rows, latest,
                                          retry_note="rerun annotations/rebind_recordsets.py")
        if not created:
            raise RuntimeError("the re-validating export created no version")
        return created
    except BaseException:
        if bound and bound != target:
            try:
                recordsets.bind_schema(syn, rs_id, bound)
            except Exception:
                logger.exception("%s: could not restore the schema binding %s", rs_id, bound)
        raise


def _replay_differences(syn, rs_id, write_log, removals, recovered, latest, key, component, cache_dir):
    """``(problems, stored latest frame)``: the replayed state compared with the stored latest version.

    The replay is the one ``upload_recordsets.py`` makes. Raises ``ValueError`` when the write log is
    ahead of the RecordSet.
    """
    list_cols, set_like = recordsets.list_columns(component), recordsets.set_like_columns(component)
    log_map = {**write_log.pipeline_map(rs_id), **recovered}
    if log_map and latest < max(log_map):
        raise ValueError(f"write log has v{max(log_map)} but {rs_id} is at v{latest}")
    versions = [(v, recordsets.read_recordset(  # only a version below the latest is cached
        syn, rs_id, version=v, cache_dir=cache_dir if v < latest else None, list_cols=list_cols))
        for v in range(1, latest + 1)]
    current = versions[-1][1]
    removal_versions = write_log.removal_versions(rs_id) | set(getattr(recovered, "removal", ()))
    removed = recordsets.removed_keys(versions, {v: log_map[v] for v in removal_versions if v in log_map}, key)
    restored = removals.restored(rs_id, removed)
    state, _, _ = recordsets.replay(versions, log_map, key, set_like, removal_versions, restored)
    stored = recordsets.schema_columns(component) | set(key)
    only = lambda df: df[[c for c in df.columns if c in stored]]  # noqa: E731
    return recordsets.differences(only(state), only(current), key, set_like), current


def process_recordset(syn, entry, args, write_log, removals, principal) -> dict:
    """Re-bind one RecordSet. Returns its summary row (a dict with a ``status``)."""
    component, rs_id = entry["component"], entry["recordset"]
    target = f"MC2Center-{component}-{args.schema_version}"
    row = {**entry, "target": target, "status": "", "message": ""}
    bound, bound_on = recordsets.schema_binding(syn, rs_id)
    latest, upsert_keys = recordsets.recordset_info(syn, rs_id)
    row.update(latest=latest, bound=bound or "")
    if bound == target and not _bound_after_version(syn, rs_id, latest, bound_on):
        row.update(status="already_bound", edited_since=_edited_since(write_log, rs_id, latest))
        return row
    action = "export_only" if bound == target else "rebind"
    checked = args.execute or (write_log is not None and removals is not None)  # the write log is read
    replay = checked and component in UPLOAD_COMPONENTS  # only an upload can take cells away from the stored version
    accepted = rs_id in (args.accept_stored or ())
    note = ""

    if args.execute:
        locked = recordsets.lock_message(write_log, rs_id, args.run_id, PROCESS_START)
        if locked:
            row.update(status="locked", message=f"{locked}; skipped")
            return row
    recovered = {}
    if checked:
        recovered = recordsets.recover_pending(syn, rs_id, write_log, latest, record=args.execute,
                                               skip_younger_than=recordsets.LOCK_HOURS,
                                               fresh=not args.execute)  # the lock check just read the log
    row["edited_since"] = _edited_since(write_log, rs_id, latest, recovered)
    if checked and not upsert_keys:
        row.update(status="failed", message=f"{rs_id} has no upsert key; nothing written")
        return row
    out = args.out_dir / component
    before = None
    if replay:
        try:
            problems, before = _replay_differences(syn, rs_id, write_log, removals, recovered, latest, upsert_keys,
                                                   component, args.cache_dir)
        except ValueError as err:
            row.update(status="failed", message=str(err))
            return row
        if problems:
            out.mkdir(parents=True, exist_ok=True)
            (out / f"{rs_id}_replay_differs.txt").write_text("\n".join(problems) + "\n", encoding="utf-8")
            row["replay_differs"] = len(problems)
            if not accepted:
                row.update(
                    status="needs_review" if args.execute else "would_need_review",
                    message=(f"the replayed state differs from v{latest} in {len(problems)} cell(s) "
                             f"({rs_id}_replay_differs.txt); nothing bound or exported; a curator opens the RecordSet "
                             f"in Curator, sets each listed cell to its expected value and saves; then rerun with "
                             f"--recordsets {rs_id}; if the stored value is right, rerun with --accept-stored {rs_id}"))
                return row
            note = (f"{'accepted' if args.execute else 'would accept'} the stored values in {len(problems)} cell(s) "
                    f"(see {rs_id}_replay_differs.txt); the pipeline "
                    f"{'now owns' if args.execute else 'would own'} them")

    if not args.execute:
        row.update(status="would_rebind" if action == "rebind" else "would_export", message=note)
        return row
    if before is None:  # no replay: read the stored latest version for the row count and the after-check
        before = recordsets.read_recordset(syn, rs_id, version=latest, list_cols=recordsets.list_columns(component))

    try:
        created = _rebind_and_export(syn, rs_id, bound, target, action, write_log, args.run_id, principal,
                                     len(before), latest)
    except recordsets.WriteRefused as refused:
        row.update(status=refused.status, message=refused.message)
        return row
    except Exception as err:
        logger.exception("%s: re-bind failed", rs_id)
        row.update(status="failed", message=repr(err))
        return row

    row["new_version"] = new_version = created[-1]
    changes_written = False
    try:  # the export is done: a failure here is reported, the binding stays
        list_cols = recordsets.list_columns(component)
        after = recordsets.read_recordset(syn, rs_id, version=new_version, list_cols=list_cols)
        problems = recordsets.differences(before, after, upsert_keys, recordsets.set_like_columns(component))
        out.mkdir(parents=True, exist_ok=True)
        if problems:
            (out / f"{rs_id}_changes.txt").write_text("\n".join(problems) + "\n", encoding="utf-8")
            changes_written = True
        keys = [recordsets._key_of(r, upsert_keys) for r in after.to_dict("records")]
        with tempfile.TemporaryDirectory() as download:
            validation = recordsets.get_validation(syn, rs_id, new_version, download, keys)
        if validation is not None:
            validation.to_csv(out / f"{rs_id}_validation.csv", index=False)
            row["invalid_rows"] = int((~validation["is_valid"].astype(str).str.lower().eq("true")).sum())
    except Exception as err:
        logger.exception("%s: the check after the export failed", rs_id)
        text = f"exported v{new_version}, but the check failed: {err!r}"
        if changes_written:
            text += f"; {rs_id}_changes.txt was written"
        row.update(status="check_failed", message="; ".join(filter(None, [note, text])))
        return row
    done = "rebound" if action == "rebind" else "exported"
    if problems:
        row.update(status=f"{done}_with_changes", changed_cells=len(problems), message="; ".join(filter(None, [
            note, f"v{new_version} differs from v{latest}: see {rs_id}_changes.txt; a person must check it"])))
    else:
        row.update(status=done, message=note)
    return row


def main(argv=None, syn=None):
    args = get_args(argv)
    syn = syn or utils.syn_login()
    write_log = recordsets.SynapseTableWriteLog(syn, args.write_log_table) if args.write_log_table else None
    removals = recordsets.SynapseTableRemovals(syn, args.removals_table) if args.removals_table else None
    principal = recordsets.principal_id(syn) if args.execute else ""
    print(f"Run {args.run_id}: {'EXECUTE' if args.execute else 'dry run'}, schema version {args.schema_version}")

    entries, rows, missing = discover(syn, args.components)
    logger.info("no_recordset: %d (project/component pairs without a RecordSet)", missing)
    if args.recordsets:
        known = {e["recordset"] for e in entries}
        for rs_id in args.recordsets:
            if rs_id not in known:
                logger.error("%s: not found by discovery; not processed", rs_id)
                rows.append({"component": "", "project": "", "recordset": rs_id, "status": "failed",
                             "message": "not found by discovery; not processed"})
        entries = [e for e in entries if e["recordset"] in args.recordsets]
    for rs_id in args.accept_stored or ():
        if rs_id not in {e["recordset"] for e in entries}:
            logger.warning("--accept-stored %s: not processed in this run", rs_id)
    for entry in entries:
        try:
            row = process_recordset(syn, entry, args, write_log, removals, principal)
        except Exception as err:  # one RecordSet's failure must not stop the others
            logger.exception("RecordSet %s failed", entry["recordset"])
            row = {**entry, "status": "failed", "message": repr(err)}
        logger.info("%s %s (%s): %s %s", row["component"], row["recordset"], row["project"], row["status"],
                    row.get("message", ""))
        rows.append(row)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    records = [{c: row.get(c, "") for c in SUMMARY_COLUMNS} for row in rows]
    summary = pd.DataFrame(records, columns=SUMMARY_COLUMNS)
    summary.to_csv(args.out_dir / "summary.csv", index=False)
    for status, count in summary["status"].value_counts().items():
        print(f"{status}: {count}")
    return 1 if summary["status"].isin(NEEDS_ATTENTION).any() else 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    sys.exit(main())
