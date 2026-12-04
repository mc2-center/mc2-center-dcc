"""annotations/rebind_recordsets.py with every Synapse call stubbed."""
import csv
from contextlib import ExitStack
from unittest import mock

import pandas as pd
import pytest

import recordsets as rs
from conftest import load_script
from fakes import FakeRS, FakeSynapse, assert_nothing_written

cmd = load_script("annotations/rebind_recordsets.py", "rebind_recordsets")
pytestmark = pytest.mark.usefixtures("synapse_tables")

K = "PublicationViewId"
OLD = "MC2Center-PublicationView-14.1.2"
NEW = "MC2Center-PublicationView-14.1.3"
PAST = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=1)
FUTURE = pd.Timestamp.now(tz="UTC") + pd.Timedelta(hours=1)


def frame(*rows):
    return pd.DataFrame(list(rows), columns=[K, "PublicationTitle"])


V1 = frame(["a", "T1"], ["b", "T2"])


class World:
    """Synapse stand-in: grant projects, their RecordSets, admin RecordSets, schema bindings."""

    def __init__(self, log, **fakes):
        self.fs = FakeSynapse(log=log, **fakes)
        self.projects = []
        self.found = {}   # (project, component) -> RecordSet ID
        self.admin = {}   # resource -> RecordSet ID
        self.binding = {rs_id: (None, pd.NaT) for rs_id in fakes}
        self.binds = []   # (rs_id, uri), every bind call
        self.log = log

    def schema_binding(self, syn, rs_id):
        return self.binding[rs_id]

    def bind_schema(self, syn, rs_id, uri):
        self.binds.append((rs_id, uri))
        self.binding[rs_id] = (uri, pd.Timestamp.now(tz="UTC"))

    def admin_lookup(self, syn, resource):
        if resource not in self.admin:
            raise LookupError(f"no {resource}")
        return self.admin[resource]

    def patches(self):
        fs, stack = self.fs, ExitStack()
        for obj, name, value in [
            (cmd.merge_tables, "list_grant_projects", lambda syn: list(self.projects)),
            (cmd.merge_tables, "find_component_recordset",
             lambda syn, p, c: ("synF", self.found.get((p, c)))),
            (cmd.utils, "find_admin_recordset", self.admin_lookup),
            (rs, "schema_binding", self.schema_binding),
            (rs, "bind_schema", self.bind_schema),
            (rs, "recordset_info", fs.info),
            (rs, "read_recordset", fs.read),
            (rs, "export_via_grid", fs.export),
            (rs, "recordset_version_meta", fs.meta),
            (rs, "get_validation", fs.validation),
            (rs, "principal_id", lambda syn: "42"),
        ]:
            stack.enter_context(mock.patch.object(obj, name, value))
        return stack

    def run(self, tmp_path, *argv, execute=False, log_table=True):
        args = ["--out-dir", str(tmp_path / "out"), "--run-id", "rebind-1", *argv]
        if log_table:
            args += ["--write-log-table", "synLOG", "--removals-table", "synREM"]
        if execute:
            args.append("--execute")
        with self.patches():
            return cmd.main(args, syn=object())


def world(log, versions=None, **extra):
    w = World(log, synRS=FakeRS(versions or [V1], [K], log=log), **extra)
    w.projects = ["synP1"]
    w.found = {("synP1", "PublicationView"): "synRS"}
    return w


def summary(tmp_path):
    with open(tmp_path / "out" / "summary.csv", newline="") as f:
        return list(csv.DictReader(f))


PUB = ["--components", "PublicationView"]


def test_discovery_covers_projects_components_and_admin(log):
    w = world(log)
    w.projects = ["synP1", "synP1", "synP2"]
    w.found = {("synP1", c): f"rs-{c}" for c in cmd.GRANT_COMPONENTS}
    w.found[("synP2", "ToolView")] = "rs-P2-tool"  # synP2 has no other RecordSet
    w.admin = {"grant": "a1", "project": "a2", "people": "a3"}
    with w.patches():
        entries, errors, missing = cmd.discover(object(), cmd.ALL_COMPONENTS)
    assert [(e["component"], e["project"]) for e in entries].count(("PublicationView", "synP1")) == 1
    assert len(entries) == 4 + 1 + 3 and errors == [] and missing == 3  # synP2 lacks three components
    assert {e["recordset"] for e in entries if e["project"] == "admin"} == {"a1", "a2", "a3"}
    assert {e["component"] for e in entries if e["project"] == "admin"} == {"GrantView", "ProjectView", "PersonView"}


def test_discovery_components_filter(log):
    w = world(log)
    w.found[("synP1", "ToolView")] = "rsT"
    w.admin = {"grant": "a1"}
    with w.patches():
        entries, _, _ = cmd.discover(object(), ["ToolView", "GrantView"])
    assert [(e["component"], e["recordset"]) for e in entries] == [("ToolView", "rsT"), ("GrantView", "a1")]


def test_recordsets_filter_and_unknown_id(tmp_path, log):
    w = world(log)
    w.fs.rs["synOther"] = FakeRS([V1], [K], log=log)
    w.binding["synOther"] = (None, pd.NaT)
    w.found[("synP1", "ToolView")] = "synOther"
    code = w.run(tmp_path, "--recordsets", "synRS", "synNope", "--components", "PublicationView", "ToolView")
    rows = {r["recordset"]: r for r in summary(tmp_path)}
    assert set(rows) == {"synRS", "synNope"} and rows["synNope"]["status"] == "failed"
    assert rows["synRS"]["status"] == "would_rebind" and code == 1


@pytest.mark.parametrize("binding, status", [
    ((OLD, PAST), "would_rebind"),
    ((NEW, PAST), "already_bound"),
    ((NEW, FUTURE), "would_export"),
    ((None, pd.NaT), "would_rebind"),
])
def test_decision_in_a_dry_run(tmp_path, log, binding, status):
    w = world(log)
    w.binding["synRS"] = binding
    assert w.run(tmp_path, *PUB) == 0
    row = summary(tmp_path)[0]
    assert row["status"] == status and row["target"] == NEW and row["latest"] == "1"
    assert_nothing_written(w.fs.rs["synRS"], log)
    assert w.binds == []


def test_dry_run_reports_edited_since(tmp_path, log):
    w = world(log, versions=[V1, V1, V1])
    log.record("synRS", 2, "r0", 2, base=1, principal="42")
    w.run(tmp_path, *PUB)
    assert summary(tmp_path)[0]["edited_since"] == "True"
    assert len(w.fs.rs["synRS"].versions) == 3 and w.binds == []


def test_dry_run_without_a_write_log_leaves_edited_since_blank(tmp_path, log):
    w = world(log)
    w.run(tmp_path, *PUB, log_table=False)
    assert summary(tmp_path)[0]["edited_since"] == ""


def test_execute_binds_then_exports_with_base_latest(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    assert w.run(tmp_path, *PUB, execute=True) == 0
    row = summary(tmp_path)[0]
    assert row["status"] == "rebound" and row["new_version"] == "2" and row["changed_cells"] == ""
    assert w.binds == [("synRS", NEW)]
    assert w.fs.rs["synRS"].events == [("export", None)]
    assert log._read("synRS")["status"].tolist() == ["pending", "written", "done"]
    assert log.pipeline_map("synRS") == {2: 1}
    assert not (tmp_path / "out" / "PublicationView" / "synRS_changes.txt").exists()


def test_execute_rebinds_an_edited_recordset(tmp_path, log):
    w = world(log, versions=[V1, V1, V1])
    w.binding["synRS"] = (OLD, PAST)
    log.record("synRS", 2, "r0", 2, base=1, principal="42")
    assert w.run(tmp_path, *PUB, execute=True) == 0
    row = summary(tmp_path)[0]
    assert row["status"] == "rebound" and row["edited_since"] == "True" and row["new_version"] == "4"
    assert log.pipeline_map("synRS")[4] == 3


def test_execute_export_only(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (NEW, FUTURE)
    w.run(tmp_path, *PUB, execute=True)
    assert summary(tmp_path)[0]["status"] == "exported" and w.binds == []


def test_execute_already_bound_writes_nothing(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (NEW, PAST)
    w.run(tmp_path, *PUB, execute=True)
    assert summary(tmp_path)[0]["status"] == "already_bound"
    assert_nothing_written(w.fs.rs["synRS"], log)


def test_execute_reads_the_write_log_once_before_the_write(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    events = []
    with mock.patch.object(log, "refresh", side_effect=lambda rs_id: events.append("refresh")), \
            mock.patch.object(log, "start", side_effect=lambda *a: events.append("start")):
        w.run(tmp_path, *PUB, execute=True)
    assert events[:2] == ["refresh", "start"]


def two_recordsets(log):
    w = World(log, synBad=FakeRS([V1], [K], log=log), synGood=FakeRS([V1], [K], log=log))
    w.projects = ["synP1", "synP2"]
    w.found = {("synP1", "PublicationView"): "synBad", ("synP2", "PublicationView"): "synGood"}
    w.binding = {"synBad": (OLD, PAST), "synGood": (OLD, PAST)}
    return w


def test_failed_export_restores_the_binding_and_continues(tmp_path, log):
    w = two_recordsets(log)
    def boom(syn, rs_id, on_version=None, **kw):
        raise RuntimeError("grid down")

    w.fs.rs["synBad"].export = boom
    assert w.run(tmp_path, *PUB, execute=True) == 1
    rows = {r["recordset"]: r for r in summary(tmp_path)}
    assert rows["synBad"]["status"] == "failed" and "grid down" in rows["synBad"]["message"]
    assert w.binding["synBad"][0] == OLD  # restored
    assert w.binds[:2] == [("synBad", NEW), ("synBad", OLD)]
    assert rows["synGood"]["status"] == "rebound" and w.binding["synGood"][0] == NEW
    assert log._read("synBad")["status"].tolist() == ["pending", "aborted"]


def test_refused_write_gives_the_refusal_status_and_restores(tmp_path, log):
    w = world(log, versions=[V1])
    w.binding["synRS"] = (OLD, PAST)
    fake = w.fs.rs["synRS"]
    original = fake.info
    calls = []

    def moving_info(syn, rs_id):  # the RecordSet moves between the first reads and the lock check
        calls.append(1)
        if len(calls) > 1:
            fake.versions.append(V1)
        return original(syn, rs_id)

    fake.info = moving_info
    assert w.run(tmp_path, *PUB, execute=True) == 1
    row = summary(tmp_path)[0]
    assert row["status"] == "retry" and "moved" in row["message"]
    assert w.binding["synRS"][0] == OLD and fake.events == []


def test_another_runs_pending_row_locks(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    log.start("synRS", 1, "other-run", "7")
    assert w.run(tmp_path, *PUB, execute=True) == 1
    assert summary(tmp_path)[0]["status"] == "locked" and w.binds == []


def test_changed_cell_after_the_export_is_reported(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    fake = w.fs.rs["synRS"]

    def changing(syn, rs_id, on_version=None, **kw):
        fake.events.append(("export", None))
        changed = fake.versions[-1].copy()
        changed.loc[0, "PublicationTitle"] = "CHANGED"
        fake.versions.append(changed)
        on_version(len(fake.versions))
        return [len(fake.versions)]

    fake.export = changing
    w.run(tmp_path, *PUB, execute=True)
    row = summary(tmp_path)[0]
    assert row["status"] == "rebound_with_changes" and row["changed_cells"] == "1"
    text = (tmp_path / "out" / "PublicationView" / "synRS_changes.txt").read_text()
    assert "a / PublicationTitle" in text and "CHANGED" in text


def test_validation_results_are_written(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    w.fs.rs["synRS"].invalid = 1
    w.run(tmp_path, *PUB, execute=True)
    assert summary(tmp_path)[0]["invalid_rows"] == "1"
    assert (tmp_path / "out" / "PublicationView" / "synRS_validation.csv").exists()


@pytest.mark.parametrize("argv", [["--execute"], ["--execute", "--removals-table", "synREM"],
                                  ["--execute", "--write-log-table", "synLOG"]])
def test_execute_needs_both_tables(argv, capsys):
    with pytest.raises(SystemExit) as err:
        cmd.get_args(argv)
    assert err.value.code == 2 and "--removals-table" in capsys.readouterr().err


def test_default_schema_version_follows_model_ref():
    assert cmd.get_args([]).schema_version == cmd.model_contract.MODEL_REF.lstrip("v")


def stale_world(log):
    """v1 pipeline a=x, v2 curator a=y, v3 a stale Grid session restored a=x and added b=b9; log {1: 0}."""
    v1 = frame(["a", "x"])
    v2 = frame(["a", "y"])
    v3 = frame(["a", "x"], ["b", "b9"])
    w = world(log, versions=[v1, v2, v3])
    w.binding["synRS"] = (OLD, PAST)
    log.record("synRS", 1, "r0", 1, base=0, principal="42")
    return w


def test_replay_difference_needs_review_and_writes_nothing(tmp_path, log):
    w = stale_world(log)
    assert w.run(tmp_path, *PUB, execute=True) == 1
    row = summary(tmp_path)[0]
    assert row["status"] == "needs_review" and int(row["replay_differs"]) > 0
    assert w.binds == [] and w.fs.rs["synRS"].events == [] and len(w.fs.rs["synRS"].versions) == 3
    assert "a / PublicationTitle" in (tmp_path / "out" / "PublicationView" / "synRS_replay_differs.txt").read_text()
    assert "pending" not in log._read("synRS")["status"].tolist()


def test_dry_run_reports_would_need_review(tmp_path, log):
    w = stale_world(log)
    assert w.run(tmp_path, *PUB) == 0  # a dry run only reports
    row = summary(tmp_path)[0]
    assert row["status"] == "would_need_review" and int(row["replay_differs"]) > 0
    assert w.binds == [] and w.fs.rs["synRS"].events == []


def test_dry_run_without_tables_skips_the_replay_check(tmp_path, log):
    w = stale_world(log)
    w.run(tmp_path, *PUB, log_table=False)
    row = summary(tmp_path)[0]
    assert row["status"] == "would_rebind" and row["replay_differs"] == ""


def test_clean_replay_still_rebinds(tmp_path, log):
    w = world(log, versions=[V1, V1])
    w.binding["synRS"] = (OLD, PAST)
    log.record("synRS", 1, "r0", 2, base=0, principal="42")
    log.record("synRS", 2, "r0", 2, base=1, principal="42")
    assert w.run(tmp_path, *PUB, execute=True) == 0
    row = summary(tmp_path)[0]
    assert row["status"] == "rebound" and row["replay_differs"] == "" and w.binds == [("synRS", NEW)]


def test_failed_check_after_the_export_keeps_the_binding(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    w.fs.rs["synRS"].validation = lambda *a: (_ for _ in ()).throw(RuntimeError("no validation"))
    assert w.run(tmp_path, *PUB, execute=True) == 1
    row = summary(tmp_path)[0]
    assert row["status"] == "check_failed" and row["new_version"] == "2" and "no validation" in row["message"]
    assert w.binds == [("synRS", NEW)] and w.binding["synRS"][0] == NEW


def test_summary_prints_integers(tmp_path, log):
    w = two_recordsets(log)
    w.run(tmp_path, *PUB, execute=True)
    text = (tmp_path / "out" / "summary.csv").read_text()
    assert ".0" not in text.replace("14.1.3", "") and ",2," in text


def stale_in(log, key, column):
    """The stale-session history of ``stale_world``, for another component's key column."""
    cols = [key, column]
    f = lambda *r: pd.DataFrame(list(r), columns=cols)  # noqa: E731
    fake = FakeRS([f(["a", "x"]), f(["a", "y"]), f(["a", "x"], ["b", "b9"])], [key], log=log)
    w = World(log, synRS=fake)
    w.projects = []
    w.admin = {"project": "synRS", "people": "synRS", "grant": "synRS"}
    w.binding["synRS"] = ("old", PAST)
    log.record("synRS", 1, "r0", 1, base=0, principal="42")
    return w


@pytest.mark.parametrize("component, key, column", [("ProjectView", "ProjectViewId", "ProjectName"),
                                                     ("PersonView", "PersonViewId", "Email")])
def test_admin_views_without_an_upload_skip_the_replay_check(tmp_path, log, component, key, column):
    w = stale_in(log, key, column)
    assert w.run(tmp_path, "--components", component, execute=True) == 0
    row = summary(tmp_path)[0]
    assert row["status"] in ("rebound", "rebound_with_changes") and row["replay_differs"] == ""
    assert w.binds == [("synRS", f"MC2Center-{component}-14.1.3")]


def test_grant_view_keeps_the_replay_check(tmp_path, log):
    w = stale_in(log, "GrantViewId", "GrantAbstract")
    assert w.run(tmp_path, "--components", "GrantView", execute=True) == 1
    row = summary(tmp_path)[0]
    assert row["status"] == "needs_review" and int(row["replay_differs"]) > 0 and w.binds == []


def test_needs_review_message_gives_the_way_out(tmp_path, log):
    w = stale_world(log)
    w.run(tmp_path, *PUB, execute=True)
    message = summary(tmp_path)[0]["message"]
    assert "Curator" in message and "--recordsets synRS" in message and "--accept-stored synRS" in message
    assert "next upload" not in message


def test_accept_stored_rebinds_despite_differences(tmp_path, log):
    w = stale_world(log)
    assert w.run(tmp_path, *PUB, "--accept-stored", "synRS", execute=True) == 0
    row = summary(tmp_path)[0]
    assert row["status"] == "rebound" and int(row["replay_differs"]) > 0
    assert "accepted the stored values in" in row["message"] and "the pipeline now owns them" in row["message"]
    assert w.binds == [("synRS", NEW)] and w.fs.rs["synRS"].events == [("export", None)]
    assert (tmp_path / "out" / "PublicationView" / "synRS_replay_differs.txt").exists()


def test_accept_stored_in_a_dry_run(tmp_path, log):
    w = stale_world(log)
    assert w.run(tmp_path, *PUB, "--accept-stored", "synRS") == 0
    row = summary(tmp_path)[0]
    assert row["status"] == "would_rebind" and "would accept the stored values in" in row["message"]
    assert w.binds == [] and w.fs.rs["synRS"].events == []


def test_unknown_accept_stored_id_only_warns(tmp_path, log, caplog):
    w = world(log)
    with caplog.at_level("WARNING"):
        assert w.run(tmp_path, *PUB, "--accept-stored", "synNope") == 0
    assert any("synNope" in r.message for r in caplog.records)
    assert [r["recordset"] for r in summary(tmp_path)] == ["synRS"]


def test_check_failed_message_says_the_changes_file_was_written(tmp_path, log):
    w = world(log)
    w.binding["synRS"] = (OLD, PAST)
    fake = w.fs.rs["synRS"]

    def changing(syn, rs_id, on_version=None, **kw):
        changed = fake.versions[-1].copy()
        changed.loc[0, "PublicationTitle"] = "CHANGED"
        fake.versions.append(changed)
        on_version(len(fake.versions))
        return [len(fake.versions)]

    fake.export = changing
    fake.validation = lambda *a: (_ for _ in ()).throw(RuntimeError("no validation"))
    w.run(tmp_path, *PUB, execute=True)
    row = summary(tmp_path)[0]
    assert row["status"] == "check_failed" and "synRS_changes.txt was written" in row["message"]
