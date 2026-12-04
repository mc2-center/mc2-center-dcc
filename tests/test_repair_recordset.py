"""annotations/repair_recordset.py with every Synapse call stubbed."""
from unittest import mock

import pandas as pd
import pytest

from conftest import load_script
from fakes import FakeRS, assert_nothing_written

cmd = load_script("annotations/repair_recordset.py", "repair_recordset")
pytestmark = pytest.mark.usefixtures("synapse_tables")

K, LIST = "PublicationViewId", "PublicationAuthors"
# v1: one doubled-quote cell (Grid's export of M"ockl L), one fine list cell, one empty
V1 = (
    f"{K},PublicationTitle,{LIST}\n"
    '1,First,"[""M""""ockl L"",""Lee K""]"\n'
    '2,Second,"[""Ng P""]"\n'
    "3,Third,\n"
)
FIX_OK = ("key,column,value\n" f'1,{LIST},"[""Möckl L"",""Lee K""]"\n')


def fake_rs(log):
    return FakeRS([V1], [K], log=log)


def run(tmp_path, fake, fixes=FIX_OK, execute=False, log=None):
    (tmp_path / "fixes.csv").write_text(fixes, encoding="utf-8")
    argv = ["--recordset", "synRS", "--component", "PublicationView", "--fixes", str(tmp_path / "fixes.csv"),
            "--write-log-table", "synLOG", "--report-dir", str(tmp_path / "rep"), "--run-id", "dcc-repair-1"]
    if execute:
        argv.append("--execute")
    with mock.patch.object(cmd.recordsets, "recordset_info", fake.info), \
         mock.patch.object(cmd.recordsets, "_download_version_file", fake.download), \
         mock.patch.object(cmd.recordsets, "read_recordset", fake.read), \
         mock.patch.object(cmd.recordsets, "store_new_version", fake.store), \
         mock.patch.object(cmd.recordsets, "export_via_grid", fake.export), \
         mock.patch.object(cmd.recordsets, "recordset_version_meta", fake.meta), \
         mock.patch.object(cmd.recordsets, "principal_id", lambda syn: "42"):
        return cmd.main(argv, syn=object())


def test_find_broken_detects_the_doubled_quote_cell():
    import csv
    import io

    rows = list(csv.DictReader(io.StringIO(V1, newline="")))
    broken = cmd.find_broken(rows, [K], {LIST})
    assert [(b["key"], b["column"]) for b in broken] == [("1", LIST)]
    assert broken[0]["value"] == '["M""ockl L","Lee K"]'


def test_dry_run_writes_nothing_and_reports(tmp_path, log, capsys):
    fake = fake_rs(log)
    assert run(tmp_path, fake, log=log) == 0
    assert "dry run: 1 broken cells, 1 fixes; nothing written" in capsys.readouterr().out
    assert_nothing_written(fake, log)
    rep = tmp_path / "rep"
    assert (rep / "broken_cells.csv").read_text().splitlines()[0] == "key,column,raw_value"
    assert "Möckl L" in (rep / "corrected.csv").read_text(encoding="utf-8")
    assert (rep / "changes.csv").exists()


def test_reads_the_write_log_once_before_recovery(tmp_path, log):
    fake = fake_rs(log)
    with mock.patch.object(log, "refresh", wraps=log.refresh) as refresh:
        run(tmp_path, fake, log=log)
    assert refresh.call_count == 1


def test_dry_run_does_not_recover_an_aged_pending_row(tmp_path, log):
    log.start("synRS", 1, "dcc-repair-dead", "42")
    log.rows[0]["writtenOn"] = pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=3)
    before = list(log.rows)
    fake = fake_rs(log)
    assert run(tmp_path, fake, log=log) == 0
    assert_nothing_written(fake)
    assert log.rows == before  # an execute run would log the row ``aborted``


def test_refuses_a_broken_cell_without_a_fix(tmp_path, log, capsys):
    fake = fake_rs(log)
    assert run(tmp_path, fake, fixes=f"key,column,value\n2,{LIST},\"[\"\"Ng Q\"\"]\"\n", log=log) == 1
    assert "has no fix" in capsys.readouterr().out and len(fake.versions) == 1


def test_refuses_a_fix_value_containing_a_quote_or_backslash(tmp_path, log, capsys):
    fake = fake_rs(log)
    bad = 'key,column,value\n1,%s,"[""M\\""ockl L""]"\n' % LIST  # JSON-escaped quote inside the item
    assert run(tmp_path, fake, fixes=bad, log=log) == 1
    assert "contains" in capsys.readouterr().out and len(fake.versions) == 1


def test_refuses_a_fix_for_a_missing_row(tmp_path, log, capsys):
    fake = fake_rs(log)
    fixes = FIX_OK + f'9,{LIST},"[""A""]"\n'
    assert run(tmp_path, fake, fixes=fixes, log=log) == 1
    assert "no such row" in capsys.readouterr().out


def test_a_fix_for_a_healthy_cell_is_allowed(tmp_path, log, capsys):
    fake = fake_rs(log)
    fixes = FIX_OK + f'2,{LIST},"[""Ng Q""]"\n'
    assert run(tmp_path, fake, fixes=fixes, log=log) == 0
    assert "1 broken cells, 2 fixes" in capsys.readouterr().out


def test_locked_recordset_is_reported_locked(tmp_path, log, capsys):
    log.start("synRS", 1, "dcc-removal-other", "7")
    fake = fake_rs(log)
    assert run(tmp_path, fake, log=log, execute=True) == 1
    out = capsys.readouterr().out
    assert "synRS: locked " in out and "dcc-removal-other" in out
    assert_nothing_written(fake)


def test_execute_logs_start_store_record_export_finish_and_matches(tmp_path, log, capsys):
    fake = fake_rs(log)
    assert run(tmp_path, fake, log=log, execute=True) == 0
    assert "repaired 1 cells in v2 (re-validated in v3); matches the corrected file" in capsys.readouterr().out
    assert fake.events == [("store", ["pending"]), ("export", None)]
    rows = log._read("synRS")
    assert rows["status"].tolist() == ["pending", "written", "written", "done"]
    assert rows["version"].dropna().tolist() == [2, 3]
    assert rows["baseVersion"].tolist() == [1, 1, 2, 1]  # store: base = version read; export: base = store
    assert log.pipeline_map("synRS") == {2: 1, 3: 2} and log.unresolved_pending("synRS") == []
    stored = fake.versions[1]
    assert '"Möckl L"' in stored and "Ng P" in stored and "\n3,Third,\n" in stored.replace("\r\n", "\n")


def test_execute_aborts_the_pending_row_when_the_store_fails(tmp_path, log):
    fake = fake_rs(log)

    def boom(syn, rs_id, path):
        raise RuntimeError("store failed")
    fake.store = boom
    assert run(tmp_path, fake, log=log, execute=True) == 1
    assert log._read("synRS")["status"].tolist() == ["pending", "aborted"]


def test_a_stored_version_that_differs_from_the_corrected_file_is_reported(tmp_path, log, capsys):
    fake = fake_rs(log)
    fake.export = lambda syn, rs_id, on_version=None, **kw: (fake.versions.append(V1), on_version(len(fake.versions)))
    assert run(tmp_path, fake, log=log, execute=True) == 1
    out = capsys.readouterr().out
    assert "synRS: mismatch stored v2, exported v3, but the final version differs from the corrected file" in out
    assert log._read("synRS")["status"].tolist() == ["pending", "written", "written", "done"]


def test_a_recordset_that_moved_before_the_write_is_not_written(tmp_path, log, capsys):
    fake = fake_rs(log)
    info = fake.info

    def moved(syn, rs_id):  # another version lands once our pending row is logged
        if log.rows and len(fake.versions) == 1:
            fake.versions.append(V1)
        return info(syn, rs_id)
    fake.info = moved
    assert run(tmp_path, fake, log=log, execute=True) == 1
    assert ("synRS: retry synRS moved from v1 to v2 before the write; nothing written, rerun"
            in capsys.readouterr().out)
    assert fake.events == [] and len(fake.versions) == 2  # only the foreign version; nothing stored or exported
    assert log._read("synRS")["status"].tolist() == ["pending", "aborted"]


def test_an_earlier_pending_row_of_another_run_aborts_our_row_and_stops_the_write(tmp_path, log, capsys):
    fake = fake_rs(log)
    # another run's earlier row appears after the pre-check, once our own pending row is logged
    with mock.patch.object(type(log), "earlier_pending", lambda self, rs_id, run_id, now=None: "dcc-other-1"):
        assert run(tmp_path, fake, log=log, execute=True) == 1
    assert "synRS: locked run dcc-other-1 started its write first; skipped" in capsys.readouterr().out
    assert_nothing_written(fake)
    assert log._read("synRS")["status"].tolist() == ["pending", "aborted"]
