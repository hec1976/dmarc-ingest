#!/usr/bin/env python3
"""
Funktionelle Tests für dmarc-ingest.

Der Funktionstest fuehrt das Skript als echten Subprocess in einem temporaeren
Verzeichnis mit generierter config.ini aus und prueft die Ausgaben (NDJSON,
processed.json) sowie die Log-Ausgaben. Der Modultest laedt das Skript als
Python-Modul, um Funktionen zu pruefen, die nur im IMAP-Pfad aufgerufen werden
(Retention-Cleanup, Cache-Bereinigung).
"""

import fcntl
import gzip
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
import zipfile
import unittest.mock

REPO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO_DIR, "dmarc-ingest.py")

REPORT_TEMPLATE = """<feedback>
<report_metadata><org_name>{org}</org_name><report_id>{rid}</report_id>
<date_range><begin>1700000000</begin><end>1700086400</end></date_range></report_metadata>
<policy_published><domain>{domain}</domain><p>none</p></policy_published>
<record><row><source_ip>192.0.2.1</source_ip><count>3</count>
<policy_evaluated><disposition>none</disposition><dkim>fail</dkim><spf>pass</spf></policy_evaluated></row>
<identifiers><header_from>{domain}</header_from></identifiers>
<auth_results>
<dkim><domain>a.com</domain><result>fail</result></dkim>
<dkim><domain>b.com</domain><result>pass</result></dkim>
<spf><domain>{domain}</domain><result>pass</result></spf>
<spf><domain>other.com</domain><result>softfail</result></spf>
</auth_results></record>
</feedback>
"""

CONFIG_TEMPLATE = """[imap]
host = localhost
user = dummy
password = dummy
folder = INBOX

[syslog]
enable = no

[options]
save_json = yes
xml_output_dir = {outdir}
days_to_keep = {days_to_keep}
processed_days_to_keep = {cache_days_to_keep}
dry_run = {dry_run}
log_records = yes
write_text_log = {write_text_log}
text_log_path = {textlog}
json_mode = {json_mode}
processed_db = {processed_db}
lock_file = {lock_file}

[logging]
console = yes
enable_file = no
"""


def render_config(
    outdir,
    processed_db,
    lock_file,
    textlog,
    write_text_log=False,
    dry_run=False,
    json_mode="ndjson",
    days_to_keep=30,
    cache_days_to_keep=30,
):
    return CONFIG_TEMPLATE.format(
        outdir=outdir.replace("\\", "/"),
        processed_db=processed_db.replace("\\", "/"),
        lock_file=lock_file.replace("\\", "/"),
        textlog=textlog.replace("\\", "/"),
        write_text_log="yes" if write_text_log else "no",
        dry_run="yes" if dry_run else "no",
        json_mode=json_mode,
        days_to_keep=days_to_keep,
        cache_days_to_keep=cache_days_to_keep,
    )


def build_report(org="TestOrg", rid="rid-1", domain="example.com"):
    return REPORT_TEMPLATE.format(org=org, rid=rid, domain=domain)


class DmarcIngestFileModeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="dmarc-test-")
        self.script_dir = os.path.join(self.tmp, "script")
        os.makedirs(self.script_dir)
        shutil.copy(SCRIPT, self.script_dir)
        self.reports_dir = os.path.join(self.tmp, "reports")
        self.db = os.path.join(self.tmp, "processed.json")
        self.textlog = os.path.join(self.tmp, "data.log")
        self.lock_file = os.path.join(self.tmp, "test.lock")
        self.write_config(write_text_log=False)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_config(self, write_text_log, outdir=None, textlog=None, **kwargs):
        config = render_config(
            outdir=outdir or self.reports_dir,
            processed_db=self.db,
            lock_file=self.lock_file,
            textlog=textlog or self.textlog,
            write_text_log=write_text_log,
            **kwargs
        )
        with io.open(os.path.join(self.script_dir, "config.ini"), "w", encoding="utf-8") as f:
            f.write(config)

    def write_report(self, name, org="TestOrg", rid="rid-1", domain="example.com"):
        path = os.path.join(self.tmp, name)
        with io.open(path, "w", encoding="utf-8") as f:
            f.write(build_report(org=org, rid=rid, domain=domain))
        return path

    def write_raw(self, name, content):
        path = os.path.join(self.tmp, name)
        with io.open(path, "w", encoding="utf-8") as f:
            f.write(content)
        return path

    def make_zip(self, name, members):
        path = os.path.join(self.tmp, name)
        with zipfile.ZipFile(path, "w") as zf:
            for member_name, content in members:
                zf.writestr(member_name, content)
        return path

    def make_gz(self, name, content):
        path = os.path.join(self.tmp, name)
        with gzip.open(path, "wb") as f:
            f.write(content.encode("utf-8"))
        return path

    def make_tgz(self, name, members):
        path = os.path.join(self.tmp, name)
        with tarfile.open(path, "w:gz") as tf:
            for member_name, content in members:
                data = content.encode("utf-8")
                info = tarfile.TarInfo(member_name)
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
        return path

    def run_ingest_proc(self, path):
        return subprocess.run(
            [sys.executable, "dmarc-ingest.py", "--file", path],
            cwd=self.script_dir,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )

    def run_ingest(self, path):
        proc = self.run_ingest_proc(path)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        return proc.stdout + proc.stderr

    def run_ingest_failure(self, path):
        proc = self.run_ingest_proc(path)
        self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        return proc.stdout + proc.stderr

    def daily_files(self):
        if not os.path.isdir(self.reports_dir):
            return []
        return [f for f in os.listdir(self.reports_dir) if f.endswith("_all.json")]

    def daily_json(self):
        files = self.daily_files()
        self.assertEqual(len(files), 1)
        path = os.path.join(self.reports_dir, files[0])
        with io.open(path, "r", encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

    def daily_json_array(self):
        files = self.daily_files()
        self.assertEqual(len(files), 1)
        path = os.path.join(self.reports_dir, files[0])
        with io.open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def processed_keys(self):
        if not os.path.exists(self.db):
            return {}
        with io.open(self.db, "r", encoding="utf-8") as f:
            return json.load(f)

    def test_reports_processed_and_duplicate_detected(self):
        report = self.write_report("a.xml")
        self.run_ingest(report)
        records = self.daily_json()
        self.assertEqual(len(records), 1)
        keys = self.processed_keys()
        self.assertEqual(len(keys), 1)
        self.assertIn("example.com", list(keys)[0])

        out = self.run_ingest(report)
        self.assertIn("bereits verarbeitet", out)
        self.assertEqual(len(self.daily_json()), 1)

    def test_same_report_id_for_second_domain_is_not_discarded(self):
        self.run_ingest(self.write_report("a.xml", domain="example.com"))
        out = self.run_ingest(self.write_report("b.xml", domain="zweite-domain.ch"))
        self.assertIn("1 Datens\u00e4tze", out)
        self.assertNotIn("bereits verarbeitet", out)
        self.assertEqual(len(self.daily_json()), 2)
        self.assertEqual(
            sorted(r["domain"] for r in self.daily_json()),
            ["example.com", "zweite-domain.ch"],
        )

    def test_all_auth_results_are_parsed(self):
        self.run_ingest(self.write_report("a.xml"))
        rec = self.daily_json()[0]
        self.assertEqual(
            rec["dkim_auth"],
            [{"domain": "a.com", "result": "fail"}, {"domain": "b.com", "result": "pass"}],
        )
        self.assertEqual(
            rec["spf_auth"],
            [
                {"domain": "example.com", "result": "pass"},
                {"domain": "other.com", "result": "softfail"},
            ],
        )
        self.assertEqual(rec["dkim_domain"], "a.com")
        self.assertEqual(rec["spf_domain"], "example.com")

    def _blocked_dir(self, name):
        blocked = os.path.join(self.tmp, name)
        os.makedirs(blocked)
        os.chmod(blocked, 0o500)
        return blocked

    def test_write_failure_does_not_mark_report_processed(self):
        report = self.write_report("a.xml")
        blocked = self._blocked_dir("blocked")
        self.write_config(write_text_log=True, textlog=os.path.join(blocked, "data.log"))
        try:
            out = self.run_ingest(report)
        finally:
            os.chmod(blocked, 0o700)
        self.assertIn("fehlgeschlagen", out)
        self.assertEqual(self.processed_keys(), {})

    def test_write_failure_then_retry_succeeds(self):
        report = self.write_report("a.xml")
        blocked = self._blocked_dir("blocked")
        self.write_config(write_text_log=True, textlog=os.path.join(blocked, "data.log"))
        try:
            self.run_ingest(report)
        finally:
            os.chmod(blocked, 0o700)

        out = self.run_ingest(report)
        self.assertIn("1 Datens\u00e4tze", out)
        self.assertIn("bereits verarbeitet", self.run_ingest(report))
        self.assertEqual(len(self.processed_keys()), 1)
        self.assertEqual(len(self.daily_json()), 2)

    def test_zip_archive_is_processed(self):
        archive = self.make_zip("report.zip", [("inner.xml", build_report())])
        self.run_ingest(archive)
        self.assertEqual(len(self.daily_json()), 1)

        out = self.run_ingest(archive)
        self.assertIn("bereits verarbeitet", out)
        self.assertEqual(len(self.daily_json()), 1)

    def test_zip_archive_ignores_non_xml_members(self):
        archive = self.make_zip(
            "mixed.zip",
            [("readme.txt", "kein XML"), ("a.xml", build_report(rid="rid-zip"))],
        )
        self.run_ingest(archive)
        self.assertEqual(len(self.daily_json()), 1)

    def test_zip_archive_with_multiple_reports(self):
        archive = self.make_zip(
            "multi.zip",
            [
                ("a.xml", build_report(rid="rid-a", domain="example.com")),
                ("b.xml", build_report(rid="rid-b", domain="zweite-domain.ch")),
            ],
        )
        out = self.run_ingest(archive)
        self.assertIn("2 Datens\u00e4tze", out)
        self.assertEqual(
            sorted(r["domain"] for r in self.daily_json()),
            ["example.com", "zweite-domain.ch"],
        )
        self.assertEqual(len(self.processed_keys()), 2)

    def test_gzip_archive_is_processed(self):
        archive = self.make_gz("report.xml.gz", build_report())
        self.run_ingest(archive)
        self.assertEqual(len(self.daily_json()), 1)

    def test_tar_gz_archive_is_processed(self):
        archive = self.make_tgz("report.tar.gz", [("inner.xml", build_report())])
        self.run_ingest(archive)
        self.assertEqual(len(self.daily_json()), 1)

    def test_tgz_archive_is_processed(self):
        archive = self.make_tgz("report.tgz", [("nested/inner.xml", build_report())])
        self.run_ingest(archive)
        self.assertEqual(len(self.daily_json()), 1)

    def test_corrupt_archive_is_skipped_without_crash(self):
        archive = self.write_raw("broken.zip", "das ist kein zip")
        out = self.run_ingest(archive)
        self.assertIn("Keine g\u00fcltigen DMARC Daten", out)
        self.assertEqual(self.daily_files(), [])
        self.assertEqual(self.processed_keys(), {})

    def test_array_json_mode_writes_json_array(self):
        self.write_config(write_text_log=False, json_mode="array")
        self.run_ingest(self.write_report("a.xml", rid="rid-a", domain="example.com"))
        self.run_ingest(self.write_report("b.xml", rid="rid-b", domain="zweite-domain.ch"))
        records = self.daily_json_array()
        self.assertEqual(len(records), 2)
        self.assertEqual(
            sorted(r["domain"] for r in records),
            ["example.com", "zweite-domain.ch"],
        )

    def test_dry_run_writes_nothing(self):
        self.write_config(write_text_log=True, dry_run=True)
        out = self.run_ingest(self.write_report("a.xml"))
        self.assertIn("verarbeitet", out)
        self.assertEqual(self.daily_files(), [])
        self.assertFalse(os.path.exists(self.db))
        self.assertFalse(os.path.exists(self.textlog))

    def test_invalid_xml_is_skipped(self):
        report = self.write_raw("invalid.xml", "<feedback><record>")
        out = self.run_ingest(report)
        self.assertIn("Keine g\u00fcltigen DMARC Daten", out)
        self.assertEqual(self.daily_files(), [])
        self.assertEqual(self.processed_keys(), {})

    def test_non_dmarc_xml_is_skipped(self):
        report = self.write_raw("other.xml", "<html><body>Hallo</body></html>")
        out = self.run_ingest(report)
        self.assertIn("Keine g\u00fcltigen DMARC Daten", out)
        self.assertEqual(self.daily_files(), [])

    def test_unsupported_file_format_fails(self):
        path = self.write_raw("report.txt", build_report())
        out = self.run_ingest_failure(path)
        self.assertIn("Nicht unterst\u00fctztes Dateiformat", out)

    def test_missing_file_fails(self):
        out = self.run_ingest_failure(os.path.join(self.tmp, "does-not-exist.xml"))
        self.assertIn("Datei nicht gefunden", out)

    def test_namespaced_xml_is_parsed(self):
        content = build_report().replace(
            "<feedback>", '<feedback xmlns="urn:ietf:params:xml:ns:dmarc-2.0">', 1
        )
        self.run_ingest(self.write_raw("ns.xml", content))
        rec = self.daily_json()[0]
        self.assertEqual(rec["domain"], "example.com")
        self.assertEqual(rec["report_id"], "rid-1")

    def test_external_entity_is_not_resolved(self):
        local_file = os.path.join(self.tmp, "entity-target.txt")
        with io.open(local_file, "w", encoding="utf-8") as f:
            f.write("GEHEIM-MARKER-4711")
        content = (
            '<?xml version="1.0"?>\n'
            '<!DOCTYPE feedback [<!ENTITY xxe SYSTEM "file://{}">]>\n'
            "<feedback>\n"
            "<report_metadata><org_name>&xxe;</org_name><report_id>rid-xxe</report_id>"
            "<date_range><begin>1700000000</begin><end>1700086400</end></date_range></report_metadata>\n"
            "<policy_published><domain>example.com</domain><p>none</p></policy_published>\n"
            "<record><row><source_ip>192.0.2.1</source_ip><count>1</count></row></record>\n"
            "</feedback>\n"
        ).format(local_file)
        out = self.run_ingest(self.write_raw("xxe.xml", content))
        self.assertNotIn("GEHEIM-MARKER-4711", out)
        for name in self.daily_files():
            path = os.path.join(self.reports_dir, name)
            with io.open(path, "r", encoding="utf-8") as f:
                self.assertNotIn("GEHEIM-MARKER-4711", f.read())

    def test_entity_expansion_bomb_is_rejected(self):
        entities = "".join(
            '<!ENTITY lol{0} "&lol{1};&lol{1};&lol{1};&lol{1};&lol{1};">'.format(i, i - 1)
            for i in range(1, 10)
        )
        content = (
            '<?xml version="1.0"?>\n'
            "<!DOCTYPE feedback [<!ENTITY lol0 \"lol\">{}]>\n"
            "<feedback>\n"
            "<report_metadata><org_name>&lol9;</org_name><report_id>rid-bomb</report_id>"
            "<date_range><begin>1700000000</begin><end>1700086400</end></date_range></report_metadata>\n"
            "<policy_published><domain>example.com</domain><p>none</p></policy_published>\n"
            "<record><row><source_ip>192.0.2.1</source_ip><count>1</count></row></record>\n"
            "</feedback>\n"
        ).format(entities)
        out = self.run_ingest(self.write_raw("bomb.xml", content))
        self.assertLess(len(out), 20000)

    def test_legacy_list_processed_db_is_migrated_and_deduped(self):
        key = "TestOrg|rid-1|1700000000|1700086400|example.com"
        with io.open(self.db, "w", encoding="utf-8") as f:
            json.dump([key], f)

        out = self.run_ingest(self.write_report("a.xml"))
        self.assertIn("bereits verarbeitet", out)
        self.assertEqual(self.daily_files(), [])
        with io.open(self.db, "r", encoding="utf-8") as f:
            migrated = json.load(f)
        self.assertIsInstance(migrated, dict)
        self.assertIn(key, migrated)
        self.assertIsInstance(migrated[key], int)

    def test_concurrent_run_is_blocked_by_lockfile(self):
        report = self.write_report("a.xml")
        handle = open(self.lock_file, "w")
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            out = self.run_ingest_failure(report)
            self.assertIn("Job l\u00e4uft bereits", out)
            self.assertEqual(self.daily_files(), [])
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
            handle.close()

        self.run_ingest(report)
        self.assertEqual(len(self.daily_json()), 1)


class DmarcIngestModuleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="dmarc-unit-")
        self.script_dir = os.path.join(self.tmp, "script")
        os.makedirs(self.script_dir)
        shutil.copy(SCRIPT, self.script_dir)
        self.reports_dir = os.path.join(self.tmp, "reports")
        os.makedirs(self.reports_dir)
        self.db = os.path.join(self.tmp, "processed.json")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def load_module(self, **kwargs):
        config = render_config(
            outdir=self.reports_dir,
            processed_db=self.db,
            lock_file=os.path.join(self.tmp, "unit.lock"),
            textlog=os.path.join(self.tmp, "data.log"),
            **kwargs
        )
        with io.open(os.path.join(self.script_dir, "config.ini"), "w", encoding="utf-8") as f:
            f.write(config)

        spec = importlib.util.spec_from_file_location(
            "dmarc_ingest_under_test", os.path.join(self.script_dir, "dmarc-ingest.py")
        )
        module = importlib.util.module_from_spec(spec)
        with unittest.mock.patch.object(sys, "argv", ["dmarc-ingest.py"]):
            spec.loader.exec_module(module)
        for logger in (module.logger_script, module.logger_data):
            logger.handlers.clear()
        return module

    def write_report_file(self, name, mtime=None, content="{}"):
        path = os.path.join(self.reports_dir, name)
        with io.open(path, "w", encoding="utf-8") as f:
            f.write(content)
        if mtime is not None:
            os.utime(path, (mtime, mtime))
        return path

    def test_cleanup_removes_only_expired_json_reports(self):
        module = self.load_module(days_to_keep=30)
        old_ts = time.time() - 40 * 86400
        old = self.write_report_file("20240101_all.json", mtime=old_ts)
        fresh = self.write_report_file("20240201_all.json")
        stale_other = self.write_report_file("notes.txt", mtime=old_ts)

        module.cleanup_old_reports()

        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.exists(fresh))
        self.assertTrue(os.path.exists(stale_other))

    def test_save_processed_cache_purges_entries_older_than_retention(self):
        now = int(time.time())
        stale_key = "OldOrg|rid-old|1700000000|1700086400|example.com"
        fresh_key = "TestOrg|rid-new|1700000000|1700086400|example.com"
        with io.open(self.db, "w", encoding="utf-8") as f:
            json.dump(
                {stale_key: now - 40 * 86400, fresh_key: now - 86400},
                f,
            )

        module = self.load_module(cache_days_to_keep=30)
        module.load_processed_cache()
        module.save_processed_cache()

        with io.open(self.db, "r", encoding="utf-8") as f:
            stored = json.load(f)
        self.assertEqual(list(stored), [fresh_key])
        self.assertIsInstance(stored[fresh_key], int)

    def test_make_report_key_is_stable_and_domain_aware(self):
        module = self.load_module()
        base = {
            "org": "TestOrg",
            "report_id": "rid-1",
            "begin": "1700000000",
            "end": "1700086400",
            "domain": "example.com",
        }
        other_domain = dict(base, domain="zweite-domain.ch")

        self.assertEqual(module.make_report_key([base]), module.make_report_key([base]))
        self.assertNotEqual(module.make_report_key([base]), module.make_report_key([other_domain]))
        self.assertIsNone(module.make_report_key([]))
        self.assertIn("example.com", module.make_report_key([base]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
