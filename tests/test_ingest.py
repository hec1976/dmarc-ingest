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
import unittest.mock
import zipfile
from email.message import EmailMessage

REPO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO_DIR, "dmarc-ingest.py")

MULTI_RECORD_TEMPLATE = """<feedback>
<report_metadata><org_name>TestOrg</org_name><report_id>rid-multi</report_id>
<date_range><begin>1700000000</begin><end>1700086400</end></date_range></report_metadata>
<policy_published><domain>example.com</domain><p>reject</p></policy_published>
<record><row><source_ip>192.0.2.1</source_ip><count>3</count>
<policy_evaluated><disposition>none</disposition><dkim>pass</dkim><spf>pass</spf></policy_evaluated></row>
<identifiers><header_from>example.com</header_from></identifiers>
<auth_results><dkim><domain>example.com</domain><result>pass</result></dkim></auth_results></record>
<record><row><source_ip>192.0.2.2</source_ip><count>7</count>
<policy_evaluated><disposition>reject</disposition><dkim>fail</dkim><spf>fail</spf></policy_evaluated></row>
<identifiers><header_from>example.com</header_from></identifiers>
<auth_results><spf><domain>example.com</domain><result>fail</result></spf></auth_results></record>
</feedback>
"""

EMPTY_REPORT_TEMPLATE = """<feedback>
<report_metadata><org_name>TestOrg</org_name><report_id>rid-empty</report_id>
<date_range><begin>1700000000</begin><end>1700086400</end></date_range></report_metadata>
<policy_published><domain>example.com</domain><p>none</p></policy_published>
</feedback>
"""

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
archive_folder = {archive_folder}

[syslog]
enable = {syslog_enable}
host = {syslog_host}
port = {syslog_port}
protocol = {syslog_protocol}

[options]
save_json = {save_json}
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
enable_file = {enable_file}
file_path = {log_file}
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
    save_json=True,
    archive_folder="",
    syslog_enable=False,
    syslog_host="127.0.0.1",
    syslog_port=514,
    syslog_protocol="udp",
    enable_file=False,
    log_file=None,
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
        save_json="yes" if save_json else "no",
        archive_folder=archive_folder,
        syslog_enable="yes" if syslog_enable else "no",
        syslog_host=syslog_host,
        syslog_port=syslog_port,
        syslog_protocol=syslog_protocol,
        enable_file="yes" if enable_file else "no",
        log_file=(log_file or os.path.join(os.path.dirname(textlog), "dmarc-ingest.log")).replace("\\", "/"),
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

    def make_zip(self, name, members, compression=zipfile.ZIP_STORED):
        path = os.path.join(self.tmp, name)
        with zipfile.ZipFile(path, "w", compression=compression) as zf:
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

    def test_report_with_multiple_records_uses_one_dedup_key(self):
        report = self.write_raw("multi-record.xml", MULTI_RECORD_TEMPLATE)
        self.run_ingest(report)
        records = self.daily_json()
        self.assertEqual(len(records), 2)
        self.assertEqual(sorted(r["ip"] for r in records), ["192.0.2.1", "192.0.2.2"])
        self.assertEqual(sorted(r["count"] for r in records), ["3", "7"])
        self.assertEqual(len(self.processed_keys()), 1)

        self.assertIn("bereits verarbeitet", self.run_ingest(report))
        self.assertEqual(len(self.daily_json()), 2)

    def test_report_without_records_is_not_marked_processed(self):
        report = self.write_raw("empty.xml", EMPTY_REPORT_TEMPLATE)
        out = self.run_ingest(report)
        self.assertIn("Keine g\u00fcltigen DMARC Daten", out)
        self.assertEqual(self.daily_files(), [])
        self.assertEqual(self.processed_keys(), {})

    def test_bom_and_leading_whitespace_are_tolerated(self):
        report = self.write_raw("bom.xml", "\ufeff \n\t " + build_report(rid="rid-bom"))
        self.run_ingest(report)
        self.assertEqual(self.daily_json()[0]["report_id"], "rid-bom")

    def test_non_ascii_fields_are_preserved(self):
        self.run_ingest(
            self.write_report(
                "umlaut.xml",
                org="M\u00fcller AG",
                rid="rid-umlaut",
                domain="b\u00fccher.example",
            )
        )
        self.assertEqual(self.daily_json()[0]["org"], "M\u00fcller AG")
        with io.open(os.path.join(self.reports_dir, self.daily_files()[0]), "r", encoding="utf-8") as f:
            self.assertIn("M\u00fcller AG", f.read())

    def test_text_log_contains_record_fields(self):
        self.write_config(write_text_log=True)
        self.run_ingest(self.write_report("a.xml"))
        with io.open(self.textlog, "r", encoding="utf-8") as f:
            line = f.read().strip()
        for fragment in [
            "org=TestOrg",
            "report_id=rid-1",
            "domain=example.com",
            "ip=192.0.2.1",
            "count=3",
            "dkim_domain=a.com",
            "dkim_result=fail",
            "spf_result=pass",
        ]:
            self.assertIn(fragment, line)

    def test_json_disabled_still_writes_text_log_and_dedups(self):
        self.write_config(write_text_log=True, save_json=False)
        self.run_ingest(self.write_report("a.xml"))
        self.assertEqual(self.daily_files(), [])
        self.assertTrue(os.path.exists(self.textlog))
        self.assertEqual(len(self.processed_keys()), 1)
        self.assertIn("bereits verarbeitet", self.run_ingest(self.write_report("a.xml")))

    def test_zip_member_paths_are_not_written_to_disk(self):
        archive = self.make_zip("evil.zip", [("../../evil.xml", build_report(rid="rid-evil"))])
        self.run_ingest(archive)
        self.assertEqual(len(self.daily_json()), 1)
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "evil.xml")))
        self.assertFalse(os.path.exists(os.path.join(os.path.dirname(self.tmp), "evil.xml")))
        self.assertEqual(len([f for f in os.listdir(self.reports_dir) if f.endswith("_all.json")]), 1)

    def test_duplicate_report_in_same_run_is_processed_once(self):
        archive = self.make_zip(
            "dupes.zip",
            [("a.xml", build_report()), ("b.xml", build_report())],
        )
        out = self.run_ingest(archive)
        self.assertIn("bereits verarbeitet", out)
        self.assertEqual(len(self.daily_json()), 1)
        self.assertEqual(len(self.processed_keys()), 1)

    def test_corrupt_daily_json_is_recreated_in_array_mode(self):
        self.write_config(write_text_log=False, json_mode="array")
        os.makedirs(self.reports_dir, exist_ok=True)
        path = os.path.join(self.reports_dir, time.strftime("%Y%m%d") + "_all.json")
        with io.open(path, "w", encoding="utf-8") as f:
            f.write("{kaputt")

        out = self.run_ingest(self.write_report("a.xml"))
        self.assertIn("besch\u00e4digt", out)
        self.assertEqual(len(self.daily_json_array()), 1)

    def test_missing_config_file_fails(self):
        report = self.write_report("a.xml")
        os.remove(os.path.join(self.script_dir, "config.ini"))
        out = self.run_ingest_failure(report)
        self.assertIn("Konnte Konfigurationsdatei nicht laden", out)

    def test_missing_options_section_fails(self):
        report = self.write_report("a.xml")
        with io.open(os.path.join(self.script_dir, "config.ini"), "w", encoding="utf-8") as f:
            f.write("[logging]\nconsole = yes\n")
        out = self.run_ingest_failure(report)
        self.assertIn("Fehlende Konfigurationssektion: [options]", out)

    def test_file_logging_is_initialized(self):
        log_path = os.path.join(self.tmp, "logs", "ingest.log")
        self.write_config(write_text_log=False, enable_file=True, log_file=log_path)
        self.run_ingest(self.write_report("a.xml"))
        with io.open(log_path, "r", encoding="utf-8") as f:
            self.assertIn("Konfiguration geladen", f.read())

    def test_syslog_udp_setup_does_not_break_the_run(self):
        self.write_config(write_text_log=False, syslog_enable=True, syslog_port=5514)
        out = self.run_ingest(self.write_report("a.xml"))
        self.assertIn("1 Datens\u00e4tze", out)
        self.assertEqual(len(self.daily_json()), 1)

    def test_config_without_imap_section_works_for_file_mode(self):
        config = (
            "[syslog]\nenable = no\n\n"
            "[options]\nsave_json = yes\nxml_output_dir = {}\nprocessed_db = {}\nlock_file = {}\n"
        ).format(
            self.reports_dir.replace("\\", "/"),
            self.db.replace("\\", "/"),
            self.lock_file.replace("\\", "/"),
        )
        with io.open(os.path.join(self.script_dir, "config.ini"), "w", encoding="utf-8") as f:
            f.write(config)

        self.run_ingest(self.write_report("a.xml"))
        self.assertEqual(len(self.daily_json()), 1)

    def test_corrupt_processed_db_starts_with_empty_cache(self):
        with io.open(self.db, "w", encoding="utf-8") as f:
            f.write("{kaputt")

        out = self.run_ingest(self.write_report("a.xml"))

        self.assertIn("Konnte processed_db nicht laden", out)
        self.assertEqual(len(self.daily_json()), 1)
        self.assertEqual(len(self.processed_keys()), 1)

    def test_oversized_zip_member_is_skipped(self):
        oversize = "A" * (51 * 1024 * 1024)
        archive = self.make_zip(
            "big.zip",
            [("big.xml", oversize), ("ok.xml", build_report(rid="rid-ok"))],
            compression=zipfile.ZIP_DEFLATED,
        )

        out = self.run_ingest(archive)

        self.assertIn("zu gro", out)
        self.assertEqual(len(self.daily_json()), 1)
        self.assertEqual(self.daily_json()[0]["report_id"], "rid-ok")


def build_mime_message(report_xml=None, body="Report im Anhang", subject="DMARC aggregate report"):
    msg = EmailMessage()
    msg["Subject"] = subject
    msg.set_content(body)
    if report_xml is not None:
        msg.add_attachment(
            report_xml.encode("utf-8"),
            maintype="application",
            subtype="xml",
            filename="report.xml",
        )
    return msg.as_bytes()


class FakeImap:
    """Minimaler Ersatz fuer imaplib.IMAP4_SSL, zeichnet Aufrufe auf."""

    def __init__(
        self,
        messages=None,
        select_result="OK",
        create_result="OK",
        copy_result="OK",
        store_result="OK",
        failing_folders=(),
    ):
        self.messages = dict(messages or {})
        self.select_result = select_result
        self.create_result = create_result
        self.copy_result = copy_result
        self.store_result = store_result
        self.failing_folders = set(failing_folders)
        self.created = set()
        self.calls = []

    def select(self, folder):
        self.calls.append(("select", folder))
        if folder in self.failing_folders and folder not in self.created:
            return ("NO", [b""])
        result, self.select_result = self.select_result, "OK"
        return (result, [b"1"])

    def create(self, folder):
        self.calls.append(("create", folder))
        if self.create_result == "OK":
            self.created.add(folder)
        return (self.create_result, [b"OK"])

    def login(self, user, password):
        self.calls.append(("login", user))
        return ("OK", [b"OK"])

    def search(self, charset, criteria):
        self.calls.append(("search", charset, criteria))
        return ("OK", [b" ".join(self.messages)])

    def fetch(self, msg_id, spec):
        self.calls.append(("fetch", msg_id, spec))
        payload = self.messages.get(msg_id)
        if payload is None:
            return ("NO", [None])
        return ("OK", [(b"1 (BODY[] {%d}" % len(payload), payload)])

    def copy(self, msg_id, folder):
        self.calls.append(("copy", msg_id, folder))
        return (self.copy_result, [b"OK"])

    def store(self, msg_id, command, flags):
        self.calls.append(("store", msg_id, command, flags))
        return (self.store_result, [b"OK"])

    def expunge(self):
        self.calls.append(("expunge",))
        return ("OK", [b""])

    def logout(self):
        self.calls.append(("logout",))
        return ("BYE", [b""])

    def call_names(self):
        return [c[0] for c in self.calls]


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
        kwargs.setdefault("textlog", os.path.join(self.tmp, "data.log"))
        config = render_config(
            outdir=self.reports_dir,
            processed_db=self.db,
            lock_file=os.path.join(self.tmp, "unit.lock"),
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

    def daily_files(self):
        if not os.path.isdir(self.reports_dir):
            return []
        return [f for f in os.listdir(self.reports_dir) if f.endswith("_all.json")]

    def daily_json(self):
        files = self.daily_files()
        self.assertEqual(len(files), 1)
        with io.open(os.path.join(self.reports_dir, files[0]), "r", encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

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

    def test_move_message_marks_source_deleted_after_copy(self):
        module = self.load_module()
        mail = FakeImap()

        self.assertTrue(module.move_message(mail, b"42", "INBOX/Processed"))
        self.assertIn(("copy", "42", "INBOX/Processed"), mail.calls)
        self.assertIn(("store", "42", "+FLAGS", "\\Deleted"), mail.calls)

    def test_move_message_returns_false_when_copy_fails(self):
        module = self.load_module()
        mail = FakeImap(copy_result="NO")

        self.assertFalse(module.move_message(mail, b"42", "INBOX/Processed"))
        self.assertEqual([c for c in mail.calls if c[0] == "store"], [])

    def test_move_message_without_target_folder_is_noop(self):
        module = self.load_module()
        mail = FakeImap()

        self.assertFalse(module.move_message(mail, b"42", None))
        self.assertEqual(mail.calls, [])

    def test_safe_select_creates_missing_folder(self):
        module = self.load_module()
        mail = FakeImap(select_result="NO", create_result="OK")

        module.safe_select(mail, "INBOX")
        self.assertEqual([c[0] for c in mail.calls], ["select", "create", "select"])

    def test_safe_select_raises_when_folder_cannot_be_created(self):
        module = self.load_module()
        mail = FakeImap(select_result="NO", create_result="NO")

        with self.assertRaises(RuntimeError):
            module.safe_select(mail, "INBOX")

    def test_collect_xmls_from_message_handles_xml_and_zip_attachments(self):
        module = self.load_module()
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("inner.xml", build_report(rid="rid-zip-in-mail"))

        msg = EmailMessage()
        msg["Subject"] = "DMARC aggregate report"
        msg.set_content("Report im Anhang")
        msg.add_attachment(
            build_report(rid="rid-mail").encode("utf-8"),
            maintype="application",
            subtype="xml",
            filename="report.xml",
        )
        msg.add_attachment(
            buffer.getvalue(),
            maintype="application",
            subtype="zip",
            filename="report.zip",
        )

        xml_texts = module._collect_xmls_from_message(msg)
        self.assertEqual(len(xml_texts), 2)
        self.assertTrue(any("rid-mail" in x for x in xml_texts))
        self.assertTrue(any("rid-zip-in-mail" in x for x in xml_texts))

    def test_collect_xmls_from_message_detects_part_by_content_type(self):
        module = self.load_module()
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("inner.xml", build_report(rid="rid-no-filename"))

        msg = EmailMessage()
        msg.set_content("Report im Anhang")
        msg.add_attachment(buffer.getvalue(), maintype="application", subtype="zip")

        xml_texts = module._collect_xmls_from_message(msg)
        self.assertEqual(len(xml_texts), 1)
        self.assertIn("rid-no-filename", xml_texts[0])

    def test_gzip_size_limit_rejects_oversized_payload(self):
        module = self.load_module()
        bomb = gzip.compress(b"\0" * (module.MAX_XML_SIZE + 1))
        self.assertEqual(module.extract_xml_from_archive("bomb.xml.gz", bomb), [])

        small = gzip.compress(build_report().encode("utf-8"))
        self.assertEqual(len(module.extract_xml_from_archive("small.xml.gz", small)), 1)

    def test_parse_dmarc_report_tolerates_missing_optional_elements(self):
        module = self.load_module()
        xml = (
            "<feedback>"
            "<report_metadata><report_id>rid-x</report_id></report_metadata>"
            "<policy_published><domain>example.com</domain></policy_published>"
            "<record><row><source_ip>192.0.2.9</source_ip></row></record>"
            "</feedback>"
        )
        records = module.parse_dmarc_report(xml)

        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(rec["org"], "")
        self.assertEqual(rec["policy"], "")
        self.assertEqual(rec["count"], "")
        self.assertEqual(rec["dkim_auth"], [])
        self.assertEqual(rec["spf_auth"], [])
        self.assertEqual(rec["dkim_domain"], "")

    def test_decode_mime_header_decodes_encoded_words(self):
        module = self.load_module()
        self.assertEqual(module._decode_mime_header("=?utf-8?B?w5xiZXI=?="), "\u00dcber")
        self.assertEqual(module._decode_mime_header(None), "")
        self.assertEqual(module._decode_mime_header("plain subject"), "plain subject")

    def test_connect_imap_logs_in_and_returns_client(self):
        module = self.load_module()
        mail = FakeImap()

        with unittest.mock.patch.object(module.imaplib, "IMAP4_SSL", return_value=mail) as ctor:
            self.assertIs(module.connect_imap(), mail)

        ctor.assert_called_once_with("localhost")

    def test_connect_imap_exits_without_credentials(self):
        module = self.load_module()
        module.IMAP_PASS = None

        with self.assertRaises(SystemExit) as ctx:
            module.connect_imap()

        self.assertEqual(ctx.exception.code, 1)

    def test_connect_imap_exits_when_login_fails(self):
        module = self.load_module()

        def broken_login(user, password):
            raise OSError("login rejected")

        mail = FakeImap()
        mail.login = broken_login
        with unittest.mock.patch.object(module.imaplib, "IMAP4_SSL", return_value=mail):
            with self.assertRaises(SystemExit) as ctx:
                module.connect_imap()

        self.assertEqual(ctx.exception.code, 1)

    def run_imap(self, mail, **kwargs):
        module = self.load_module(**kwargs)
        module.load_processed_cache()
        with unittest.mock.patch.object(module, "connect_imap", return_value=mail):
            module.process_dmarc_reports()
        return module

    def test_imap_run_emits_records_and_archives_mail(self):
        mail = FakeImap(messages={b"1": build_mime_message(build_report())})
        module = self.run_imap(mail, archive_folder="INBOX/Processed")

        self.assertEqual(len(self.daily_json()), 1)
        self.assertEqual(self.daily_json()[0]["domain"], "example.com")
        self.assertIn(("copy", "1", "INBOX/Processed"), mail.calls)
        self.assertIn(("store", "1", "+FLAGS", "\\Deleted"), mail.calls)
        self.assertIn("expunge", mail.call_names())
        self.assertIn("logout", mail.call_names())
        self.assertEqual(len(module._processed_cache), 1)

    def test_imap_duplicate_report_is_archived_without_new_output(self):
        key = "TestOrg|rid-1|1700000000|1700086400|example.com"
        with io.open(self.db, "w", encoding="utf-8") as f:
            json.dump({key: int(time.time())}, f)
        mail = FakeImap(messages={b"1": build_mime_message(build_report())})

        self.run_imap(mail, archive_folder="INBOX/Processed")

        self.assertEqual(self.daily_files(), [])
        self.assertIn(("copy", "1", "INBOX/Processed"), mail.calls)

    def test_imap_mail_without_dmarc_data_is_archived(self):
        mail = FakeImap(messages={b"1": build_mime_message(None, body="Nur Text")})

        self.run_imap(mail, archive_folder="INBOX/Processed")

        self.assertEqual(self.daily_files(), [])
        self.assertIn(("copy", "1", "INBOX/Processed"), mail.calls)

    def test_imap_without_archive_folder_marks_mail_seen(self):
        mail = FakeImap(messages={b"1": build_mime_message(build_report())})

        self.run_imap(mail)

        self.assertIn(("store", b"1", "+FLAGS", "\\Seen"), mail.calls)
        self.assertNotIn("copy", mail.call_names())
        self.assertEqual(len(self.daily_json()), 1)

    def test_imap_output_failure_keeps_mail_unread(self):
        blocked = os.path.join(self.tmp, "blocked")
        os.makedirs(blocked)
        os.chmod(blocked, 0o500)
        mail = FakeImap(messages={b"1": build_mime_message(build_report())})
        try:
            self.run_imap(
                mail,
                write_text_log=True,
                textlog=os.path.join(blocked, "data.log"),
                archive_folder="INBOX/Processed",
            )
        finally:
            os.chmod(blocked, 0o700)

        self.assertNotIn("copy", mail.call_names())
        self.assertEqual([c for c in mail.calls if c[0] == "store"], [])

    def test_imap_dry_run_does_not_touch_the_mailbox(self):
        mail = FakeImap(messages={b"1": build_mime_message(build_report())})

        self.run_imap(mail, dry_run=True, archive_folder="INBOX/Processed")

        self.assertNotIn("copy", mail.call_names())
        self.assertEqual([c for c in mail.calls if c[0] == "store"], [])
        self.assertEqual(self.daily_files(), [])

    def test_imap_falls_back_to_seen_flag_when_archiving_fails(self):
        mail = FakeImap(
            messages={b"1": build_mime_message(build_report())},
            copy_result="NO",
        )

        self.run_imap(mail, archive_folder="INBOX/Processed")

        self.assertIn(("copy", "1", "INBOX/Processed"), mail.calls)
        self.assertNotIn(("store", "1", "+FLAGS", "\\Deleted"), mail.calls)
        self.assertIn(("store", b"1", "+FLAGS", "\\Seen"), mail.calls)

    def test_imap_skips_mail_when_fetch_fails(self):
        mail = FakeImap(messages={b"1": build_mime_message(build_report())})
        mail.fetch = lambda msg_id, spec: ("NO", [None])

        self.run_imap(mail, archive_folder="INBOX/Processed")

        self.assertNotIn("copy", mail.call_names())
        self.assertEqual([c for c in mail.calls if c[0] == "store"], [])
        self.assertEqual(self.daily_files(), [])
        self.assertIn("expunge", mail.call_names())

    def test_imap_creates_missing_archive_folder(self):
        mail = FakeImap(messages={}, failing_folders={"INBOX/Processed"})

        self.run_imap(mail, archive_folder="INBOX/Processed")

        self.assertIn(("create", "INBOX/Processed"), mail.calls)

    def test_ensure_folder_exists_reselects_base_folder(self):
        module = self.load_module()
        mail = FakeImap(failing_folders={"INBOX/Processed"})

        module.ensure_folder_exists(mail, "INBOX/Processed", "INBOX")

        self.assertEqual([c[0] for c in mail.calls], ["select", "create", "select"])
        self.assertEqual(mail.calls[-1], ("select", "INBOX"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
