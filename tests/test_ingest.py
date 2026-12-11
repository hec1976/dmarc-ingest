#!/usr/bin/env python3
"""
Funktioneller Test für dmarc-ingest im Datei-Modus.

Das Skript wird als echter Subprocess in einem temporären Verzeichnis mit
generierter config.ini ausgeführt und die Ausgaben (NDJSON, processed.json)
sowie die Log-Ausgaben geprüft.
"""

import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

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
days_to_keep = 30
processed_days_to_keep = 30
dry_run = no
log_records = yes
write_text_log = {write_text_log}
text_log_path = {textlog}
json_mode = ndjson
processed_db = {processed_db}
lock_file = {lock_file}

[logging]
console = yes
enable_file = no
"""


class DmarcIngestFileModeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="dmarc-test-")
        self.script_dir = os.path.join(self.tmp, "script")
        os.makedirs(self.script_dir)
        shutil.copy(SCRIPT, self.script_dir)
        self.reports_dir = os.path.join(self.tmp, "reports")
        self.db = os.path.join(self.tmp, "processed.json")
        self.textlog = os.path.join(self.tmp, "data.log")
        self.write_config(write_text_log=False)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_config(self, write_text_log, outdir=None, textlog=None):
        outdir = outdir or self.reports_dir
        textlog = textlog or self.textlog
        config = CONFIG_TEMPLATE.format(
            outdir=outdir.replace("\\", "/"),
            write_text_log="yes" if write_text_log else "no",
            textlog=textlog.replace("\\", "/"),
            processed_db=self.db.replace("\\", "/"),
            lock_file=os.path.join(self.tmp, "test.lock").replace("\\", "/"),
        )
        with io.open(os.path.join(self.script_dir, "config.ini"), "w", encoding="utf-8") as f:
            f.write(config)

    def write_report(self, name, org="TestOrg", rid="rid-1", domain="example.com"):
        path = os.path.join(self.tmp, name)
        with io.open(path, "w", encoding="utf-8") as f:
            f.write(REPORT_TEMPLATE.format(org=org, rid=rid, domain=domain))
        return path

    def run_ingest(self, path):
        proc = subprocess.run(
            [sys.executable, "dmarc-ingest.py", "--file", path],
            cwd=self.script_dir,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        return proc.stdout + proc.stderr

    def daily_json(self):
        files = [f for f in os.listdir(self.reports_dir) if f.endswith("_all.json")]
        self.assertEqual(len(files), 1)
        path = os.path.join(self.reports_dir, files[0])
        with io.open(path, "r", encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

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


if __name__ == "__main__":
    unittest.main(verbosity=2)
