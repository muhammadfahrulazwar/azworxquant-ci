"""Offline regression for the narrow security audit; no network."""
from email.message import Message
from pathlib import Path
import unittest

from tools.audit_dependencies import parse_osv, verify_license, parse_pins, release_files, PACKAGES

ROOT = Path(__file__).resolve().parents[1]


class AuditTests(unittest.TestCase):
    def test_osv_empty_and_finding(self):
        self.assertEqual(parse_osv({}),[])
        self.assertEqual(parse_osv({"vulns":[]}),[])
        self.assertEqual(parse_osv({"vulns":[{"id":"TEST-1"}]})[0]["id"],"TEST-1")

    def test_osv_rejects_errors_and_incomplete_results(self):
        for reply in ({"error":"denied"},{"code":429,"message":"slow"}, {"next_page_token":"abc"},
                      {"vulns":None},{"vulns":[{}]},{"vulns":[{"id":"X","aliases":None}]},[]):
            with self.subTest(reply=reply), self.assertRaises(RuntimeError):
                parse_osv(reply)

    def test_license_matching(self):
        mit=Message()
        mit["Classifier"]="License :: OSI Approved :: MIT License"
        self.assertEqual(verify_license(mit,"MIT")["classifiers"],[mit["Classifier"]])
        bsd=Message()
        bsd["License-Expression"]="BSD-3-Clause"
        self.assertEqual(verify_license(bsd,"BSD-3-Clause")["expression"],"BSD-3-Clause")

    def test_license_mismatch_and_missing(self):
        for fields in ([],[("License-Expression","GPL-3.0-only")],
                       [("License-Expression","MIT"),("Classifier","License :: OSI Approved :: BSD License")],
                       [("License","Proprietary")]):
            meta=Message()
            for k,v in fields:
                meta[k]=v
            with self.subTest(fields=fields),self.assertRaises(RuntimeError):
                verify_license(meta,"MIT")

    def test_lock_hash_coverage(self):
        pins=parse_pins((ROOT/"requirements-phase02-candidate.txt").read_text())
        self.assertEqual({k:len(v) for k,v in pins.items()},{"duckdb":4,"websockets":5})
        with self.assertRaises(RuntimeError):
            parse_pins("duckdb==1.4.4")

    def test_release_missing_or_wrong_hash_rejected(self):
        pins=parse_pins((ROOT/"requirements-phase02-candidate.txt").read_text())
        with self.assertRaises(RuntimeError):
            release_files("duckdb",PACKAGES["duckdb"][0],pins["duckdb"],{"urls":[]})
