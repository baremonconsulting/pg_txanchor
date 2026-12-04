import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
HOME_PATH = re.compile(r"/Users/|/home/(?!runner/)")


class EvidencePathTests(unittest.TestCase):
    def test_text_evidence_matches_frozen_home_path_exemptions(self):
        exemption_file = Path(__file__).with_name("evidence_path_exemptions.txt")
        exemptions = set(exemption_file.read_text(encoding="utf-8").splitlines())

        paths_with_home_references = set()
        for path in (ROOT / "evidence").rglob("*"):
            if not path.is_file():
                continue
            try:
                content = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            if HOME_PATH.search(content):
                paths_with_home_references.add(path.relative_to(ROOT).as_posix())

        self.assertSetEqual(exemptions, paths_with_home_references)
