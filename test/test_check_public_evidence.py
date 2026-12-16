import gzip
import io
import json
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path

from check_public_evidence import Limits, scan_bytes


SCRIPT = Path(__file__).with_name("check_public_evidence.py").resolve()


def zipped(entries, *, compression=zipfile.ZIP_DEFLATED):
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=compression) as archive:
        for name, content in entries:
            archive.writestr(name, content)
    return output.getvalue()


def tarred(entries):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for name, content in entries:
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    return gzip.compress(output.getvalue())


class PublicEvidenceTests(unittest.TestCase):
    def assertFindings(self, name, content, expected, *, limits=Limits()):
        path = f"evidence/{name}"
        findings = scan_bytes(path, content, limits=limits)
        self.assertEqual(
            {(finding.path, finding.members, finding.category) for finding in findings},
            {(path, members, category) for members, category in expected},
        )

    def test_detects_utf8_signals(self):
        self.assertFindings(
            "summary.md",
            (
                "Résumé /home/synthetic-user/trace\n"
                "agent_model: synthetic-model\n"
                "runner_name = synthetic-runner\n"
                "Node 10.77.88.99 and db.synthetic.internal\n"
                "commercial strategy\n"
                "password: fictional-value\n"
                "Operator sample-user@fictional-staff.test\n"
            ).encode(),
            {
                ((), "private-path"),
                ((), "agent-metadata"),
                ((), "infrastructure-identity"),
                ((), "network-address"),
                ((), "commercial-information"),
                ((), "credential"),
                ((), "email-address"),
            },
        )

    def test_ignores_public_runner_loopback_and_digests(self):
        self.assertFindings(
            "config.txt",
            (
                b"runner_name = runner\n"
                b"hostname: localhost\n"
                b"/home/runner/work/pg_txanchor/pg_txanchor\n"
                b"127.0.0.1:5432, [::1]:5432, 192.0.2.42, 2001:db8::1\n"
                b"Example contact qa@example.org\n"
                b"sha256: aabbccddaabbccdd00112233aabbccdd00112233aabbccdd0011223366778899\n"
                b"commit end 0/19AB2730, 2026-12-07 12:48:00\n"
            ),
            set(),
        )

    def test_standard_atlassian_references_require_review(self):
        for route in ("spaces/FICT/pages/100000", "x/Fict", "pages/100000"):
            with self.subTest(route=route):
                self.assertFindings(
                    "report.md",
                    f"[reference](HTTPS://synthetic-tenant.atlassian.net/wiki/{route})".encode(),
                    {((), "review-confluence-link")},
                )
        for route in ("browse/FICT-1", "jira/software/projects/FICT", "issues/?jql=project%3DFICT"):
            with self.subTest(route=route):
                self.assertFindings(
                    "report.md",
                    f"[ticket](https://synthetic-tenant.atlassian.net/{route})".encode(),
                    {((), "review-jira-link")},
                )

    def test_detects_an_agent_review_heading_in_an_archive(self):
        body = b"### Agent / exact model / effort\nfictional agent / test model / high\n"
        self.assertFindings(
            "review.zip",
            zipped([("review.md", body)]),
            {(("review.md",), "agent-metadata")},
        )

    def test_distinguishes_openjdk_versions_from_network_addresses(self):
        version = (
            'openjdk version "42.12.3.4" 2099-01-01\n'
            'OpenJDK Runtime Environment (build 42.12.3.4+1)\n'
            'OpenJDK 64-Bit Server VM (build 42.12.3.4+1, sharing)'
        )
        self.assertFindings("version.txt", version.encode(), set())
        self.assertFindings("version.json", json.dumps({"java": version}).encode(), set())
        with_address = version + "\nServer 10.77.88.99"
        self.assertFindings(
            "version.json", json.dumps({"java": with_address}).encode(), {((), "network-address")}
        )

    def test_scans_gzip_and_nested_archives_by_type(self):
        suspect = b"diagnostic: /Users/fictional/session.log"
        self.assertFindings(
            "trace.log.gz", gzip.compress(suspect), {((), "private-path")}
        )
        self.assertFindings(
            "report.tgz",
            tarred([("run/results.bundle", zipped([("output.log.gz", gzip.compress(suspect))]))]),
            {(("run/results.bundle", "output.log.gz"), "private-path")},
        )
        self.assertFindings(
            "report.ZIP",
            zipped([("report.txt", b"Clean"), ("trace.txt", suspect)]),
            {(("trace.txt",), "private-path")},
        )

    def test_visits_archive_names_without_disclosing_matches(self):
        archive = zipped([("operator@node.synthetic.internal/notes.txt", b"clean")])
        self.assertFindings(
            "report.zip",
            archive,
            {
                (("[member 1]",), "network-address"),
                (("[member 1]",), "email-address"),
            },
        )
        self.assertFindings(
            "bad.tar.gz",
            tarred([("../../elsewhere.txt", b"test")]),
            {(("[member 1]",), "review-unsafe-member-name")},
        )

    def test_reads_gzip_filename_without_disclosing_matches(self):
        output = io.BytesIO()
        with gzip.GzipFile(
            filename="machine.synthetic.internal", mode="wb", fileobj=output
        ) as stream:
            stream.write(b"clean")
        self.assertFindings("archive.gz", output.getvalue(), {((), "network-address")})

    def test_tar_owner_metadata_requires_review(self):
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w") as archive:
            synthetic = tarfile.TarInfo("result.txt")
            synthetic.uname = "fictional-owner"
            synthetic.gname = "users"
            archive.addfile(synthetic)
        self.assertFindings(
            "report.tar", output.getvalue(), {(("result.txt",), "infrastructure-identity")}
        )

    def test_corrupt_encrypted_and_unsupported_archives_require_review(self):
        self.assertFindings("empty.zip", zipped([]), set())
        self.assertFindings("empty.tar.gz", tarred([]), set())
        self.assertFindings("broken.zip", b"PK\x03\x04broken", {((), "review-unreadable-archive")})
        self.assertFindings("partial.gz", gzip.compress(b"clean")[:-2], {((), "review-unreadable-archive")})
        self.assertFindings("bad.tar.gz", gzip.compress(b"not tar data"), {((), "review-unreadable-archive")})
        self.assertFindings("data.7z", b"7z\xbc\xaf\x27\x1c", {((), "review-unsupported-archive")})
        self.assertFindings("data.bin", b"\xff", {((), "review-binary-content")})
        self.assertFindings(
            "unsupported.zip",
            zipped([("item.txt", b"clean")], compression=zipfile.ZIP_BZIP2),
            {(("item.txt",), "review-unsupported-archive")},
        )
        archive = bytearray(zipped([("item.txt", b"clean")]))
        central = archive.index(b"PK\x01\x02")
        archive[6] |= 1
        archive[central + 8] |= 1
        self.assertFindings("encrypted.zip", archive, {(("item.txt",), "review-encrypted-archive")})

    def test_bounds_extended_tar_metadata(self):
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode="w", format=tarfile.PAX_FORMAT) as archive:
            member = tarfile.TarInfo("item.txt")
            member.pax_headers = {"comment": "x" * (65 * 1024)}
            archive.addfile(member)
        self.assertFindings(
            "oversize-metadata.tar.gz",
            gzip.compress(output.getvalue()),
            {((), "review-byte-limit")},
        )

    def test_bounds_expansion_nesting_and_member_count(self):
        self.assertFindings(
            "oversize.gz", gzip.compress(b"A" * 2048), {((), "review-byte-limit")},
            limits=Limits(item_bytes=1024),
        )
        self.assertFindings(
            "nested.zip",
            zipped([("child.gz", gzip.compress(b"clean"))]),
            {(("child.gz",), "review-depth-limit")},
            limits=Limits(archive_depth=1),
        )
        self.assertFindings(
            "too-many.zip",
            zipped([("one.txt", b"1"), ("two.txt", b"2")]),
            {((), "review-member-limit")},
            limits=Limits(archive_members=1),
        )
        self.assertFindings(
            "combined.zip",
            zipped([("one.txt", b"A" * 70), ("two.txt", b"B" * 70)]),
            {(("two.txt",), "review-byte-limit")},
            limits=Limits(expanded_bytes=100),
        )


class TrackedEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.git("init", "--quiet")
        (self.root / "evidence").mkdir()

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def cli(self, *args, cwd=None):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            cwd=cwd or self.root,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_scans_staged_bytes_and_emits_only_coordinates_and_category(self):
        evidence_file = self.root / "evidence/public.txt"
        evidence_file.write_text(
            "password: fictitious-do-not-emit\n"
            "https://synthetic-tenant.atlassian.net/wiki/spaces/FICT/pages/100000\n",
            encoding="utf-8",
        )
        self.git("add", "evidence/public.txt")
        evidence_file.write_text("clean working copy\n", encoding="utf-8")
        (self.root / "evidence/untracked.txt").write_text(
            "password: another-fictitious-value", encoding="utf-8"
        )
        result = self.cli()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr, "")
        self.assertEqual(
            [json.loads(line) for line in result.stdout.splitlines()],
            [
                {"path": "evidence/public.txt", "members": [], "category": "credential"},
                {"path": "evidence/public.txt", "members": [], "category": "review-confluence-link"},
            ],
        )
        self.git("add", "evidence/public.txt")
        result = self.cli()
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")

    def test_repository_root_and_literal_path_from_nested_working_directory(self):
        nested = self.root / "subdirectory"
        nested.mkdir()
        (self.root / "notes.md").write_text("password: fictitious-value", encoding="utf-8")
        (nested / "one.md").write_text("agent_model: invented-model", encoding="utf-8")
        (self.root / "evidence/item[1].txt").write_text("clean", encoding="utf-8")
        self.git("add", "notes.md", "subdirectory", "evidence")
        result = self.cli(".", cwd=nested)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(
            [json.loads(line)["path"] for line in result.stdout.splitlines()],
            ["notes.md", "subdirectory/one.md"],
        )
        self.assertEqual(self.cli(cwd=nested).returncode, 0)
        self.assertEqual(self.cli("evidence/item[1].txt", cwd=nested).returncode, 0)
        self.assertEqual(
            json.loads(self.cli("../notes.md", cwd=nested).stdout)["category"],
            "review-invalid-repository-path",
        )

    def test_flags_symlink_without_following_it_and_accepts_explicit_path(self):
        hidden = self.root / "hidden.txt"
        hidden.write_text("password: fictitious-hidden", encoding="utf-8")
        (self.root / "evidence/link").symlink_to(hidden)
        self.git("add", "evidence/link")
        result = self.cli()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(
            json.loads(result.stdout),
            {"path": "evidence/link", "members": [], "category": "review-nonregular-file"},
        )
        (self.root / "notes.md").write_text("clean notes", encoding="utf-8")
        self.git("add", "notes.md")
        self.assertEqual(self.cli("notes.md").returncode, 0)
        self.assertEqual(self.cli("missing.md").returncode, 1)

    def test_scans_a_release_archive_without_staging_it(self):
        archive = self.root / "release.tar.gz"
        recorded_zip = zipped([("notes.txt", b"work /home/synthetic-user/result")])
        evidence = tarred([("recorded.zip", recorded_zip)])
        archive.write_bytes(tarred([("evidence.tar.gz", evidence)]))
        result = self.cli("--file", str(archive))
        self.assertEqual(result.returncode, 1)
        self.assertEqual(
            json.loads(result.stdout),
            {
                "path": "release.tar.gz",
                "members": ["evidence.tar.gz", "recorded.zip", "notes.txt"],
                "category": "private-path",
            },
        )


if __name__ == "__main__":
    unittest.main()
