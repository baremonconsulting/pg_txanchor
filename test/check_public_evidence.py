#!/usr/bin/env python3
"""Check staged public evidence for signals that need confidentiality review.

Run from any directory in the checkout. The default scope is evidence/.
Pass repository-relative files or directories, or use . for the entire tree.
Stage the exact proposed bytes first. Use --file to scan standalone release
materials without staging them. Output is JSON Lines with coordinates and
categories.
"""

import argparse
import ipaddress
import io
import json
import re
import stat
import struct
import subprocess
import tarfile
import zipfile
import zlib
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath


RULES = {
    "private-path": re.compile(
        r"/(?:home/(?!runner(?:/|\b(?![-.])))|Users/|root/|var/lib/[^/\s]+/)|"
        r"\b[A-Z]:[\\/](?:Users|Documents and Settings)[\\/]", re.I
    ),
    "network-address": re.compile(
        r"(?<![\w.-])(?:[a-z0-9_-]{1,63}\.){1,32}"
        r"(?:internal|corp|lan|local)(?![\w-]|\.[\w.-])", re.I
    ),
    "review-confluence-link": re.compile(
        r"\bhttps?://[a-z0-9-]{1,63}\.atlassian\.net/wiki/(?:spaces|pages|x)/", re.I
    ),
    "review-jira-link": re.compile(
        r"\bhttps?://[a-z0-9-]{1,63}\.atlassian\.net/(?:browse/|jira/|issues[/\?])", re.I
    ),
    "agent-metadata": re.compile(
        r"\b(?:agent[_. /-]+(?:exact[_. /-]+)?(?:model|transcript|prompt|handoff|runtime)|"
        r"model[_. /-]+(?:effort|reasoning)|system[_. -]+prompt)\b", re.I
    ),
    "commercial-information": re.compile(
        r"\b(?:commercial strategy|revenue scenarios?|pricing hypothes[ie]s|"
        r"partner negotiations?|customer hypotheses)\b", re.I
    ),
    "credential": re.compile(
        r"-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----|"
        r"\b[a-z][a-z0-9+.-]*://[^/:@\s]+:[^/@\s]+@|"
        r"\b(?:authorization\s*[:=]\s*(?:basic|bearer)\s+|"
        r"(?:password|passwd|secret|api[_-]?key|access[_-]?token)[\"']?\s*[:=]\s*"
        r"[\"']?)[\w+/=-]+", re.I
    ),
}
IDENTITY = re.compile(
    r"\b(?:hostname|hostaddr|runner[_. -]+name|ssh[_. -]+user)[\"']?\s*[:=]\s*"
    r"[\"']?([a-z0-9_][a-z0-9_.-]*)", re.I
)
GENERIC_IDENTITIES = {
    "runner", "github-hosted", "localhost", "localhost.localdomain",
    "primary", "standby", "writer", "reader",
}
GENERIC_ARCHIVE_ACCOUNTS = GENERIC_IDENTITIES | {"root", "nobody", "nogroup", "users", "wheel"}
EMAIL_ADDRESS = re.compile(
    r"(?<![\w.+-])[a-z0-9._%+-]+@([a-z0-9-]+(?:\.[a-z0-9-]+)+)(?![\w.-])", re.I
)
EXAMPLE_DOMAINS = {"example.com", "example.org", "example.net"}
IP_LITERAL = re.compile(
    r"(?<![\w.])\d{1,3}(?:\.\d{1,3}){3}(?!\w|\.[\w.])|"
    r"(?<![\w:])(?:[0-9a-f]{0,4}:){2,8}[0-9a-f:.]{0,39}(?![\w:])", re.I
)
OPENJDK_VERSION_PREFIX = re.compile(
    r'(?:\b|\\[nr])(?:openjdk version \\?"|OpenJDK (?:Runtime Environment|64-Bit Server VM) \(build )\Z'
)
OPENJDK_VERSION_SUFFIX = re.compile(r'\\?"|\+\d')
DOCUMENTATION_NETWORKS = tuple(
    ipaddress.ip_network(network)
    for network in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24", "2001:db8::/32")
)
UNSUPPORTED_SUFFIXES = (".7z", ".rar", ".bz2", ".xz", ".zst", ".lz4", ".lzma", ".cab", ".jar")
UNSUPPORTED_MAGIC = (b"7z\xbc\xaf\x27\x1c", b"Rar!", b"BZh", b"\xfd7zXZ\x00",
                     b"\x28\xb5\x2f\xfd", b"\x04\x22\x4d\x18", b"MSCF")
ZIP_LOCAL = b"PK\x03\x04"
ZIP_END = b"PK\x05\x06"
GZIP_MAGIC = b"\x1f\x8b"
GZIP_CHUNK_BYTES = 64 * 1024
NONPRINTING = re.compile(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]")


@dataclass(frozen=True)
class Limits:
    item_bytes: int = 32 * 1024 * 1024
    expanded_bytes: int = 96 * 1024 * 1024
    archive_depth: int = 4
    archive_members: int = 4096


# A packaged source tree contains evidence archives inside its own archive.
RELEASE_LIMITS = Limits(
    item_bytes=96 * 1024 * 1024,
    expanded_bytes=384 * 1024 * 1024,
    archive_depth=6,
    archive_members=16384,
)


@dataclass(frozen=True, order=True)
class Finding:
    path: str
    members: tuple[str, ...]
    category: str


class ReviewRequired(Exception):
    """Stop reading the current item and report a fixed category."""


class TarBuffer(io.BytesIO):
    reading_metadata = True

    def read(self, size=-1):
        # tarfile reads extension records before yielding their logical member.
        if self.reading_metadata and (size < 0 or size > 64 * 1024):
            raise ReviewRequired("review-byte-limit")
        return super().read(size)


def classify(text):
    # JSON sometimes escapes a forward slash in an otherwise literal path.
    text = text.replace(r"\/", "/")
    categories = {category for category, rule in RULES.items() if rule.search(text)}
    for match in IDENTITY.finditer(text):
        value = match[1].lower().rstrip(".")
        if value in GENERIC_IDENTITIES or value.endswith((".example", ".example.com", ".example.org", ".example.net")):
            continue
        categories.add("infrastructure-identity")
        break
    for domain in EMAIL_ADDRESS.findall(text):
        domain = domain.lower()
        if domain not in EXAMPLE_DOMAINS and not domain.endswith(".example"):
            categories.add("email-address")
            break
    for match in IP_LITERAL.finditer(text):
        # A four-part OpenJDK version can have the same shape as IPv4.
        start, end = match.span()
        if (
            ":" not in match[0]
            and OPENJDK_VERSION_PREFIX.search(text, max(0, start - 48), start)
            and OPENJDK_VERSION_SUFFIX.match(text, end)
        ):
            continue
        try:
            address = ipaddress.ip_address(match[0].rstrip("."))
        except ValueError:
            continue
        if not (address.is_loopback or address.is_unspecified
                or any(address in network for network in DOCUMENTATION_NETWORKS)):
            categories.add("network-address")
            break
    return categories


class EvidenceScan:
    def __init__(self, path, limits, file_number=None):
        self.limits = limits
        self.expanded = limits.expanded_bytes
        self.members_left = limits.archive_members
        path_categories = classify(path)
        unsafe = NONPRINTING.search(path)
        # Keep distinct coordinates for redacted index paths.
        redacted = f"[tracked file {file_number}]" if file_number else "[tracked file]"
        self.path = redacted if path_categories or unsafe else path
        self.findings = {Finding(self.path, (), category) for category in path_categories}
        if unsafe:
            self.record((), "review-unsafe-file-name")

    def record(self, members, category):
        self.findings.add(Finding(self.path, members, category))

    def text(self, members, text):
        for category in classify(text):
            self.record(members, category)

    def use_member(self):
        if self.members_left == 0:
            raise ReviewRequired("review-member-limit")
        self.members_left -= 1

    def bytes_available(self, count=0):
        return min(self.expanded, self.limits.item_bytes - count)

    def read_member(self, stream, size):
        if size < 0:
            raise ReviewRequired("review-unreadable-archive")
        if size > self.bytes_available():
            raise ReviewRequired("review-byte-limit")
        data = stream.read(size + 1)
        if len(data) != size:
            raise ReviewRequired("review-unreadable-archive")
        self.expanded -= len(data)
        return data

    def member_coordinates(self, parents, name, number):
        unsafe = (
            name.startswith(("/", "\\")) or re.match(r"[a-zA-Z]:", name)
            or ".." in name.replace("\\", "/").split("/") or NONPRINTING.search(name)
        )
        categories = classify(name)
        if unsafe:
            categories.add("review-unsafe-member-name")
        members = (*parents, f"[member {number}]" if categories else name)
        for category in categories:
            self.record(members, category)
        return members

    def gzip_header(self, data, start, members):
        # RFC 1952 encodes optional original filenames and comments as Latin-1.
        end = min(len(data), start + GZIP_CHUNK_BYTES)
        if end - start < 10 or data[start:start + 2] != GZIP_MAGIC:
            raise ReviewRequired("review-unreadable-archive")
        flags = data[start + 3]
        offset = start + 10
        if flags & 4:
            if offset + 2 > end:
                raise ReviewRequired("review-unreadable-archive")
            offset += 2 + struct.unpack_from("<H", data, offset)[0]
        for flag in (8, 16):
            if flags & flag:
                terminator = data.find(b"\x00", offset, end)
                if terminator < 0:
                    raise ReviewRequired("review-unreadable-archive")
                self.text(members, data[offset:terminator].decode("latin-1"))
                offset = terminator + 1
        if offset > end:
            raise ReviewRequired("review-unreadable-archive")

    def gunzip(self, data, members):
        if not data:
            raise ReviewRequired("review-unreadable-archive")
        output = bytearray()
        offset = 0
        while offset < len(data):
            self.use_member()
            self.gzip_header(data, offset, members)
            decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
            while not decoder.eof:
                if offset == len(data):
                    raise ReviewRequired("review-unreadable-archive")
                chunk = data[offset:offset + GZIP_CHUNK_BYTES]
                limit = self.bytes_available(len(output))
                expanded = decoder.decompress(chunk, limit + 1)
                if len(expanded) > limit:
                    raise ReviewRequired("review-byte-limit")
                output.extend(expanded)
                self.expanded -= len(expanded)
                offset += len(chunk) - len(decoder.unused_data)
            # RFC 1952 permits concatenated members. Ignore conventional zero padding.
            while offset < len(data) and data[offset] == 0:
                offset += 1
        return output

    def scan_zip(self, data, members, depth, end):
        # Bound central-directory entries before ZipFile builds its index.
        if end < 0 or len(data) - end < 22:
            raise ReviewRequired("review-unreadable-archive")
        if not data.startswith((ZIP_LOCAL, ZIP_END)):
            raise ReviewRequired("review-unsupported-archive")
        disk, central_disk, local_count, count, size, offset, comment_size = (
            struct.unpack_from("<4H2LH", data, end + 4)
        )
        if disk or central_disk or local_count != count or offset + size != end:
            raise ReviewRequired("review-unsupported-archive")
        if end + 22 + comment_size != len(data):
            raise ReviewRequired("review-unreadable-archive")
        if max(count, data.count(b"PK\x01\x02", offset, end)) > self.members_left:
            raise ReviewRequired("review-member-limit")
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            if len(archive.infolist()) != count:
                raise ReviewRequired("review-unreadable-archive")
            self.text(members, archive.comment.decode("utf-8"))
            for number, item in enumerate(archive.infolist(), 1):
                self.use_member()
                coordinates = self.member_coordinates(members, item.orig_filename, number)
                self.scan_zip_member(archive, item, coordinates, depth)

    def scan_zip_member(self, archive, item, members, depth):
        try:
            self.text(members, item.comment.decode("utf-8"))
            mode = stat.S_IFMT(item.external_attr >> 16) if item.create_system == 3 else 0
            if mode not in (0, stat.S_IFDIR, stat.S_IFREG):
                raise ReviewRequired("review-unsupported-archive-entry")
            if item.flag_bits & 1:
                raise ReviewRequired("review-encrypted-archive")
            if item.is_dir() and not item.file_size:
                return
            if item.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
                raise ReviewRequired("review-unsupported-archive")
            if item.file_size > self.bytes_available():
                raise ReviewRequired("review-byte-limit")
            with archive.open(item) as stream:
                data = self.read_member(stream, item.file_size)
            self.scan(data, item.orig_filename, members, depth)
        except ReviewRequired as exc:
            self.record(members, str(exc))
        except (UnicodeError, OSError, RuntimeError, EOFError, zipfile.BadZipFile, zlib.error):
            self.record(members, "review-unreadable-archive")

    def scan_tar(self, data, members, depth):
        with TarBuffer(data) as buffer, tarfile.open(fileobj=buffer, mode="r:") as archive:
            for number, item in enumerate(archive, 1):
                self.use_member()
                coordinates = self.member_coordinates(members, item.name, number)
                accounts = {item.uname.lower(), item.gname.lower()} - {""}
                if accounts - GENERIC_ARCHIVE_ACCOUNTS:
                    self.record(coordinates, "infrastructure-identity")
                for value in item.pax_headers.values():
                    self.text(coordinates, value)
                if item.isdir() and not item.size:
                    continue
                if not item.isreg() or item.issparse():
                    self.record(coordinates, "review-unsupported-archive-entry")
                    continue
                try:
                    with archive.extractfile(item) as stream:
                        buffer.reading_metadata = False
                        try:
                            payload = self.read_member(stream, item.size)
                        finally:
                            buffer.reading_metadata = True
                    self.scan(payload, item.name, coordinates, depth)
                except ReviewRequired as exc:
                    self.record(coordinates, str(exc))
                except (OSError, EOFError, tarfile.TarError):
                    self.record(coordinates, "review-unreadable-archive")
            # tarfile can stop at an invalid header after a valid first member.
            tail = data[archive.offset:]
            if not (len(tail) >= 1024 and len(tail) % 512 == 0 and not tail.strip(b"\x00")):
                raise ReviewRequired("review-unreadable-archive")
            for value in archive.pax_headers.values():
                self.text(members, value)

    def scan(self, data, name, members, depth=0):
        try:
            if len(data) > self.limits.item_bytes:
                raise ReviewRequired("review-byte-limit")
            name = name.lower()
            if data.startswith(UNSUPPORTED_MAGIC):
                raise ReviewRequired("review-unsupported-archive")
            zip_end = data.rfind(ZIP_END, max(0, len(data) - 65557))
            if data.startswith(GZIP_MAGIC) or name.endswith((".gz", ".tgz")):
                if depth >= self.limits.archive_depth:
                    raise ReviewRequired("review-depth-limit")
                inner_name = name[:-3] if name.endswith(".gz") else ""
                if name.endswith(".tgz"):
                    inner_name = name[:-4] + ".tar"
                self.scan(self.gunzip(data, members), inner_name, members, depth + 1)
            elif data[257:262] == b"ustar" or name.endswith(".tar"):
                if depth >= self.limits.archive_depth:
                    raise ReviewRequired("review-depth-limit")
                self.scan_tar(data, members, depth + 1)
            elif data.startswith(ZIP_LOCAL) or zip_end >= 0 or name.endswith(".zip"):
                if depth >= self.limits.archive_depth:
                    raise ReviewRequired("review-depth-limit")
                self.scan_zip(data, members, depth + 1, zip_end)
            elif name.endswith(UNSUPPORTED_SUFFIXES):
                raise ReviewRequired("review-unsupported-archive")
            elif b"\x00" in data:
                raise ReviewRequired("review-binary-content")
            else:
                try:
                    self.text(members, data.decode("utf-8"))
                except UnicodeDecodeError:
                    self.record(members, "review-binary-content")
        except ReviewRequired as exc:
            self.record(members, str(exc))
        except (ValueError, OSError, RuntimeError, EOFError, OverflowError, IndexError,
                struct.error, tarfile.TarError, zipfile.BadZipFile, zlib.error):
            self.record(members, "review-unreadable-archive")


def scan_bytes(path, data, *, limits=Limits()):
    scan = EvidenceScan(path, limits)
    scan.scan(data, path, ())
    return sorted(scan.findings)


def git(*args):
    return subprocess.run(
        ["git", *args], check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
    ).stdout


def scan_index(paths, limits):
    seen = set()
    for path in paths:
        relative = PurePosixPath(path)
        if not path or relative.is_absolute() or ".." in relative.parts:
            yield Finding("[index]", (), "review-invalid-repository-path")
            continue
        pathspec = ":(top)" if relative == PurePosixPath(".") else f":(top,literal){path}"
        entries = git("ls-files", "-z", "--stage", "--full-name", "--", pathspec)
        if not entries:
            yield Finding("[index]", (), "review-no-tracked-files")
            continue
        for entry in entries[:-1].split(b"\x00"):
            if entry in seen:
                continue
            seen.add(entry)
            metadata, name = entry.split(b"\t", 1)
            mode, digest, stage = metadata.decode("ascii").split()
            path = name.decode("utf-8", errors="surrogateescape")
            scan = EvidenceScan(path, limits, len(seen))
            if stage != "0":
                scan.record((), "review-unmerged-file")
            elif mode not in ("100644", "100755"):
                scan.record((), "review-nonregular-file")
            else:
                try:
                    if int(git("cat-file", "-s", digest)) > limits.item_bytes:
                        scan.record((), "review-byte-limit")
                    else:
                        scan.scan(git("cat-file", "blob", digest), path, ())
                except (OSError, ValueError, subprocess.CalledProcessError):
                    scan.record((), "review-unreadable-file")
            yield from scan.findings


def scan_file(path, limits):
    scan = EvidenceScan(path.name, limits)
    if path.is_symlink() or not path.is_file():
        scan.record((), "review-nonregular-file")
    else:
        try:
            with path.open("rb") as stream:
                data = stream.read(limits.item_bytes + 1)
            scan.scan(data, path.name, ())
        except OSError:
            scan.record((), "review-unreadable-file")
    return scan.findings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "paths", nargs="*",
        help="staged repository-relative paths (default: evidence/ when no paths or files are given)",
    )
    parser.add_argument(
        "--file", action="append", type=Path, default=[],
        help="standalone public document or archive; repeat for multiple files",
    )
    args = parser.parse_args()
    limits = Limits()
    paths = args.paths or ([] if args.file else ["evidence"])
    try:
        # Keep the repository prefix in coordinates when called in a subdirectory.
        findings = set(scan_index(paths, limits))
    except (OSError, subprocess.CalledProcessError):
        findings = {Finding("[index]", (), "review-unreadable-index")}
    for path in args.file:
        findings.update(scan_file(path, RELEASE_LIMITS))
    for finding in sorted(findings):
        print(json.dumps(asdict(finding)))
    return int(bool(findings))


if __name__ == "__main__":
    raise SystemExit(main())
