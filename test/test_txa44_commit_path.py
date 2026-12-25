"""TXA-44 T29: the COMMIT, ABORT and PREPARE branches of the transaction
callback, and every extension function they call, call only names known to
neither allocate nor raise an error.  Report delivery happens at the end of
the message, so these branches must stay as they were.  The scan fails
closed: a name outside the allowlist, or a branch it cannot find, fails."""

import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
EVENTS = ("XACT_EVENT_COMMIT", "XACT_EVENT_ABORT", "XACT_EVENT_PREPARE")
ALLOWED = {
    # Extension functions, whose bodies the scan reads too.
    "txa_clear_result", "txa_commit_result", "txa_result_survives",
    # Server functions that neither allocate nor raise an error.
    "GetFlushRecPtr", "GetSystemIdentifier", "GetCurrentTransactionStopTimestamp",
    "GetTopFullTransactionIdIfAny", "GetCurrentTransactionStartTimestamp",
    "GetCurrentStatementStartTimestamp",
    # C library functions and macros.
    "memset", "memcpy", "XLogRecPtrIsValid", "FullTransactionIdEquals", "IS_VALID_TIMESTAMP",
    # The guard of checked builds.
    "START_CRIT_SECTION", "END_CRIT_SECTION",
}
KEYWORDS = {"if", "else", "while", "for", "do", "switch", "return", "sizeof"}
LEXEMES = re.compile(r'/\*.*?\*/|//[^\n]*|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'', re.S)


def blank(source):
    """Comments and literals as spaces, keeping the offsets and line breaks."""
    return LEXEMES.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), source)


def closing(text, start, opening, close):
    """The index of the bracket that closes the one at start."""
    depth = 0
    for i in range(start, len(text)):
        if text[i] == opening:
            depth += 1
        elif text[i] == close:
            depth -= 1
            if depth == 0:
                return i
    raise LookupError("unbalanced %s at offset %d" % (opening, start))


def body(source, name):
    """The braced body of the definition of function name, or None."""
    match = re.search(r"(?m)^%s\([^;{]*\)\s*\{" % re.escape(name), source)
    if match is None:
        return None
    start = match.end() - 1
    return source[start:closing(source, start, "{", "}") + 1]


def branch(callback):
    """The block of the if statement whose condition names all three events."""
    for match in re.finditer(r"\bif\s*\(", callback):
        start = match.end() - 1
        end = closing(callback, start, "(", ")")
        condition = callback[start:end + 1]
        if all(re.search(r"\b%s\b" % event, condition) for event in EVENTS):
            rest = callback[end + 1:]
            block = rest.lstrip()
            if not block.startswith("{"):
                return None
            offset = end + 1 + len(rest) - len(block)
            return callback[offset:closing(callback, offset, "{", "}") + 1]
    return None


def calls(text):
    return {m.group(1) for m in re.finditer(r"\b([A-Za-z_]\w*)\s*\(", text)} - KEYWORDS


def extension_source():
    return "\n".join(path.read_text(encoding="utf-8")
                     for path in sorted((ROOT / "src").glob("*.c")))


def scan(source):
    """The branch and the called names outside the allowlist, read through
    every extension function that the branch calls."""
    source = blank(source)
    callback = body(source, "txa_xact_callback")
    if callback is None:
        raise LookupError("txa_xact_callback not found")
    block = branch(callback)
    if block is None:
        raise LookupError("the COMMIT, ABORT and PREPARE branch not found")
    unknown, seen, pending = set(), set(), [block]
    while pending:
        for name in calls(pending.pop()):
            if name in seen:
                continue
            seen.add(name)
            if name not in ALLOWED:
                unknown.add(name)
                continue
            inner = body(source, name)
            if inner is not None:
                pending.append(inner)
    return block, unknown


def insert_after_brace(source, name):
    """source with a call to palloc at the start of the body of function name."""
    match = re.search(r"(?m)^%s\([^;{]*\)\s*\{" % re.escape(name), source)
    return source[:match.end()] + "\n    (void) palloc(1);" + source[match.end():]


class CommitPathTests(unittest.TestCase):
    def setUp(self):
        self.source = extension_source()

    def test_branches_call_only_allowed_names(self):
        block, unknown = scan(self.source)
        self.assertEqual(unknown, set())
        self.assertIn("txa_commit_result", calls(block))

    def test_branch_is_a_critical_section_in_checked_builds(self):
        block, _ = scan(self.source)
        self.assertRegex(block, r"^\{\s*#ifdef USE_ASSERT_CHECKING\s+START_CRIT_SECTION\(\);"
                                r"\s*#endif\s")
        self.assertRegex(block, r"\s#ifdef USE_ASSERT_CHECKING\s+END_CRIT_SECTION\(\);"
                                r"\s*#endif\s*\}$")

    def test_scan_finds_a_disallowed_call_in_the_branch(self):
        source = self.source.replace("        message_folded = false;\n        if (!txa_result_survives(event))",
                                     "        message_folded = false;\n        (void) psprintf(\"x\");"
                                     "\n        if (!txa_result_survives(event))", 1)
        self.assertNotEqual(source, self.source)
        self.assertEqual(scan(source)[1], {"psprintf"})

    def test_scan_reads_the_functions_that_the_branch_calls(self):
        for name in ("txa_commit_result", "txa_clear_result", "txa_result_survives"):
            with self.subTest(name=name):
                self.assertEqual(scan(insert_after_brace(self.source, name))[1], {"palloc"})

    def test_scan_ignores_comments_and_literals(self):
        source = self.source.replace("        txa_clear_result();",
                                     "        /* palloc(1) */\n        txa_clear_result();", 1)
        self.assertNotEqual(source, self.source)
        self.assertEqual(scan(source)[1], set())

    def test_scan_fails_closed_without_the_branch(self):
        source = self.source.replace("event == XACT_EVENT_PREPARE", "event == XACT_EVENT_PRE_PREPARE")
        self.assertNotEqual(source, self.source)
        with self.assertRaises(LookupError):
            scan(source)
        with self.assertRaises(LookupError):
            scan(self.source.replace("txa_xact_callback(XactEvent", "txa_callback(XactEvent"))


if __name__ == "__main__":
    unittest.main()
