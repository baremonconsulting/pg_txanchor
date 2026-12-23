import pathlib
import re
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


def squeeze(text):
    return re.sub(r"\s+", " ", text)


def comment(text):
    """The words of C comments, without the leading asterisks of their lines."""
    return squeeze(re.sub(r"\n\s*\*(?!/)", "\n", text))


def section(text, start, end):
    return text.split(start, 1)[1].split(end, 1)[0]


class Txa52RememberedChecksTests(unittest.TestCase):
    """The remembered checks of TXA-52 and how the documents state their limits."""

    def guide(self):
        return squeeze(section(read("lab/README.md"), "### Remembered checks", "\n### "))

    def test_the_commit_window_has_no_upper_limit(self):
        guide = self.guide()
        for words in ("has no upper limit", "`COMMIT PREPARED`", "replay on a standby",
                      "owner of the extension or a superuser"):
            self.assertIn(words, guide)
        self.assertNotIn("one statement later", guide)

    def test_no_wait_for_pg_depend_also_answers_from_before_the_holders_commit(self):
        guide = self.guide()
        for words in ("lock timeout, statement timeout, deadlock or cancel",
                      "from before that commit"):
            self.assertIn(words, guide)

    def test_history_identity_names_the_clock_tick_and_the_vanished_errors(self):
        guide = self.guide()
        for words in ("tick of the file system clock", "limit of open files"):
            self.assertIn(words, guide)
        words = comment(read("src/txa_history.c").split("typedef struct TxaKnownHistory", 1)[0])
        self.assertIn("tick of the file system clock", words)

    def test_changelog_does_not_overstate_the_saved_parse(self):
        changelog = read("CHANGELOG.md")
        heading = "## Unreleased (library only, SQL version 0.6.0)"
        self.assertIn(heading, changelog)
        entry = squeeze(section(changelog, heading, "\n## "))
        self.assertNotIn("only the first time", entry)
        for words in ("shorter than 1024 bytes", "membership"):
            self.assertIn(words, entry)

    def test_call_check_comment_names_the_commit_window(self):
        source = read("src/pg_txanchor.c")
        words = comment(source.split("static TxaCall\ntxa_known_call(", 1)[0].rsplit("/*", 1)[1])
        for phrase in ("ProcArrayEndTransaction", "AtEOXact_Inval", "no upper bound"):
            self.assertIn(phrase, words)

    def test_pg_proc_callback_reports_nothing(self):
        source = read("src/pg_txanchor.c")
        body = source.split("txa_known_calls_callback(Datum arg", 1)[1].split("\n}\n", 1)[0]
        self.assertNotRegex(body, r"\b(elog|ereport|txa_forget_known_calls)\b")


if __name__ == "__main__":
    unittest.main()
