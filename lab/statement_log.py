"""Read the statements that a PostgreSQL server logged with log_statement = all."""

import re

# "<prefix><severity>:  <message>" with the default prefix "%m [%p] ", or with the prefix
# of the lab fixtures, which name the application in a further field.
ENTRY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9:.]+ \S+ \[([0-9]+)\] (?:\[[^\]]*\] )?([A-Z0-9]+):  (.*)")
LITERAL = re.compile(r"'(?:[^']|'')*'")


def statements(text):
    """The (backend PID, statement) pairs of a server log, in log order.

    A statement of several lines continues on lines that start with a tab.
    White space inside a statement is reduced to single spaces.
    """
    found, current = [], None
    for line in text.splitlines():
        entry = ENTRY.fullmatch(line)
        if entry is not None and entry[2] == "LOG" and entry[3].startswith("statement: "):
            current = [int(entry[1]), entry[3][len("statement: "):]]
            found.append(current)
        elif current is not None and entry is None and line.startswith("\t"):
            current[1] += "\n" + line[1:]
        else:
            current = None
    return [(pid, " ".join(sql.split())) for pid, sql in found]


def shape(statement):
    """The statement with every string literal replaced: what requests of other names share."""
    return LITERAL.sub("'?'", statement)
