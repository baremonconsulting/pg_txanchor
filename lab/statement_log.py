"""Read what a PostgreSQL server logged: its entries, the statements among them with log_statement = all,
and the errors."""

import re

# "<prefix><severity>:  <message>" with the default prefix "%m [%p] ", or with the prefix
# of the lab fixtures, which name the application in a further field.
ENTRY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9:.]+ \S+ \[([0-9]+)\] (?:\[[^\]]*\] )?([A-Z0-9]+):  (.*)")
LITERAL = re.compile(r"'(?:[^']|'')*'")


def entries(text):
    """The (backend PID, severity, message) of every entry of a server log, in log order.

    A message of several lines continues on lines that start with a tab."""
    found, current = [], None
    for line in text.splitlines():
        entry = ENTRY.fullmatch(line)
        if entry is not None:
            current = [int(entry[1]), entry[2], entry[3]]
            found.append(current)
        elif current is not None and line.startswith("\t"):
            current[2] += "\n" + line[1:]
        else:
            current = None
    return [tuple(entry) for entry in found]


def statement(severity, message):
    """The statement of an entry, with its white space reduced to single spaces, or None."""
    if severity == "LOG" and message.startswith("statement: "):
        return " ".join(message[len("statement: "):].split())
    return None


def statements(text):
    """The (backend PID, statement) pairs of a server log, in log order."""
    found = [(pid, statement(severity, message)) for pid, severity, message in entries(text)]
    return [(pid, sql) for pid, sql in found if sql is not None]


def errors(text):
    """The (backend PID, message) pairs of the errors in a server log, in log order.  A client that
    asks for error codes alone never receives these messages."""
    return [(pid, message.partition("\n")[0]) for pid, severity, message in entries(text)
            if severity in ("ERROR", "FATAL")]


def shape(statement):
    """The statement with every string literal replaced: what requests of other names share."""
    return LITERAL.sub("'?'", statement)
