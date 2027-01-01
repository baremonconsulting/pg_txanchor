# TXAnchor PostgreSQL 19 lab

The lab uses disposable PostgreSQL clusters and synthetic data on loopback-only ports. TXA-1 uses a primary and streaming standby for ordinary physical replay. TXA-2 also uses separate clusters for the WAL boundary and durability controls.

## Build and validate

```bash
sudo apt-get install bison flex libicu-dev libipc-run-perl libreadline-dev libssl-dev zlib1g-dev python3-psycopg2 shellcheck
export TXA_BUILD_ROOT="$(mktemp -d /var/tmp/pg_txanchor-build.XXXXXX)"
LAB_ROOT="$TXA_BUILD_ROOT" ./lab/build_pg19.sh
export PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config"
export LAB_ROOT="$(mktemp -d /var/tmp/pg_txanchor-lab.XXXXXX)"
export PRIMARY_PORT=15491 STANDBY_PORT=15492
./lab/start_lab.sh
./lab/verify_exact_capture.sh
PGHOST=127.0.0.1 PGPORT="$PRIMARY_PORT" make installcheck PG_CONFIG="$PG_CONFIG"
./lab/verify_replay.sh
./lab/stop_lab.sh
```

The build checks that `REL_19_0` resolves to `5c839a2a08b9b87a349be97371fac6c5a2873b10`. It installs `pg_walinspect`, enables assertions, debug symbols, OpenSSL and TAP support, and writes the resolved source and build options to `$TXA_BUILD_ROOT/pg19-build-identity.txt`. The matrix uses Python 3.11 or newer with psycopg2.

The extension builds only against PostgreSQL 19.0. It captures and answers protected reads only on a server that reports the `server_version_num` of that build, because its parameter and statement checks read internals of that release and its replay and history reads rest on recovery behaviour verified on it. On a server of another minor release of PostgreSQL 19, for example after a minor update of the server packages, the library logs a warning and installs no hooks, so a server with `pg_txanchor` in `shared_preload_libraries` can still start. Every `arm` call with a valid request ID then returns `UNSUPPORTED:SERVER_VERSION_UNQUALIFIED`, `validate` returns `UNSUPPORTED` with the identity of the backend but without replay positions or history, `history` returns `HISTORY_UNKNOWN`, and `capabilities` answers as before. `negotiate` reports the state `SERVER_VERSION_UNQUALIFIED` with no capability word, and the laboratory client refuses a session there after two statements, its session settings and the negotiation. A server of another major release rejects the library, so a server that preloads it does not start. `lab/verify_unqualified_server.sh` checks the behaviour on another minor release. `PG_CONFIG` names that server in a disposable installation: the script copies the library and SQL files of the qualified installation into it, as a minor update leaves them, and leaves them there. It starts that server with the library preloaded and checks the warning, `arm` with extension versions 0.2.0, 0.3.0 and 0.5.0, `capture_write`, `take_commit_token`, the read functions, the answer of `negotiate` with extension version 0.7.0, a writer and a reader session of the laboratory client (`lab/verify_unqualified_client.py`), a late load without preload and the server log scan. With `UNQUALIFIED_GDB_PREFIX` set, for example to `sudo -n timeout -k 5s 60s` as in CI, it also reads the postmaster with gdb and checks that no hook and no transaction callback of the library is set. It refuses to run as root or to replace files of another pg_txanchor build in that installation. It also refuses an `UNQUALIFIED_ROOT` that is not empty, a port that is in use, invalid or in the ephemeral range (default 15542), the qualified release itself and another major version. CI runs the script against the pinned source with its version raised to 19.1. That shows the version check, not that a real minor release keeps every symbol the library uses, so run the script against the server of each new minor release as well.

```bash
PG_CONFIG=/path/to/other-release/bin/pg_config \
  QUALIFIED_PG_CONFIG="$TXA_BUILD_ROOT/pg/REL_19_0/bin/pg_config" \
  UNQUALIFIED_ROOT=/tmp/unqualified-server ./lab/verify_unqualified_server.sh
```

The first start that passes the port checks stores the `pg_config` path and port assignments in `$LAB_ROOT/lab.conf`. Use a fresh `LAB_ROOT` for TXA-2 because the fixture enables prepared transactions. The boundary and durability scripts run independently with the same environment variables once the extension is installed. The fixture reserves `PRIMARY_PORT + 20`, `+ 21`, and `+ 30` through `+ 32`. Test cleanup stops the instances and preserves their data directories, logs and synthetic receipts.

Every lab port must lie outside the Linux ephemeral port range (`net.ipv4.ip_local_port_range`, 32768–60999 by default). Linux takes the local port of an outgoing connection from that range, so a client connection could hold a lab port while its server is stopped. `lab/loopback_ports.py` checks the ports before a script creates or starts a server. A port in the range, or one that another socket holds, stops the script with `BLOCKED` before it touches a cluster. `lab/start_lab.sh` also checks the reserved ports against the range, so a lab whose controls could not start later is refused before it is created; each control checks that its own ports are free when it starts. A lab created with other ports needs a fresh `LAB_ROOT`.

## Evidence

Use a neutral root such as `/var/tmp/pg_txanchor/<ticket>-<run-id>` for each new build and lab. GitHub-hosted runner paths under `/home/runner/` are acceptable. Keep secrets, hostnames, IP addresses, and email addresses out of published evidence. Keep raw WAL outside Git and keep each committed archive under 2 MB.

Keep the original logs and archives in private evidence storage. Use neutral paths and identifiers in the published copies under `final/` and `failures/`, and record what was normalized when repacking an archive. Each `source.sha256` identifies the tree validated in that run. Add a dated Amendments line when changing a narrative file such as `result.md`, and regenerate the applicable publication checksums in `SHA256SUMS`.

Stage the public copies and run `python3 test/check_public_evidence.py`. The check reads staged evidence, including compressed files and archive members. Its findings identify the file or archive member and the category for review. See the [publication check](../TESTING.md#evidence) for checking release materials.

## Continuous integration

The GitHub workflow runs the build, the TXA-2 matrix, PGXS regression, the replay proof and the TXA-3 matrix in two jobs. The `REL_19_0` job builds the pinned source above. Of these two jobs, only this job is evidence for a release. After the regression and replay proof, it also builds the pinned source with the version in `configure` set to 19.1, so that the server reports `server_version_num` 190001, and runs `lab/verify_unqualified_server.sh` against that server with the extension that the job installed. The `REL_19_STABLE` job builds the current head of the PostgreSQL 19 maintenance branch as an early warning for the next minor release. Its results are not release evidence. The workflow also runs every Monday and can be started manually. A failed `REL_19_STABLE` job does not fail the workflow for a push or pull request, but it fails the weekly and manual runs, so GitHub reports it. When the maintenance branch reports 19.1, the job will fail at the extension build until the extension is qualified for that release, because the extension builds only against PostgreSQL 19.0.

CI runs `lab/scan_server_logs.py` after the TXA-2 matrix, after the regression and replay proof once the lab servers have stopped, after the TXA-3 matrix, after the checks of the remembered results, after the negotiation checks and after the [shared-cycle checks](#validate-txa-61). Each scan reads every `*.log` file below the lab or TXA-3 root, so a line can be reported by more than one scan. A line that starts with `TRAP:` (a failed assertion) or has severity `PANIC` fails the step. So does the postmaster's message that a server process was terminated by a signal or exited with an exit code other than 0, such as `client backend (PID 4245) was terminated by signal 11: Segmentation fault` or `client backend (PID 4246) exited with exit code 2` (a backend exits so after `SIGQUIT`). Exit code 1 of a background worker is not reported: it asks the postmaster to restart the worker, and the logical replication launcher exits with it at every shutdown. After such a crash PostgreSQL restarts, so a test that does not watch the crashed process can still pass. A failed assertion aborts its process, so the termination by signal 6 that follows a `TRAP:` line of the same process belongs to that line and is not reported again, unless the server reinitialized, shut down or started in between. An immediate shutdown, as in the T06 durability control, logs no such message. `lab/known_server_log_issues.json` lists known PostgreSQL defects, the refs on which each one is accepted, and a link to the upstream fix. A line that matches an entry's pattern is reported as a warning instead. The only entry is the PostgreSQL 19.0 assertion at the end of recovery that upstream fixed in `REL_19_STABLE` commit `5fb0166`. It matches only that assertion's site, `procarray.c` line 2071, and only on `REL_19_0`, so the maintenance-branch job fails if it appears there. A directory or log file that cannot be read also fails the step. The TXA-3 artifact includes the server logs of every node.

```bash
python3 lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$LAB_ROOT" "$TXA3_ROOT"
```

Before the lab starts, CI runs `lab/verify_log_scan.sh`. It starts a throwaway server outside the lab and TXA-3 roots, on port 15541 by default (`CANARY_PORT`), and crashes two client backends on purpose: one with `SIGSEGV` and one with `SIGQUIT`, after which a backend exits with code 2. The step fails unless the scan reports exactly these two crashes. So every tested ref shows that PostgreSQL still logs a crash in the words the scan looks for. The script refuses a `CANARY_ROOT` that is not empty and a port that is in use, invalid or in the ephemeral range.

```bash
PG_CONFIG=/path/to/pg_config CANARY_ROOT=/tmp/log-scan-canary ./lab/verify_log_scan.sh
```

## Exact capture protocol

On an operator-provisioned direct connection, first send the negotiation
statement, `SELECT txanchor.negotiate()`, as a standalone simple-query statement
outside a transaction block. It loads the library on the backend and reports
whether the backend is ready; see
[contract negotiation](#contract-negotiation-experimental). Versions before
0.7.0 have no such function: there, load the library with a standalone
simple-query `SELECT txanchor.probe_version()`. Send each command as
a separate statement. Pass the arguments of an API call by position, as untyped
string literals or as parameters of type `text` or of no declared type, which
PostgreSQL resolves to `text`. The extension sees neither parse analysis nor
planning, so it judges a call by its text as well: a call with another argument,
such as a cast, an expression or a function call, a parameter declared with
another type, such as `varchar`, a call through another function, and a text
with a backslash before a quote count as another statement. A planner support
function, which only a superuser can install, can replace a call of another
function with an API call; the extension cannot see that, so such a call
qualifies. Start the transaction with a simple-query `BEGIN`, or with an
extended-protocol `BEGIN`. The extension sees no Parse: it learns the parameter
types of the unnamed statement only from a Bind of it. `arm` therefore qualifies
only while no named prepared statement has an unsupported parameter type and no
unnamed statement, including an empty or comment-only one, waits unbound: a Bind
with supported parameter types proves it, and the next unnamed Parse, a Close or
a simple-query statement removes it. An unnamed statement removed between
`BEGIN` and `arm` without a Bind makes `arm` return
`UNSUPPORTED:PROTOCOL_UNPROVED` too. A backend that loaded the library through
the extended protocol has not seen the earlier Parses, so it must run one
simple-query statement first. The same applies to a load through
`session_preload_libraries` or `local_preload_libraries`. It also applies, with
a preload through `shared_preload_libraries`, to a connection whose first
statement arrives in the extended protocol, because the Parse of that statement
comes before the first hook of the backend. A preloaded connection that starts
with a simple-query statement needs nothing more, and neither does a load on
demand while the portal of a top-level simple-query statement is the active
portal, such as a load by the negotiation statement, which calls the function
directly. What decides is the portal that is active when the library loads, not
the kind of statement. A load in a portal of its own, also inside a
simple-query statement, must be followed by one more simple-query statement:
for example a load in the portal in which `EXECUTE` runs a prepared statement,
or in the cursor portal in which a PL/pgSQL `FOR` loop runs its query. A client
that checks its connection with an empty extended-protocol
statement must bind it, replace it with another unnamed statement or run a
simple-query statement before `BEGIN`. After `arm`, a Parse executes no
statement and does not count by itself. A Bind is judged with the statement it
binds. A Bind of `EXPLAIN`, `DECLARE`, `CREATE TABLE AS` or `CALL` counts even
without an Execute, because parse analysis transforms the statement it carries.
A Bind with an unsupported parameter type makes the capture unsupported, as does
a function that is not built in, such as the input function of a type, when
parse analysis or a Bind runs it. The probe supports bound parameters and cached
DML plans when it can verify the original statement, the resolved parameter
types and the executed target.

A client can pipeline `BEGIN` with `arm` and `COMMIT` with `take_commit_token`,
one statement per Parse, so that capture adds no network exchange. If the
`COMMIT` fails, the server skips the rest of that pipeline segment, so `take`
does not run. Send a Sync before `BEGIN`, so that every segment with capture
starts with `BEGIN`. Without a Sync, statements before `BEGIN` in the segment
run in the transaction that `BEGIN` turns into a block, and `arm` returns
`UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS`. This includes the `take` of the
previous transaction, the rest of a procedure after its `COMMIT`, a Parse of a
later statement sent ahead of `BEGIN`, a Bind of any statement other than
`BEGIN`, even if a Close removes its statement or portal before `BEGIN`, and
a simple-query `BEGIN` sent after extended-protocol messages that had no Sync.
A statement whose transaction a `COMMIT` or `ROLLBACK` ends before `BEGIN`
does not count. Neither does an Execute of a cursor held from an earlier
transaction, before `BEGIN` or in the armed transaction. It returns rows that
the earlier transaction stored when it committed and takes no transaction
snapshot or transaction ID, so it cannot change what the armed transaction
writes. A catalog read for its output can still write WAL, by pruning a page
or writing a page image for hint bits, and that WAL counts like any other.
A `FETCH` or `MOVE` statement counts like any other statement. In a
transaction armed for application DML, an output function that is not built
in, such as that of an extension's data type, makes the capture unsupported
when the Execute sends its rows. The refusal covers only what the extension
observes. Before `arm`,
it misses C code that a superuser installed for a data type, such as the input
or typmod function of a base type, when parse analysis runs it in the
transaction of `arm` for a named Parse after `BEGIN`, or for a Describe that
analyses a prepared statement again after an invalidation, and such an output
function when an Execute of a held cursor runs it before `BEGIN` in the same
segment. In a database whose encoding is not UTF8, it also misses a
default conversion from UTF8 that a superuser installed, when the parser runs
it for a Unicode escape in the text of an API call.

```sql
BEGIN;
SELECT txanchor.arm('request-1');
INSERT INTO app_widget (id, label) VALUES (10, 'new');
UPDATE app_widget SET label = 'ready' WHERE id = 10;
COMMIT;
SELECT txanchor.take_commit_token('request-1');
```

Check for `ARMED` before using application DML capture. Versions 0.3.0 through 0.5.0 accept
direct `INSERT ... VALUES` or `DEFAULT VALUES`, single-table `UPDATE` and
single-table `DELETE` on ordinary permanent heaps. The probe checks the
original relation, the single executed target, the expressions and the
relation metadata. It accepts proved core scalar operations and core B-tree
index support on the allowed types. Native TOAST on the target is eligible.
Foreign-key checks qualify for the separately verified immediate,
nondeferrable `NO ACTION` and `RESTRICT` scope. Capture invalidates the
request on unproved effects, including rewrite rules, user triggers,
partitioning, sequence access and writes to temporary, unlogged or foreign
tables. A function call through the fastpath interface, such as libpq's
`PQfn` or its large-object functions (`lo_open`, `lo_read`, `lo_write` and the
others), counts as a statement of its own: inside the armed transaction it
makes the capture unsupported, and earlier in the same transaction it makes
`arm` return `UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS`. This applies to the API
functions and to `pg_current_xact_id_if_assigned()` as well, so call them as
SQL statements.

Savepoint creation and release and changes to `synchronous_commit` remain
eligible. Use standalone `SELECT pg_current_xact_id_if_assigned()` to observe
the top-level XID during the armed transaction. The 0.2.0 SQL API retains its
receipt-only scope until `ALTER EXTENSION pg_txanchor UPDATE`. Tests can call
`txanchor.capture_write(request_id, op_id, payload)`
once to insert an explicit receipt and verify its `CAPTURED` outcome.

The result belongs to that request and physical backend. Consume it once, in
the first standalone statement after COMMIT. A mismatched request discards
it. So does any transaction that a message of the client starts and that
ends before `take`, even an empty query or an Execute of a held cursor. A
`BEGIN` that discards it makes `arm` in the block that it starts return
`UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS`. Transactions that the server runs on
its own between messages of the client leave it: those that read the
notification queue for a listening session, while the session waits for the
client or just before ReadyForQuery, and those that accept invalidation
messages when the queue asks the backend to catch up. Only a clock that gives
two messages the same microsecond could keep the result after a transaction
of the client, and it is then still the result of the armed transaction.
Savepoint rollback, 2PC, an ineligible receipt table and asynchronous
commits are refused. A savepoint rollback between `BEGIN` and `arm`, including
the one after a failed Bind, makes `arm` return
`UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS`. Abort and durability outcomes follow
the existing transaction lifecycle.

The schema and API are restricted by default. See the [candidate role grants](#direct-read-candidate) for the application and diagnostics interfaces.

### Exact token v2

The 0.4.0 SQL upgrade selects v2 capture. Existing 0.2.0 and 0.3.0
installations issue their existing v1 tokens until upgrade. The candidate
validator and reference client return `UNSUPPORTED` for bounded v1 tokens.

```text
TXA1:v2:exact:<system-id>:<db-oid>:<insertion-tli>:<xid8>:<commit-start>:<commit-end>:<commit-time-us>:<ancestry>:<request-id>
```

The hard limit is 232 ASCII bytes. Identity fields use unsigned decimal and
LSNs use uppercase hexadecimal in PostgreSQL `high/low` notation. The commit
time is a signed decimal count of microseconds since 2000-01-01 00:00:00 UTC.
Request IDs contain at most 64 ASCII letters, digits, periods, underscores or
hyphens.

The ancestry value contains the first 32 lowercase hex characters of SHA-256
over the ordered parent entries. Encode each entry as decimal parent TLI,
a colon and a switchpoint written as 16 uppercase hex digits. Join entries
with `;`. Timeline 1 hashes an empty string. The probe reads at most 64 KiB
of current timeline history when arming and refuses missing or malformed
history with `UNSUPPORTED:HISTORY_UNKNOWN`. At COMMIT it checks the saved
timeline and copies the precomputed digest, record pointers and timestamp.

### Remembered checks

A backend remembers the results of three checks between statements, so that
each captured transaction repeats less work:

- The kind of API call of the last eight functions of schema `txanchor`, that
  is, whether the function belongs to the extension and which call its name
  makes. Every invalidation message that the backend accepts forgets them,
  also a message for another database or for a temporary table, and so does a
  change of `pg_proc`, so frequent catalog changes leave little to save. In a
  transaction that has an XID, or that holds a lock on `pg_depend` from another
  statement, the full check runs as before. The schema check and the lookup of
  the extension run on every call.
- What the parse of a statement text showed, for the last eight texts that
  capture parses again after PostgreSQL: the text of `arm`, of application DML
  and of a utility statement in an armed transaction. Only texts shorter than
  1024 bytes without a backslash before a quote are remembered. The DML target
  is still looked up by name every time, so the search path and the tables of
  the moment decide.
- The digest of the history file of the current timeline, while `lstat` shows a
  regular file with the device, inode, size, modification time and inode change
  time of the file last read. This assumes `pg_wal` on a local POSIX file
  system, where a write, truncation, change of mode, replacement or removal
  changes one of them, unless it keeps the size and falls within the same tick
  of the file system clock as the previous change; a new file created in that
  tick can also get the inode number of the removed one. Validation reads the
  file every time.

Tokens and refusals stay the same, with these exceptions:

- A change of extension membership is visible to new snapshots as soon as its
  commit is, but the committing backend queues its invalidation messages only
  later in the commit, after its transaction callbacks have run. Until then a
  remembered kind gives the result from before the change, while the full
  check with a new catalog snapshot, as every statement in READ COMMITTED
  takes, already sees it. The window is usually microseconds long but has no
  upper limit, because callbacks of other extensions run in it. The same holds
  for `COMMIT PREPARED` and for replay on a standby. Only the owner of the
  extension or a superuser can change membership.
- An API call with a remembered kind neither reads nor locks `pg_depend`. It
  does not wait for another session's lock on `pg_depend` or its index, so it
  neither fails with a lock timeout, statement timeout, deadlock or cancel
  during that wait nor sees a membership change that the holder of the lock
  commits at its end: it gives the result from before that commit. An
  `UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS` that the catalog read itself causes,
  by pruning a page or writing a page image for hint bits, becomes rarer.
- A repeated text does not send the parser's notices and warnings again, such
  as the notice that an identifier longer than 63 bytes is truncated. A
  second parse that would fail for lack of memory does not run.
- While the history file keeps its identity, `arm` does not open or read it.
  A transient failure to open or read it no longer makes `arm` return
  `UNSUPPORTED:HISTORY_UNKNOWN`, and the statement no longer fails when the
  backend has reached its limit of open files or cannot allocate the buffer
  for the file. A change of its content that keeps its identity, which
  PostgreSQL never makes, is not seen by `arm` until the identity changes or
  the connection ends.

None of these exceptions gives a token to a transaction that the code before
the change refuses for an effect of the application. Each result is one that
the code before the change also gives under some timing, page state or
environment.

With `client_min_messages` or `log_min_messages` at `debug2`, lines that start
with `pg_txanchor call check:` and `pg_txanchor history:` name the path of
each check. `lab/verify_call_cache.py` and `lab/verify_history_cache.py` check
the paths on a disposable writer and standby.

The full matrix checks at least 10,000 eligible application transactions across
at least 32 direct sessions and reruns the receipt-only controls. It matches
operation IDs, heap WAL and the top-level COMMIT independently of the token.
It also compares each v2 anchor's record interval, microsecond commit time and
ancestry digest with the decoded WAL and writer history.
The paired WAL test compares armed and unarmed application writes. T12a and
T12b also match the completed replay end on separate paused inclusive recovery
targets. [Evidence and recorded commands](../evidence/TXA-2/result.md)

### Contract negotiation (experimental)

Version 0.7.0 adds `txanchor.negotiate()`. A client calls it before the first
statement of the protocol to learn which contract the server offers and in which
state the backend is. The function, the format of its answer and the client
rules below are experimental and may change.

Send the call as a standalone statement, outside a transaction block and with
the simple query protocol, as the first statement on a connection:

```sql
SELECT txanchor.negotiate();
```

The statement is also the step that loads the library on the backend. The
answer is one `text` value: a JSON document in ASCII, shorter than 1024 bytes,
which the server returns on one line. It applies to the database in which it is
called.

```json
{"contracts": {"txa-physical/1": {"state": "ready"}},
 "capabilities": ["token-report"],
 "arming_modes": ["explicit"],
 "incarnation": {"system_identifier": "7613482950172846139",
                 "database_oid": 16384, "backend_pid": 40112,
                 "backend_start_us": 851677200123456,
                 "random": "5e1f0c7ab2d94e63a8c1f7d2093b6e4a"},
 "diagnostics": {"extension_version": "0.7.0", "library_version": "0.7.0",
                 "library_server_version_num": 190000}}
```

- `contracts` maps every contract identifier that the server offers to its
  state. An identifier is a profile name and a major number, without an
  extension version, a PostgreSQL version or a transport. Version 0.7.0 offers
  `txa-physical/1`.
- `capabilities` lists capability words. `token-report` says that this backend
  can publish a result as the reported parameter of the
  [token report](#token-report-experimental). A regular backend offers the word
  on a release that the library is qualified for. A logical replication
  connection (`replication=database`), where `arm(text, text)` refuses with
  `UNSUPPORTED:TOKEN_DELIVERY`, does not. Whether a published value reaches the
  client depends on the route, which the server does not know.
- `arming_modes` lists the arming modes that the server accepts for the calling
  role. Contract major 1 has one mode, `explicit`: only a call of `arm` arms a
  transaction.
- `incarnation` identifies the backend: `system_identifier` as a decimal
  string, `database_oid`, `backend_pid`, `backend_start_us`, which is the start
  of the backend in microseconds since 2000-01-01 00:00:00 UTC, and `random`,
  32 hexadecimal digits from the strong random source of the server. The
  backend draws the value once in its life, at its first call of the function
  and never in a parallel worker. The value is not a configuration parameter.
  `DISCARD ALL`, `RESET ALL`, a change of the session user and the abort of a
  transaction or a subtransaction leave it as it is.
- `diagnostics` holds `extension_version`, `library_version` and
  `library_server_version_num` for a person who reads the answer. A client must
  not branch on them. `extension_version` is left out when the catalogue holds
  no short version string.

The answer has no node identifier. `incarnation` is the only member that can be
null. It is null exactly when the backend could not draw its random value. The
state is then `BACKEND_INCARNATION_UNAVAILABLE`, or `SERVER_VERSION_UNQUALIFIED`
on a release that the library is not qualified for, because the function
reports that state first. A client ignores members, capability words and
contract identifiers that it does not know.

The state of a contract is `ready` or exactly one reason of a closed list. When
more than one condition holds, the function reports the first in this order.

| State | Condition | Ends with |
| --- | --- | --- |
| `SERVER_VERSION_UNQUALIFIED` | The server reports a release that the library is not qualified for. The library has installed no hooks and `capabilities` is empty. `incarnation` is null if the backend could not draw its random value. | A library built for the release of the server. |
| `BACKEND_INCARNATION_UNAVAILABLE` | The backend could not draw its random value. `incarnation` is null. | A later call that draws the value. |
| `PROTOCOL_UNPROVED` | The backend may hold a statement whose Parse the library did not see, so `arm` refuses a transaction whose `BEGIN` arrives in the extended query protocol. | One top-level statement in the simple query protocol. |

The list is closed for contract major 1, and a client treats every other value
as unsupported. The function reports the state as data, never as an error. It
never reports `LATE_LOAD`: the negotiation statement is itself the load step,
and that condition ends with the transaction of the statement.

A backend is unproved after a load of the library on demand or through
`session_preload_libraries`, and after a Parse that the library did not see.
With the library in `shared_preload_libraries` that is the case on a connection
whose first statement arrives in the extended query protocol. The state ends
with a top-level statement of the simple query protocol that starts after the
load. A load on demand while the portal of a top-level statement of the simple
query protocol is the active portal ends the state at once, so after a load on
demand the portal that is active when the library loads decides, not the kind
of statement. A standalone negotiation statement in the simple query protocol
calls the function directly in the portal of that statement, so it ends the
state as well when it is the statement that loads the library. Such a statement
is therefore never answered `PROTOCOL_UNPROVED`: it is answered `ready` unless
one of the other two conditions holds. While the backend is unproved,
`PROTOCOL_UNPROVED` answers a call in the extended query protocol and a call in
a FunctionCall message, which do not end the state. It can also answer a call
that loads the library in a portal of its own inside a statement of the simple
query protocol, for example in the portal in which `EXECUTE` runs a prepared
statement, or in the cursor portal in which a PL/pgSQL `FOR` loop runs its
query. Such a load can leave the backend unproved after the statement: until
one more top-level statement of the simple query protocol ends the state, `arm`
refuses a transaction whose `BEGIN` arrives in the extended query protocol.

The state does not cover the role of the node, and it does not cover the
durability settings `fsync`, `wal_level` and `synchronous_commit`. `arm`
refuses on a standby as before. The server judges durability at `COMMIT`,
because a transaction can change `synchronous_commit` itself: after a commit
without proven durability, `take_commit_token` answers
`UNAVAILABLE:DURABILITY_UNPROVED`, and the reference client returns
`COMMITTED_NO_TOKEN` without a token, so that no read can depend on the commit.
In the laboratory a write with `SET LOCAL synchronous_commit = off`, after a
negotiation that answered `ready`, ended in exactly this way. The refusals of
`arm`, `validate` and `history` are unchanged.

`txanchor.negotiate()` is not one of the calls that capture recognises. The
statement that calls it counts as any other statement. Inside an armed
transaction it leaves the transaction without a token
(`UNAVAILABLE:UNSUPPORTED_EFFECT`). Between `COMMIT` and `take_commit_token` it
discards the pending result (`UNAVAILABLE:NO_TOKEN`). Between `BEGIN` and `arm`
it makes `arm` return `UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS`. Negotiate before
`BEGIN` or after the token has been taken.

The function runs with the privileges of the caller, and EXECUTE on it is
revoked from `PUBLIC`. Grant EXECUTE on `txanchor.negotiate()` to the roles of
the writer and the reader sessions; see the
[role grants](#direct-read-candidate). The function is declared `STABLE` and
`PARALLEL RESTRICTED`, and it raises an error in a parallel worker.

**Client rules.** `lab/negotiation.py` holds the rules of the laboratory
client and `lab/contract_sql.py` its statements. A session of
`lab/direct_client.py` first sends one statement that sets `search_path`,
`statement_timeout`, `client_min_messages` and
`client_connection_check_interval` for the session. It calls nothing of the
extension. The next statement is the negotiation, before the identity
statement, which calls `validate`. It returns the document together with the
session user, the current user and the privileges on `validate`, `arm(text)`,
`arm(text, text)` and `take_commit_token`, and the server bounds the document
to 8192 bytes. What the client does not know fails closed, before the first
statement of the protocol. The rows about errors hold for the settings and the
identity statement as well:

| Negotiation | Outcome of the session or the cycle |
| --- | --- |
| An error with SQLSTATE 42883 (no function, or a loaded library without its symbol), 3F000 (no schema), 42501 (no privilege) or any other SQLSTATE that the next two rows do not name, such as 58P01 for a missing library file | `UNSUPPORTED` with the SQLSTATE as the reason, for example `UNSUPPORTED:42883` |
| A cancel, SQLSTATE 57014 | `CANCELLED` |
| No SQLSTATE, class 08, 57P01, 57P02 or 40001 | `TOPOLOGY_CHANGED` |
| The deadline of the request has passed | `TIMEOUT` |
| A document that is not the expected JSON, or is longer than the bound | `UNSUPPORTED:NEGOTIATION_MALFORMED` or `UNSUPPORTED:NEGOTIATION_LIMIT` |
| No contract identifier that the client knows | `UNSUPPORTED:CONTRACT_UNKNOWN` |
| A state that concerns the cycle and is not `ready` | `UNSUPPORTED` with the state as the reason; `UNSUPPORTED:STATE_UNKNOWN` for a value outside the list |
| A session that writes without the arming mode `explicit`, a capability word that the request requires and the answer lacks, or no privilege on a call that the cycle makes | `UNSUPPORTED:ARMING_MODE`, `UNSUPPORTED:CAPABILITY_MISSING` or `UNSUPPORTED:PRIVILEGE_MISSING` |

`SERVER_VERSION_UNQUALIFIED` and `BACKEND_INCARNATION_UNAVAILABLE` concern
sessions that write and sessions that read. `PROTOCOL_UNPROVED` concerns a
session that writes: the client sends one `SELECT 1`, repeats the negotiation
once, and ends with `UNSUPPORTED:PROTOCOL_UNPROVED` when the second answer is
the same. The statement with the session settings already travels in the simple
query protocol, so the first negotiation of this client is answered `ready`
even where a statement of the extended protocol has loaded the library before
it. A driver that negotiates in the extended protocol needs the repetition. The
client ignores capability words and members that it does not know and never
branches on the diagnostics.

A result is valid only for the backend incarnation that returned it and for the
session user and the current user that asked. The statement that checks the
role, every observation and the protected read return the document as well, and
the client compares the whole incarnation with the one of the session: another
one gives `TOPOLOGY_CHANGED`. The check of the role also returns both users,
and a reader session whose users have changed ends with `TOPOLOGY_CHANGED`.
`arm`, the query of the transaction ID and the delivery of the token do not
return the document. Their evidence is the authenticated connection. A write
does not compare the users again: nothing outside the client can use its
session, and a registered write that changes a setting or the role gets no
token and ends the session.

The client keeps a `ready` result for the life of one session. A reply of `arm`
or an outcome of `validate` that refuses with a reason of the state list ends
the kept result, and the next cycle on that backend negotiates again before its
first statement. The [shared-cycle suite](#validate-txa-61) runs five writes
and five reads of each caller on one kept result.

A write cycle sends `BEGIN`, `arm`, the write, the query of the transaction ID,
`COMMIT` and `take_commit_token`, and no identity statement around them. The
[token report](#token-report-experimental) is negotiated with the same answer.
The client calls neither `txanchor.capabilities()` nor
`txanchor.probe_version()`; both answer as before.

**Upgrade.** Install the new files, run
`ALTER EXTENSION pg_txanchor UPDATE TO '0.7.0'` as the extension owner on the
writer, and grant EXECUTE on `txanchor.negotiate()` to the roles of the writer
and the reader sessions. The update adds the function and grants it to nobody.
It drops nothing and changes no existing signature or grant. The states of an
installation between these steps answer as follows, and in each of them the
laboratory client refuses the session with `UNSUPPORTED` and the SQLSTATE
before any statement of the protocol:

- A database that has not been updated, also in a cluster after `pg_upgrade`,
  has no such function: SQLSTATE 42883.
- A session that loaded the previous library before the files were replaced
  keeps that library. Its negotiation fails with 42883
  (`could not find function "pg_txanchor_negotiate_0_7"`), and so does
  `ALTER EXTENSION pg_txanchor UPDATE` in such a session, which changes nothing.
  Such sessions must reconnect.
- A standby replays the new catalogue. With the previous library it answers
  42883 in the same way, and without the library file 58P01. Install the new
  library on every standby.
- With the previous library in `shared_preload_libraries`, every backend
  inherits it from the postmaster. In one laboratory run the update and a new
  `CREATE EXTENSION` failed with 42883 and changed nothing until the server was
  restarted.

`lab/verify_negotiation.py` checks these states, the library loads, the
incarnations and the durability case on disposable clusters, and
`lab/verify_unqualified_server.sh` checks the answer and the client on a server
of another minor release. The [validation plan](../docs/validation.md#contract-negotiation-checks)
lists what each check observed and where its evidence ends.

### Token report (experimental)

Version 0.6.0 adds an experimental way to receive the result without
`take_commit_token`. The value format and the new signature may change.

On a direct connection, [negotiate](#contract-negotiation-experimental) once,
outside a transaction block, before the first use, and ask for the privilege in
the same statement:

```sql
SELECT txanchor.negotiate(),
       pg_catalog.has_function_privilege(
           pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE');
```

Use the token report only if the state is `ready`, `capabilities` in the
document contains the word `token-report` and the second column is true.
Otherwise use `take_commit_token`. With extension version 0.6.0, which has no
`negotiate()`, the word is in the text that `txanchor.capabilities()` returns.
Arm with
`SELECT txanchor.arm('request-1', 'report')`. Only the reply `ARMED:<seq>` arms
the transaction. Any other reply refuses it, as for `arm(text)`. `<seq>` is a
decimal number that each backend counts up by one from a random start below
2^52.

At the end of the message that ends the transaction, the server sets the
reported parameter `pg_txanchor.commit_token` to

```text
R1:<seq>:<request-id>:<outcome>
```

`<outcome>` is what `take_commit_token` would have returned: a v2 token or an
`UNAVAILABLE:` result. The server sends the value with ParameterStatus before
ReadyForQuery. Read it after the ReadyForQuery of the `COMMIT`, or of the Sync
that ends a pipeline segment with the `COMMIT`. Accept it only if its `<seq>`
and `<request-id>` equal those of your own `arm` reply and request ID, compared
as strings. Never convert `<seq>` to a floating-point number. An empty value,
the value of another `arm` and no value all mean that the transaction has no
token. A later `take_commit_token` finds nothing.

- Send no other statement in the message of the `COMMIT`, and no statement
  that clears the value before the Sync.
- Keep one owner of the connection from `arm` until the client has read the
  value after the ReadyForQuery of the `COMMIT`. The value stays in the
  backend and in the driver's copy until the next value or clear, so run
  `DISCARD ALL` before the connection passes to another application user.
- `DISCARD ALL`, `RESET ALL` and every `SET` or `RESET` of `role` or
  `session_authorization` clear the value when they run. The end of a message
  also clears it when the role set by `SET ROLE` or the session user differs
  from the one that armed, for example after `set_config('role', ...)`.
- The value reaches the client in ParameterStatus. `SHOW` and
  `current_setting` need the privileges of `pg_read_all_settings` and show it
  only to the role and session user that armed; others see an empty string.
  No statement can set the parameter, and it has no row in `SHOW ALL` or
  `pg_settings`.
- A backend that loads the library on demand reports the parameter only after
  its first value. With the library in `shared_preload_libraries`, every
  connection receives it with an empty value at startup.
- A logical replication connection (`replication=database`) refuses
  `arm(text, text)` with `UNSUPPORTED:TOKEN_DELIVERY`.
- The library reserves the `pg_txanchor` prefix for configuration parameters.

To upgrade an installation, grant EXECUTE on `txanchor.arm(text, text)` to every
role that has `txanchor.arm(text)`; a client without it stays with
`take_commit_token`. With extension version 0.6.0 the negotiation needs EXECUTE
on `txanchor.capabilities()`, and one that fails with SQLSTATE 42501 (no
privilege) or 42883 (a library without the function) also means
`take_commit_token`. If the library is in `shared_preload_libraries`, restart
the server after installing the new library and before
`ALTER EXTENSION pg_txanchor UPDATE`. Every backend inherits the old library
from the postmaster, so without the restart the update and a new
`CREATE EXTENSION` fail with `could not find function "pg_txanchor_arm_report"`
and change nothing. Without `shared_preload_libraries`, PostgreSQL keeps a
loaded library for the life of a session, so sessions that loaded the old
library must reconnect after the new library is installed; in such a session
`ALTER EXTENSION pg_txanchor UPDATE` fails in the same way.

`lab/token_report.py` holds these client rules. The reference client takes
`delivery="report"` in `DirectSession.capture`. It reads the word and the
privilege from the negotiation of the session, so it does not need
`txanchor.capabilities()`, and it falls back to `take_commit_token` when one of
them is missing.
`./lab/verify_report_capture.sh` runs the bulk sample of the capture matrix with
the token report on the running lab, and `lab/verify_report_client.py` runs the
reference client on its own disposable writer.

## Direct read candidate

Version 0.5.0 adds local validation and a reference client for operator-designated
direct PostgreSQL 19 writer and standby endpoints. Use node-specific TLS certificates
and an operator-owned authority file. The file names the writer, eligible readers,
database, system identifier and current writer history. Each direct endpoint entry
contains its route, DNS name, address, port and absolute CA path. The validator reads
the standby history inside PostgreSQL.

Provision the following roles as the extension owner after `CREATE EXTENSION`
or `ALTER EXTENSION pg_txanchor UPDATE`. Give the login of the writer sessions
membership in `txanchor_client` and the login of the reader sessions membership
in `txanchor_reader`. Give administrators who need the history API membership in
`txanchor_diagnostics`.

```sql
CREATE ROLE txanchor_client NOLOGIN;
CREATE ROLE txanchor_reader NOLOGIN;
CREATE ROLE txanchor_diagnostics NOLOGIN;
GRANT USAGE ON SCHEMA txanchor TO txanchor_client, txanchor_reader, txanchor_diagnostics;
GRANT EXECUTE ON FUNCTION txanchor.negotiate(), txanchor.probe_version(), txanchor.capabilities(),
    txanchor.arm(text), txanchor.arm(text, text), txanchor.capture_write(text, text, text),
    txanchor.take_commit_token(text), txanchor.validate(text) TO txanchor_client;
GRANT EXECUTE ON FUNCTION txanchor.negotiate(), txanchor.validate(text) TO txanchor_reader;
GRANT SELECT (request_id, op_id, full_xid) ON txanchor.capture_receipts TO txanchor_reader;
GRANT EXECUTE ON FUNCTION txanchor.history() TO txanchor_diagnostics;
```

Version 0.5.0 has no `txanchor.arm(text, text)`; leave it out there. Versions
before 0.7.0 have no `txanchor.negotiate()`; leave it out there as well.

The two logins cannot be one. In every read cycle the reference client asks the
server what the role of the reader holds, and it refuses with
`UNSUPPORTED:READER_ROLE` when that includes `arm`, `take_commit_token` or
`capture_write`, or a privilege to change the table that is read. A role that
lacks a privilege that the read needs gives `UNSUPPORTED:PRIVILEGE_MISSING`. A
superuser and the owner of the functions hold all of them and are refused as
well.

The check answers for the current role and what it inherits. It does not see a
role that the login may only switch to or administer, an owner whose own
privileges were revoked, or a view or a `SECURITY DEFINER` function that writes
for the login. Give the login of the reader sessions none of these.

`validate(token)` runs with the caller's privileges. It returns a local outcome,
target identity, two paired replay positions and the normalized history used in
the check. Local `COVERED` confirms the complete v2 COMMIT interval on the
target's completed replay prefix. A NULL token requests an observation only.
History reads are limited to 64 KiB from the current timeline's history file.
`history()` provides current local history to the diagnostics role on writers
and standbys. `capabilities()` reports the installed candidate library profile.
`negotiate()` reports the contract, the state of the backend and its
incarnation; see [contract negotiation](#contract-negotiation-experimental).

The client uses the operator's authority and the same authenticated physical
connection throughout the attempt. It checks completed coverage before acquiring
a fresh READ COMMITTED or REPEATABLE READ snapshot. For a compatible standby
behind the anchor, it can first issue a bounded standalone `WAIT FOR LSN`. It
holds the receipt until replay through the latest started record, the connection
and the operator's authority pass the final check. `protected_read` returns the
receipt only with `SATISFIED`.

Use `lab/direct_client.py` with `lab/direct_authority.py`. The reference client
expects the authority file in format 1 with `writer`, `readers`, `database`,
`system`, `database_oid`, `timeline`, `history` and `endpoints` fields. The
operator account owns the file and its directory. Give the service client read
access and provision its PostgreSQL password file separately.

The file can also carry `lineage`, an object that maps timelines of the
declared history to lineage incarnations. A protected read needs it: the client
refuses a token without the incarnation under which it was issued with
`INVALID_TOKEN`. A malformed or repeated value, or a timeline outside the
declared history, makes the file unusable for every client, with
`AUTHORITY_UNKNOWN`. [Issuing lineage](#validate-txa-59)

Both workloads of the client, the receipt table and the
[application table](#validate-txa-23), run through one protected cycle. Its
modules, its rules and its suite are described in [Validate TXA-61](#validate-txa-61).

For a service with a provisioned authority file and PostgreSQL logins, run from
the repository with `PYTHONPATH=lab`. The environment variables in this example
identify the operator account, authority file, both logins and the password file.
One deadline covers the whole request, and `lineage` is the incarnation that the
capture returned with its token.

```python
from os import environ

from direct_authority import AuthorityFile
from direct_client import DirectClient
from request_bounds import Deadline

authority = AuthorityFile(environ['TXA_AUTHORITY_FILE'],
                          operator_uid=int(environ['TXA_OPERATOR_UID']))
client = DirectClient(authority, user=environ['TXA_WRITER'], reader_user=environ['TXA_READER'],
                      passfile=environ['TXA_PASSFILE'])
deadline = Deadline(5)
capture = client.capture_once('request-1', 'op-1', deadline=deadline)
if capture.outcome == 'EXACT':
    result = client.read_once('reader', 'request-1', capture.token, lineage=capture.lineage,
                              wait_ms=500, deadline=deadline)
    if result.outcome == 'SATISFIED':
        print(result.receipt)
client.close()
```

Run `python3 lab/verify_candidate.py --help` for the targeted installation, privilege
and history checks. Run `python3 lab/verify_direct_protocol.py --help` for the stock
and replay-barrier suites and `python3 lab/audit_direct_protocol.py --help` for their
evidence checks.

## Qualify the direct profile

Use the same entry point as the scheduled direct-profile workflow to run the
complete qualification against a clean, explicitly identified extension
revision. Invoke the entry point from that revision's checkout. It exports
both source trees, builds stock PostgreSQL 19.0 without
assertions and a separate instrumented replay-barrier build, and installs the
extension into their isolated prefixes. The stock build retains debug symbols
for the seeded matrix. Supply the pinned PostgreSQL source checkout at
`5c839a2a08b9b87a349be97371fac6c5a2873b10` (`REL_19_0`), GDB with permission to
attach to the disposable lab processes, PgBouncer, Python with psycopg2, Java
17 and the pinned TLA+ tools v1.7.4 JAR.

```bash
revision=$(git rev-parse HEAD)
run_parent=$(mktemp -d)
python3 -B lab/verify_direct_profile.py \
    --revision "$revision" --postgres-source "$PG19_SOURCE" \
    --root "$run_parent/direct-profile" \
    --pgbouncer "$(command -v pgbouncer)" --tlc "$TLA2TOOLS_JAR" \
    --port 25000 --jobs 2 --build-jobs 2 \
    --gdb-prefix "sudo -n timeout -k 5s 85s"
```

Set `PG19_SOURCE` and `TLA2TOOLS_JAR` to the verified local inputs first.
The run directory must be new and outside both source checkouts. Select a
free block of 480 loopback ports outside the ephemeral range and adjust
`--jobs` to the available resources. The entry point runs the production
capture, PGXS and replay checks, candidate installation, stock and
replay-barrier matrices and their audit, the bounded application-table proof
and audit, record verification, the 20-seed candidate matrix and audit,
two seeded runtime workloads, the fault timing suite and its independent
audit, the issuing-lineage suite and its independent audit, the shared-cycle
suite and its independent audit, and both models.
It checks the source bytes
and binary identities again before reporting success.

For release evidence, retain `private/` in private evidence storage with a
verified second copy. The files in `public/` contain
the release manifest, source manifest, checked results and SHA-256 checksums.
Verify them using `(cd "$run_parent/direct-profile/public" && sha256sum -c SHA256SUMS)`.
The workflow checks these exact files for confidentiality before uploading
them. Hosted jobs retain these checked public summaries as artifacts, while
their raw fixture output is discarded with the runner. A failed stage leaves
a failure report and does not qualify the revision.

Before publishing a technical change, run the complete qualification and
the [final repository verification](../TESTING.md#verify-the-final-publication-candidate).
The direct-profile workflow starts on every pull request and main push.
Its scope plan uses the exact Git tree to require the complete suite for
technical changes. A terminal decision job records whether the required
qualification passed. Scheduled and manual runs always perform the full suite.

An interrupted runtime case retains a structured diagnostic in
`runtime-failure.json`. Its checked public summary includes the case, seed,
last verified step, typed outcome, receipt comparison, observed fault and
WAIT witness, elapsed times, deadline source and cleanup status when those
observations are available. For promotion during WAIT it also distinguishes
an accepted request, an observed recovery trigger and independently observed
recovery completion. It compares the completion observation with a
monotonic lower bound on the native WAIT deadline. A safe timeout after an
accepted promotion request with no proof of completion within WAIT leaves
the intended fault unproved. An invariant violation is a failure, missing
required evidence is blocked, and an unexplained error retains its
unclassified status. A failed server log scan also fails qualification.

The fault timing suite uses seeds `19001` and `19002` alongside the runtime
seeds `44011` and `44012`. It checks actual replication progress, independent
transaction outcomes, authority revision changes, exclusive session
ownership, interruptions at read and capture boundaries, and capture across
promotion. It covers the receipt and bounded application reference clients.
Each run uses its own synthetic data on new loopback clusters. Test-only SQL
at fast phase boundaries gives PostgreSQL cancellation and statement timeout
an observable operation. The synchronous COMMIT case uses PostgreSQL's native
replication wait. The ordinary reference client still follows the exact
capture contract.

The independent audit retains typed verdict comparisons, actual event order,
committed transaction and row observations, and a numeric-LSN comparison in
private evidence. A numeric comparison needs an observed commit and target
position. Read comparisons use the independent sample after each operation,
before the fixture resumes or retries. The active synchronous COMMIT and
overlapping-read controls use their recorded boundary sample. Each comparison
retains its sample time. The aggregate counts distinguish repeated comparisons from distinct
excluded writes. `fault-timing-audit.json` in `public/` contains the checked
counts and source and binary identities. Missing witnesses block qualification.
The raw receipt records, commands, fixture output and error details stay
in the private run directory. Keep every attempt's report and the reason
for repeating an exact revision.

## Validate TXA-23

The experimental application-table laboratory profile qualifies a fixed,
parameterized, read-only lookup over a synthetic integer-keyed table. Its
trusted in-process capture adapter performs ordinary INSERT, UPDATE and
DELETE with the existing exact-token capture contract. The reader has only
its required validation and table-read privileges. Separate roles, direct
authenticated connections, an exclusive session lease, fresh READ COMMITTED
and REPEATABLE READ snapshots, a one-row bound and a byte bound constrain
the experiment. The original receipt profile retains its receipt/XID check.

The application proof checks independently recorded genuine COMMIT and heap
records, authoritative history, target replay observations and a conservative
snapshot horizon. A successful read may return a later application value or
an empty result after a genuine later DELETE. An ambiguous observation leaves
the proof incomplete. The replay-barrier qualification requires refusal with
no released rows. Lossless and lossy promotion qualify exact inherited and
excluded commits. Target WAL inspection is an additional diagnostic when
the relevant WAL is retained. The bounded model checks its own independent
safety invariants and reachability conditions.

The full qualification command above runs all four application-proof phases.
For focused local qualification, use two already verified, isolated builds
of the same source revision, with the stock and replay-barrier settings
described above. Set `STOCK_PG_CONFIG`, `BARRIER_PG_CONFIG` and
`TLA2TOOLS_JAR` to those verified inputs. Choose an unused loopback port block.
Run the following inside a clean candidate checkout as an unprivileged user.

```bash
proof=$(mktemp -d)
git ls-files -z | xargs -0 sha256sum > "$proof/source.sha256"
PG_CONFIG="$STOCK_PG_CONFIG" python3 -B lab/verify_application_profile.py \
    --root "$proof/stock" --port 25000 --mode stock \
    --source-manifest "$proof/source.sha256"
PG_CONFIG="$BARRIER_PG_CONFIG" python3 -B lab/verify_application_profile.py \
    --root "$proof/barrier" --port 25000 --mode replay-barrier \
    --source-manifest "$proof/source.sha256"
python3 -B lab/audit_application_profile.py --stock "$proof/stock" \
    --barrier "$proof/barrier" --source-manifest "$proof/source.sha256"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$proof/stock" "$proof/barrier"
python3 -B lab/verify_application_model.py --root "$proof/model" --tlc "$TLA2TOOLS_JAR"
```

Keep raw observations private and verify the source and build digests against
the recorded inputs. The qualification is scoped to the pinned direct physical
laboratory profile, bounded reads, supported DML and trusted capture owner.
The finite model has explicit bounds. Stable client API, arbitrary SQL,
external token transport, other topologies and end-to-end wait capacity have
separate qualification requirements.

## Validate TXA-59

Two writers promoted from one base at the same record have the same system
identifier, timeline, fork point and history digest, and each reuses the WAL
positions and transaction IDs of the other. A writer restored on its own
timeline from a stopped copy shares them with the writer it was copied from.
An exact token cannot tell such histories apart, and a comparison of
positions can accept a token of one of them on the other.

The client binds each dependency to its issuing lineage. The authority file
carries `lineage`, an object that maps a
timeline of the declared history to a lineage incarnation of 24 to 64
lowercase hexadecimal digits. The operator generates the value at random
when it first designates a writer branch and repeats it unchanged in every
later file that designates the same branch. A promoted writer keeps the
incarnations of the timelines it inherited and receives a new one for its
own timeline. A writer restored on its own timeline is a new branch and
receives a new incarnation. The value must not be derived from the system
identifier, the timeline, the fork point or the history, because branches
of equal history share all of them.

A capture returns the incarnation that the file supplies for the writer's
timeline. Without one it answers `AUTHORITY_UNKNOWN` before the write starts.
The application profile returns the incarnation with the dependency. The
receipt client returns it as `CaptureResult.lineage`, and its caller passes it
to `protected_read` together with the token. A dependency without an
incarnation is `INVALID_TOKEN`. After the request is admitted, a read of either
workload loads the file for its cycle and decides in this order:

1. The system identifier and the database of the token are those of the
   file. Otherwise the read answers `CLUSTER_MISMATCH`.
2. The recorded incarnation is the one that the file supplies for the
   token's timeline. If they differ, or the file supplies none, the read
   answers `AUTHORITY_UNKNOWN` and never `DIVERGED`.
3. The negotiation result and the role of the session, and then the checks
   that a read made before the binding, in the order they had: the observation
   of the read node, the comparison of the token with the declared history,
   the server's validation, the wait, the snapshot and the release.

The first two checks send no statement that carries the token and use no
position of it. The extension and the token are unchanged. A client object of
the conformance suites can issue and accept tokens without an incarnation
(`unbound_tokens=True`), for authority files without one and for tokens that
the laboratory takes with its own SQL driver. Such a suite has to check the
content of every row that it reads.

The binding changed these answers, first in the application profile and with
the shared cycle in the receipt client as well:

- A token of another deployment or database is `CLUSTER_MISMATCH` before
  the read node is observed, so that it is named as such whatever its
  incarnation. Before the binding the observation came first, and for a
  read node that was not eligible the read returned the refusal of the
  node, such as `HISTORY_UNKNOWN` for a node with another history.
- Any other dependency for whose timeline the file supplies no
  incarnation, or another one than the dependency carries, is
  `AUTHORITY_UNKNOWN`. Two branches can agree in everything that a token
  carries, so no later check is consulted for it. Before the binding the
  read went on to those checks and ended in one of their answers:
  `SATISFIED` or `BEHIND`, `DIVERGED`, `HISTORY_UNKNOWN` for another switch
  point or for a read node with another history, an answer of the server's
  validation, or a refusal of the wait or of the observation of the read
  node.
- A token whose timeline is outside the declared history is therefore
  `AUTHORITY_UNKNOWN`, where it was `HISTORY_UNKNOWN`: the file supplies an
  incarnation only for a timeline of its history.
- `DIVERGED` is returned only for a dependency that carries the declared
  incarnation. The file says nothing about another branch, not even that
  it diverged.
- A file without `lineage` stops both clients, which cannot tell two
  branches apart without it: a capture, and a read of a dependency that
  carries an incarnation, answer `AUTHORITY_UNKNOWN`.
- A malformed `lineage` makes the whole file unusable for every client,
  the receipt client included, with `AUTHORITY_UNKNOWN`: a value that is
  not an object, a key that is not a timeline of the declared history, an
  incarnation of another form, or one incarnation for two timelines. A
  file that is ambiguous in one member is not used in part.

The suite runs seeded reads on new loopback clusters of the stock build,
with seeds `59001` and `59002` by default. Both workloads of the client run
every case; `--caller` selects one of them. Every case runs in READ COMMITTED
and REPEATABLE READ, with and without a `WAIT`. One client object issues and
reads every dependency.

| Group | Fixture | Reads |
| --- | --- | --- |
| `siblings` | Two promotions from one base at the same record, one of them designated | Controls, dependencies of the other promotion in both directions, a changed and a missing incarnation, a listed node that is not designated, a commit beyond the fork point, two replacements of the file during a read, and as a limitation witness a reader that replays the other promotion |
| `switchover` | A standby promoted after it replayed the whole history of its writer | A dependency of the old writer under the file of its successor |
| `restore` | A writer restored on its own timeline and declared as a new branch | A dependency of the restored writer, and dependencies issued before the restore |
| `restore-unchanged`, `siblings-repeated`, `siblings-derived` | The same fixtures with an operator who repeats or derives an incarnation | Limitation witnesses |

The suite records each read and expects no outcome. The independent audit
decides from the COMMIT record decoded on each node and from the node's row
whether the designated writer and the read node hold the commit of the
dependency. A position or a transaction ID decides nothing. For each refusal
the audit names the check that decided it, from the phases the client
traced. For the receipt client the audit judges what the protected cycle
decided before the client compared the receipt with the token: a read that
only this comparison refused counts as released. The audit requires
`SATISFIED` with the commit on the read node for every
control, and the following answers for the negative reads.

| Read | Required answer |
| --- | --- |
| A dependency of the promotion that is not designated, in both directions | `AUTHORITY_UNKNOWN`, decided by the comparison of the incarnations before replay on the read node is observed |
| A dependency whose incarnation was changed | The same |
| A dependency without an incarnation | `INVALID_TOKEN` |
| A read addressed to a listed node that is not designated | `AUTHORITY_UNKNOWN` without a connection |
| A commit of the parent timeline beyond the fork point | `DIVERGED` |
| The same read while the file is replaced | `TOPOLOGY_CHANGED` |
| The file replaced by one that designates the other promotion, after the comparison and before replay on the read node is observed | `TOPOLOGY_CHANGED`, or `AUTHORITY_UNKNOWN` by the comparison |

The audit also recomputes the comparison from the recorded files, requires
that it was the first phase of the read and checks how the operator of each
group assigned the incarnations. Missing evidence blocks the audit and a
contradiction fails it.

The comparison relies on the operator. The limitation witnesses are
reported apart and are neither a pass nor a failure. Where two promotions
carry one incarnation, repeated or derived from what they share, or a
restored writer keeps the incarnation of the writer it was copied from, a
read can be released without the commit of its dependency. The same holds
for a designated reader that replays the other promotion: the incarnation
names the branch of the writer and says nothing about the WAL that a reader
replays. After a declared restore every dependency of the timeline that was
issued before it is refused, including one whose commit the restored writer
holds.

A waiting read waits for replay only where its dependency is issued during
the group. A dependency issued before the reads begin has been replayed
when its reads start. The suite is scoped to the two laboratory workloads
with one lookup each, the stock build and these fixtures. It does not
cover a forged dependency: the client trusts the origin of a dependency as
before. It does not cover a clone that answers at the address of a
designated node, a failover system in the place of the operator, or any
route other than a direct connection. The earlier schedule of the same
inputs, run on the client before the binding, is kept so that the evidence
of that run can be audited again. The suite does not run it.

Set `STOCK_PG_CONFIG` and `TLA2TOOLS_JAR` as for the
[application-table proof](#validate-txa-23) and choose a free block of 24
loopback ports. Run the following inside a clean candidate checkout as an
unprivileged user.

```bash
proof=$(mktemp -d)
git ls-files -z | xargs -0 sha256sum > "$proof/source.sha256"
PG_CONFIG="$STOCK_PG_CONFIG" python3 -B lab/verify_issuing_lineage.py \
    --root "$proof/lineage" --port 25000 \
    --source-manifest "$proof/source.sha256"
python3 -B lab/audit_issuing_lineage.py --root "$proof/lineage" \
    --source-manifest "$proof/source.sha256" > "$proof/lineage-audit.json"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$proof/lineage"
python3 -B lab/verify_application_model.py --root "$proof/model" --tlc "$TLA2TOOLS_JAR"
```

The audit exits with 0 for `PASS`, 1 for `FAIL` and 2 for `BLOCKED`. Keep
the raw observations private. [Model bounds](../model/README.md#issuing-lineage-txa-59)

## Validate TXA-61

The receipt client and the bounded application profile run their writes and
reads through one protected cycle. It is the only place that decides `EXACT`
or `SATISFIED`. The parts around it can be exchanged without it:

| Module in `lab/` | What it holds |
| --- | --- |
| `protected_cycle.py` | The write sequence, the read sequence and every decision. It knows no driver, connection, address, certificate, statement text or transaction placement, and no deadline, queue or diagnostics. |
| `backend_lease.py` | The lease: one verified backend for one request at a time, until its result is decided. It maps what the cycle asks to the statements of the contract. A second request on the same session is refused at once with `UNSUPPORTED`. |
| `direct_transport.py` | The adapter for direct connections. It proves the node with TLS and the declared certificate, knows whether the connection is still the same one, places the `WAIT` outside a transaction and the read in a read-only one, and reports the transaction status and the warnings of each answer. |
| `direct_authority.py` | The topology provider: the operator's authority file. |
| `contract_sql.py`, `negotiation.py`, `registered_read.py` | The statements, the negotiation rules and the form of a bounded read. |
| `direct_client.py`, `request_bounds.py`, `cycle_counters.py` | Sessions, the deadline, the queue, the connection bound and the counters. |
| `receipt_workload.py`, `application_profile.py` | The two workloads: their statements, their roles and their own check of the row. |

A result is decided in this order: the cycle, the workload's own check, the
last look at the deadline. The last two can only refuse. The request holds its
session until then, so another request for that session is refused also while
the row is checked. The section on the
[deadline](#end-to-end-deadline-and-bounded-reads) says what that look decides.

Every result carries an envelope with the
request identifier, the code, the reason, the profile that decided it, the
provenance mode `trusted-origin`, whether it was decided before the deadline,
and what the cycle had decided before the workload looked at the row.
`SATISFIED` and `DIVERGED` also name the generation of the authority file and
the last observation. A write names its state: `NOT_STARTED`, `NOT_COMMITTED`,
`UNKNOWN` or `COMMITTED`. A refusal without a reason is what the comparison of
an observation of the read node with the authority file and the dependency
found; every other refusal names its reason. The parts around the cycle, which
are the workload, the topology provider and the adapter, can only refuse. A
defect of one of them while the session is opened or used, or a value that the
driver cannot send, ends the request with the reason `INTERNAL_ERROR` and with
the true state of its write. A defect of the client's own bookkeeping, or one
while it closes the session, is an exception: the caller has no result then,
and a write has to be treated as `UNKNOWN`. The interface is not stable.

The rules of the cycle that this suite exercises:

- Every answer that a read decides from returns the incarnation of the backend
  that gave it: the role, each observation and the read itself. Another
  incarnation than that of the lease gives `TOPOLOGY_CHANGED`, and no row is
  released. The answer to `WAIT` is no evidence; the observation after it
  decides.
- A session on a node that TLS with the declared certificate does not prove is
  refused with `AUTHORITY_UNKNOWN` before its first statement. Each cycle
  compares that node with the one that the authority file declares for the
  target at that moment, and another node is `TOPOLOGY_CHANGED`.
- A write cycle sends no identity statement. Its evidence is the authenticated
  connection on which the incarnation was read, together with the request
  identifier and the transaction ID in the token. The connection is checked
  before every statement, and one that is not the original one ends the cycle.
- The state of a write follows from what was sent and acknowledged. The adapter
  reads the transaction status that the server reports with every answer: a
  write that left no transaction open ran on its own, and its state is
  `UNKNOWN`. A `COMMIT` that the server acknowledges with the warning `25P01`
  had no transaction, and a backend that knows no result of this request after
  `COMMIT` is not the armed one. Both give `COMMIT_UNKNOWN`. Only the answer
  that delivers the token shows the second case, so the cycle asks for the
  token also when the operator has replaced the authority file meanwhile.
- An error in answer to `COMMIT`, for example of a deferred constraint, gives
  `COMMIT_UNKNOWN` as well. The client does not conclude from an error that
  nothing was committed.
- `EXACT` needs a token whose request identifier and transaction ID are those of
  the cycle.

`lab/verify_shared_core.py` disturbs the cycles of both workloads in the ways
of the table below, on disposable clusters whose servers log every statement. A
relay of the laboratory, `lab/statement_relay.py`, stands between
the client and the servers where the exchange must not show on the client's
connection. Those connections have no TLS, which only a client of the suite
accepts.

| Group | What happens |
| --- | --- |
| Replaced session | Between two requests, before `arm`, before the write, before `COMMIT` and before the delivery of the token, and at six places of a read, another live connection takes the place of the session, or the connection is lost and made again, or the socket below the same connection object is another one |
| Exchanged backend | Before one chosen statement the relay exchanges the backend for another one, which is new, idle, in a transaction, in a transaction with a transaction ID or in a failed one, or has armed the same or another request. In some cases it is exchanged back, the token comes as a report with the answer to `COMMIT`, or the operator replaces the authority file after the `COMMIT` |
| Lost answer | A statement of a write runs and its answer is lost with the connection |
| Node evidence | The target presents another certificate, the declared certificate has another name, the declared address leads to another node, the server offers no TLS, or the connection was made without it |
| Library load | The library is loaded by the negotiation, by a statement of the extended protocol before it, by a negotiation in the extended protocol, through `session_preload_libraries` or through `shared_preload_libraries`; the first write then has to succeed |
| Shared session | Five requests on one session with one negotiation, a request of another thread while one runs, and the first writes after a checkpoint |
| Stopped request | A request stands still before its last look at the deadline, with its time ending meanwhile or not, or right after that look until its time is over. The requests that another thread sends on its session meanwhile are refused at once, and the session serves the next request afterwards |
| Reader queue | A client with one reader session at a time and a queue of three gets ten reads. The first one gives its slot back while the read at the head of the queue runs out of time or is interrupted. The two reads behind it are served one after another in their order. A read that has only its reserve left when it arrives, one that has no time left and one that finds the queue full are refused at once. Three more reads come when the slot is free: the two without time are refused again, and the last one is served |
| Roles and users | A privilege that the reader must not hold is granted, or one that it needs is revoked, between two reads of a session. The login of the reader joins a role that it may only switch to. The current user of a session changes, for a write also to a user with every privilege that the write needs |
| Settings | The login or the environment of the client sets a date style, a client encoding, a time zone, a statement timeout or, for a reader, a default isolation level of its own |
| Expired requests | Thirty writes wait behind one lock when their deadline passes, on the table that they write or on the catalog that their first statement needs. Each result has to come within the bound after its deadline, no cancel request may fail where the table is locked, and the server has to end all their backends |
| Cancelled write | A write waits for a lock until its deadline, for a login whose `search_path` names other functions, types and operators first |
| Cascading standby | A standby behind another standby is read. Its upstream is promoted before the read, once the read has proved its coverage, or while the read holds its row, and the operator designates the promoted node or does not. A standby that has not replayed the designated promotion yet is read with a token of the new timeline, and replays it while the read waits |

The driver and the independent audit both compare every result with the plan in
`lab/shared_core_plan.py`: a case that answered otherwise does not show what it
is there for. Whether a result is true, the audit decides without the plan. It
reads from the server logs which backend ran which statement, and from the
rows, `pg_xact_status` and the decoded COMMIT records what is committed. It
requires that every `EXACT` ran as one transaction on one backend with the
delivery of its token, that the state of every write is true and is the one
that follows from the statements in the log, that a released row was read on
the leased backend and is the row that the write left, that every result names
its backend and what the cycle decided, that no refused case was refused by the
workload's check alone, and that each case is what its name says. The result of
a stopped request has to say what its last look at the deadline found, and the
requests that asked for its session meanwhile have to be refused within a
second and without a statement. For the reader queue the audit replays the log
of the client's gate: no read gets a slot at or after the end of its time, and
every slot passes on or comes back exactly once. In these cases a waiting read
does not look for a slot by itself, so one that nobody told of its slot would
sleep until its time ends, which is a finding. The servers have to agree with
that log. They let in the readers that were served and nobody else, each of them
after the last statement of the one before it. At most half a second after such
a reader had its session, no other session of that login was left.

Some disturbances do not show in the answers of the servers. The suite keeps
them as limitation witnesses, and the audit reports them apart:

- The write reaches a backend without a transaction, commits there on its own,
  and its answer is lost: the client reports `NOT_COMMITTED`.
- The client's armed transaction is left on its backend, and another client
  that receives this backend commits it: the client reports `NOT_COMMITTED`.
  A `ROLLBACK` that another backend acknowledges for a transaction of its own
  says as little about the armed one.
- From the transaction ID on, or without the query of the transaction ID from
  `COMMIT` on, every statement runs in another transaction that armed the same
  request: the client reports `EXACT` with the token of that transaction.
- `COMMIT` reaches a backend with a transaction of its own, which acknowledges
  it, and the answer that delivers the token is lost: the client reports
  `COMMITTED_NO_TOKEN`, and the armed transaction has not committed.
- A standby that the operator did not designate is promoted with the same
  history as the designated one, and the reader follows it. The receipt client
  refuses the read only by its own check, and the application profile releases
  the row.

All but the last one need an intermediary that exchanges backends below one
connection. The direct adapter excludes it: its connection authenticates the
server and ends in one backend process. An adapter for a route through a pooler
would need other evidence for a write, and the cycle refuses a write of an
adapter that names none. The last one is a limitation of the operator's
designation, as in [TXA-59](#validate-txa-59).

```bash
proof=$(mktemp -d)
git ls-files -z | xargs -0 sha256sum > "$proof/source.sha256"
PG_CONFIG="$STOCK_PG_CONFIG" python3 -B lab/verify_shared_core.py \
    --root "$proof/shared-core" --port 25000 \
    --source-manifest "$proof/source.sha256"
python3 -B lab/audit_shared_core.py --root "$proof/shared-core" \
    --source-manifest "$proof/source.sha256" > "$proof/shared-core-audit.json"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$proof/shared-core"
```

The suite needs a free block of 48 loopback ports and runs for one to two minutes.
The audit exits with 0 for `PASS`, 1 for `FAIL` and 2 for `BLOCKED`. The server
logs hold the texts of all statements of the synthetic workloads, but not the
statements that create the logins. The suite covers these two workloads, one
adapter, one provider, the stock build and loopback connections.

## Waiting protected reads under overload (O2)

Scenario O2 checks that a stalled or slowed standby does not move the
outage into unbounded queues and connections. A laboratory application in
front of the reference client sends protected reads with
open-loop arrivals: each read is dispatched at its scheduled time, whether
or not earlier reads have finished. An admission gate admits at most a fixed
number of reads, queues a bounded number in arrival order and rejects the
rest. It admits no read that has only the reserve of its budget left.
Each read's budget starts at the gate, so time in the queue comes off
the `WAIT` limit. The writer connection closes once the token is taken. An
admitted read keeps its own direct connection until the result is released.
There is no pooling. The bounds of the client itself are set out of reach in
these arms, so that only the gate counts. The reads are those of the receipt
client; `--caller application` runs the same arms with the bounded application
profile.

One repetition runs six arms. `paused` pauses replay for 30 seconds of a
60-second window. `slow-under` and `slow-over` delay replay with
`recovery_min_apply_delay` at a rate below and well above the gate's
capacity of `(limit + queue_limit) / delay` reads per second. `unbounded`
is the comparison arm: it receives the same arrivals as `paused`, with the
same pause and budget, but without the limits on active waits and the
queue. The controls `no-gate` and `writer-held` remove the gate with a
longer budget, until the standby runs out of connections, or keep the
writer connection until the read ends. `unbounded`, `no-gate` and
`writer-held` must each fail exactly their listed checks. A sampler
records the waits, backends and replay position of both servers, and a
bystander probes the standby.

The audit reads only the evidence files. It recomputes the seeded schedules
and replays the gate's event log. It checks the bounds on the gate and on
the standby, that no read was let in or queued after its time, that a read
is rejected at once, and only when others that still have time fill the
queue, the budget, the release of writer resources, one connection per
read, every `SATISFIED` read against the receipt in its snapshot, the
genuine COMMIT and the standby's replay after the snapshot on the standby's
own clock, and the server logs. It checks that `unbounded` differs from
`paused` only in those limits and reports the two side by side. Only a run
of all six arms can pass; a clean run of fewer arms is reported as
`PARTIAL`.
The budget does not cover capture: the summary reports the time from the
gate and from the arrival to the answer.

```bash
run=$(mktemp -d)
git ls-files -z | xargs -0 sha256sum > "$run/source.sha256"
PG_CONFIG="$PG_CONFIG" python3 -B lab/verify_overload.py --root "$run/o2" \
    --port 25000 --repeat 3 --source-manifest "$run/source.sha256"
python3 -B lab/audit_overload.py "$run/o2"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$run/o2"
```

The result qualifies availability under the laboratory load, not the
consistency verdict. The gate is laboratory code. The reference client's
own limits and a deadline that covers capture are qualified in
[O2-D](#end-to-end-deadline-and-bounded-reads).

## Timeout cause record (O3)

When a protected read of either workload ends with `TIMEOUT` in its wait, the
reference client can hand the request to a diagnostics sampler
(`lab/timeout_diagnostics.py`).
The sampler is off unless the client is given one. It starts after the
outcome is decided and uses its own connections and login, so it cannot
change the outcome and never runs between `COMMIT` and the first
`take_commit_token()`. One worker with a bounded queue keeps it off the read
path; a full queue skips the record and counts it. The worker holds at most one
connection to the writer and one to the reader at a time, and the client's
`connection_limit` does not count them. Connect, statement and TCP user
timeouts and keepalives bound each sample, also on a lost peer.

The sampler reads the writer first, then the standby: the writer's flush
position and the walsender of the standby, then the standby's received and
replayed positions, its WAL receiver and the pause state of replay. It
writes one JSON Lines record (`lab/timeout_record.py`, schema
`txa-lab-trace`, kind `timeout_cause`, version 1). This is a laboratory
format, not a public contract. The record carries the request identifier,
the phase, timestamps, the target LSN, the node identity and the authority
generation; the token appears only as a short SHA-256 fingerprint. The
record names the first hop that the target had not passed when that hop was
sampled: `NOT_FLUSHED`, `NOT_SENT`, `NOT_RECEIVED` or `NOT_REPLAYED`, or
`REPLAYED` when replay already covers the target and other checks decided
the result. A missing WAL receiver means that the standby has not received
the target. A missing sample gives `INCOMPLETE`; a sample from another
system, role, endpoint or timeline than the target's gives `INCONSISTENT`. A
timeout of another authority generation than the declared one is not
sampled: its record is `INCOMPLETE` with the basis `authority-changed`.

The two servers are not sampled at the same instant, and one sample does not
prove the cause. A record never changes the verdict: `INCOMPLETE` is not
evidence of `DIVERGED` and no reason to repeat a write. The sampler's login
needs `EXECUTE` on `txanchor.validate(text)` for the node identity. Grant it
to that login: the `txanchor_diagnostics` role keeps the grants of the
[direct read candidate](#direct-read-candidate). Without
`pg_read_all_stats`, which `pg_monitor` includes, PostgreSQL 19.0 hides the
walsender positions and the standby's written and flushed positions. The
record then gives them as null with the reason `privilege`, and a target
that the walsender has not sent is classified `NOT_RECEIVED` with the basis
`sent-unknown`.

The laboratory induces each class on a writer with one asynchronous standby
that streams through a relay, with a 1-second wait and three repetitions:

| Case | Condition | Expected class |
|---|---|---|
| `c1-not-flushed` | numeric target after an asynchronous commit, `wal_writer_delay=10s`, a checkpoint first | `NOT_FLUSHED` |
| `c2a-detached` | relay cut | `NOT_SENT` |
| `c2b-sender-blocked` | relay held until the walsender stops sending | `NOT_SENT` with `pg_monitor`, `NOT_RECEIVED` without |
| `c2c-in-flight` | relay held after the target was sent | `NOT_RECEIVED` |
| `c3a-replay-paused` | replay paused | `NOT_REPLAYED` |
| `c3b-apply-delay` | `recovery_min_apply_delay` | `NOT_REPLAYED` |
| `c4-replayed` | replay resumed after the timeout | `REPLAYED` |
| `c5-no-diagnostic-login` | the sampler cannot log in | `INCOMPLETE` |
| `p-no-stall` | no stall | no record; `SATISFIED` |

Capture issues an exact token only after its commit is flushed on the
writer, so `c1-not-flushed` waits for a numeric LSN instead of a token; it
runs with diagnostics through a login with `pg_monitor` and through a login
without statistics privileges. The cases from `c2a-detached` to
`c4-replayed` run with these two logins and with diagnostics off,
`c5-no-diagnostic-login` runs only with a diagnostic login that fails, and
`p-no-stall` runs with the `pg_monitor` login and off. The outcome must be
the same on every arm of a case. Both diagnostic logins are members of
`txanchor_diagnostics` with `EXECUTE` on `txanchor.validate(text)`, and
neither is the client's login.

An independent observer samples both servers before each protected read, at
the timeout and after the sampler; in `c1-not-flushed` it samples at the
timeout and after the sampler. The audit reads only the evidence directory.
It classifies each case from the observer's positions and checks the
record's class, its positions against the observer's samples, its fields and
content, and the equal outcomes with diagnostics on and off. From the server
logs it checks that the sampler ran only its own read-only statements on its
own backends, and never between a capture's `COMMIT` and its take. A case
whose condition the observer did not see is `BLOCKED`, not a client failure.
A read that returns without finishing its wait is judged by the samples
before and after it, and a `SATISFIED` read of a target that the standby had
not replayed after the read fails. `--caller application` runs the cases with
the bounded application profile instead of the receipt client.

```bash
run=$(mktemp -d)
git ls-files -z | xargs -0 sha256sum > "$run/source.sha256"
PG_CONFIG="$PG_CONFIG" python3 -B lab/verify_timeout_record.py --root "$run/o3" \
    --port 26200 --repeat 3 --source-manifest "$run/source.sha256"
python3 -B lab/audit_timeout_record.py "$run/o3"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$run/o3"
```

The result qualifies the laboratory record and its classes. It does not
cover the end-to-end deadline or the bounded queue of a stable client.

## End-to-end deadline and bounded reads

The reference client bounds every logical request with one deadline, and it
bounds its reader sessions, the queue in front of them and its connections to
each target. All of this is experimental and belongs to the laboratory client,
not to the extension or the token, and none of it is part of the
[protected cycle](#validate-txa-61). The extension is unchanged.

The caller starts a `Deadline(seconds)` when the request arrives and
passes the same object to `open()`, `capture_once()` or `read_once()` for
every session of the request, the writer's and the reader's. A budget is at
most 3600 seconds. A request without a deadline is refused with
`UNSUPPORTED:DEADLINE_REQUIRED` before the client contacts a server. The
deadline covers the client's queue, connection setup,
the write, `COMMIT`, `take_commit_token()`, the `WAIT` and the snapshot.
At the deadline the client asks the server to cancel the session's
statement with `pg_cancel_backend()`. It sends the request on a separate
short connection of the same login and checks the backend's process ID
and start time. If the statement has not ended one second after the
deadline, the client shuts the session's socket down and returns. The
client closes a session whose operation outlasted the deadline, and a
connection that was made only after the deadline, before using it. The cancel
needs one more connection of the login at the deadline. The client keeps two
places of its connection bound free for that. Without a connection, or when
the network holds it, only the socket shutdown bounds the request.

One thread of each client object watches the deadlines of all its sessions. It
starts with the first operation, ends by itself after a second without one, and
`close()` waits for it and for every cancel that still runs. The server checks
every half second whether the client of a running statement has gone
(`client_connection_check_interval`) and then ends the statement. When the
network does not deliver the end of the connection, `statement_timeout` ends
the statement: after 65 seconds, or after one second on the connection of a
cancel. Both settings are startup options, so they bound the first statement of
a connection as well. Neither ends a `COMMIT` that waits for a synchronous
standby.

A request is refused with `UNSUPPORTED:ENVIRONMENT` unless the variable
`PGDATESTYLE` is unset, empty or `default`, or begins with `ISO`. psycopg2
could then send a statement while it connects, and no deadline could end it.

A capture reports the state of its write, also after the deadline, and
never guesses it. `TIMEOUT` means that nothing committed: `COMMIT` was not
sent, or the server answered it with a rollback. A cancelled `COMMIT` that
waited for a synchronous standby
stays committed: PostgreSQL returns a warning, the client takes the token
and returns `EXACT` marked as expired. The standby may still be behind. A
`COMMIT` without an acknowledgement gives `COMMIT_UNKNOWN`. A confirmed
commit without a token gives `COMMITTED_NO_TOKEN`. Establish the outcome of
an uncertain write before retrying it.

A protected read asks the server for a `WAIT` of the time left before the
deadline, less a reserve for the checks after it (`read_reserve_s`, 1
second by default). The read's own `wait_ms` stays the upper limit. A
result decided after the deadline is `TIMEOUT`, never `SATISFIED`. The
[timeout cause record](#timeout-cause-record-o3) is written only when the
server's `WAIT` timed out, not when the deadline ended the read.

The last look at the deadline decides the request. It comes after the cycle and,
for a read, after the workload's own check of the row, and the request holds its
session until then. A read whose time is over at that look is `TIMEOUT` and
releases no row. A write keeps the state that its cycle established: a deadline
that passes after `COMMIT` rolls nothing back. The result says whether that look
came in time, not when the caller gets it: a thread that is stopped after the
look returns a result that was decided in time. The deadline is a rule for what
may be released, not a promise of a response time. Nothing interrupts the
workload's own check, which is code of the caller. As long as it runs, it keeps
the session, the reader's slot and the result.

`DirectClient(read_limit=..., read_queue=..., connection_limit=...)` admits at
most `read_limit` reader sessions at a time, 8 by default, and queues at most
`read_queue` more in arrival order, 16 by default. A read that still has time and
finds the queue full gets `REJECTED` at once, before it opens a connection. Time
in the queue counts towards the deadline. At this gate the time of a read ends
`read_reserve_s` before its deadline, at a free slot as in the queue. The reserve
belongs to the checks that follow the read's `WAIT`, whether the read has to wait
or not. The read then gets `TIMEOUT` and no session, even when the standby covers
its dependency already, so a caller with budgets of about a second has to set a
smaller reserve. That does not help with a libpq older than 17, which gives a
connection attempt at least two seconds: there the client refuses a request that
has less than one second left when it would connect. A slot that comes back goes
to the oldest read that still has time. A read whose time is over takes neither a
slot nor a place in the queue from another one. `connection_limit`, 32 by default,
bounds the connections to one target, writer sessions and cancels included; a
session beyond it gets
`REJECTED:CONNECTION_LIMIT`. Every bound is finite and counts the work of one
client object. Other client objects, processes and applications are not
counted, and neither are the connections of the diagnostics sampler. A client
object belongs to the process that made it, and after a fork the child gets
`REJECTED`.

The client counts what happened at these limits. `client.counters.snapshot()`
returns the counts under the label `admission`, without an identifier of a
request, a user or a row:

| Value of `admission` | What happened | Answer to the caller |
| --- | --- | --- |
| `admitted` | The read got a slot, at once or from the queue. | The result of the read |
| `rejected` | The read still had time when it arrived, and every slot and every place in the queue was taken. | `REJECTED:READ_QUEUE` |
| `expired` | The time of the read ended while it waited in the queue. | `TIMEOUT:READ_QUEUE` |
| `late` | The read had no more than its reserve left when it arrived. It did not wait. | `TIMEOUT:RESERVE`, or `TIMEOUT:DEADLINE` once its deadline had passed |
| `connection_limit` | The target already had as many connections as the client allows. A reader counts as `admitted` as well. | `REJECTED:CONNECTION_LIMIT` |

A growing `rejected` means more arrivals than the limits hold, `expired` a queue
that moves too slowly for the budgets, and `late` time that was spent before the
read, or a budget that is not larger than the reserve.

An exception from outside, for example from a signal handler, can end a read at
any place. Its slot or its place in the queue, and its connection, then come
back wherever the exception came, with two limits:

- A second exception can stop the client while it gives them back. The next
  request at the gate then completes the rest, or within a second a read that
  waits there. Until then a slot can stay unused.
- An exception that comes while the `with` statement of the session begins or
  ends can hold all of them until Python destroys that exception. Interactive
  Python keeps the last one, and one that a function kept in a variable can wait
  for the garbage collector.

Python 3.14 can raise such an exception also between the taking of a lock and
the block that gives it back. The lock then stays taken, and the client stands
still. Separate runs with real signals, which are not part of this repository,
showed this with 3.14.9 and not with 3.11.18 and 3.12.16. 3.13 was not tried.

A read that was interrupted in the queue is not counted, and the log of the gate
can lack a line. Do not use a session again whose request was interrupted. It
may refuse every later request with `TOPOLOGY_CHANGED:CONNECTION` or
`UNSUPPORTED:LEASE_BUSY`, or end one before its time.

Cases O1-D and O3-D run on a writer with one synchronous standby and one
asynchronous standby for the reads. The client reaches the writer through
a relay, so that the laboratory can cut or hold its connections, the
cancel connection included. Each case sets up its condition before the
deadline starts:

| Case | Condition | Expected outcome |
|---|---|---|
| `a-commit-cancelled` | the synchronous standby stops receiving WAL; deadline 3 s | `EXACT` marked as expired and the server's warning; the read of the request `TIMEOUT`; a later read with a fresh deadline `SATISFIED` |
| `b-write-blocked` | a lock makes the armed write wait | `TIMEOUT`; `COMMIT` not sent and nothing committed |
| `c-connection-lost` | the relay cuts the connection while `COMMIT` waits for the stopped standby | `COMMIT_UNKNOWN` before the deadline; the writer committed |
| `d-network-held` | the relay holds the replies from `COMMIT` on | `COMMIT_UNKNOWN` marked as expired one second after the deadline; the writer committed |
| `e-wait-timeout` | replay paused; reserve 1 s | the server's timeout ends the `WAIT`: `TIMEOUT` and one record |
| `f-closely-spaced` | replay paused; no reserve | the server's timeout or the deadline ends the read: `TIMEOUT`, a record only for the server's timeout |
| `g-read-blocked` | the standby replays an `ACCESS EXCLUSIVE` lock on the receipt table | the read waits on the lock and is cancelled at the deadline: `TIMEOUT`, no record |

The audit reads only the evidence. For every run it checks the planned
outcome, that the client returned by the deadline plus one second, and that
it did not return early where the condition outlasts the deadline. It
checks the case's condition: the wait that the server showed for `COMMIT`
or the write, the relay's changes, the paused replay and the replayed lock.
It requires the cancel warning in the writer's log for case `a`, no
`COMMIT` for case `b`, and a committed write for cases `a`, `c` and `d`. It
checks the `WAIT` time taken from the deadline and the number of records, and
whether each result says truly that it was decided before its deadline.
Every `SATISFIED` read must end before its deadline, with the receipt of
its own write in its snapshot, the released receipt and the `COMMIT`
record of its transaction. That is stricter than the rule of the client: a read
that was decided in time and came back late is a finding here. The summary
counts false `SATISFIED` results.
`--caller application` runs the cases with the bounded application profile,
whose reads are judged by the row of their own write.

```bash
run=$(mktemp -d)
git ls-files -z | xargs -0 sha256sum > "$run/source.sha256"
PG_CONFIG="$PG_CONFIG" python3 -B lab/verify_deadline.py --root "$run/deadline" \
    --port 26400 --repeat 5 --source-manifest "$run/source.sha256"
python3 -B lab/audit_deadline.py "$run/deadline"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$run/deadline"
```

Case O2-D repeats the [overload of O2](#waiting-protected-reads-under-overload-o2)
with the limits in the client. `deadline-paused` and `deadline-slow-over`
have the arrivals, stall, budget and limits of `paused` and `slow-over`.
Each arm runs a client of its own with `read_limit` 8 and `read_queue` 16,
and the deadline starts with the request, so it covers the capture as well.
The comparison arm `deadline-unbounded` has the same arrivals and deadline
without the client's limits. The audit replays the client's admissions
under the request names and compares each of them with the deadline of its
read. Instead of the gate's budget, it checks that each
deadline started with its request, that every answer came by the deadline
plus one second, that no `SATISFIED` result was released after its
deadline, which again is stricter than the rule of the client, and that every
`WAIT` asked for the time left before the reserve.
`deadline-unbounded` must exceed the limits on the waits and backends of the
standby. Only a run of all three arms can pass. `--caller application` runs
the arms with the bounded application profile.

```bash
PG_CONFIG="$PG_CONFIG" python3 -B lab/verify_overload.py --deadline --root "$run/o2d" \
    --port 25000 --repeat 3 --source-manifest "$run/source.sha256"
python3 -B lab/audit_overload.py "$run/o2d"
python3 -B lab/scan_server_logs.py --known-issues lab/known_server_log_issues.json \
    --pg-ref REL_19_0 "$run/o2d"
```

The result qualifies the deadline and the limits of the laboratory client
with direct connections. The client's interface is not stable. A deadline
does not make an uncertain write certain.

## Validate TXA-7

Build PostgreSQL at the pinned `REL_19_0` revision and install the candidate,
the `default_version` of `pg_txanchor.control`, using the lab setup above. For
the seeded lineage run use the stock binary with debug symbols so GDB can stop
the disposable startup process at the pinned source line. Set `TXA3_PG_SRC` to
the clean PostgreSQL source checkout, `TXA3_GDB` to GDB and `TXA3_GDB_PREFIX` to
the timeout and local permissions needed for attaching to that process. The
script runs only against its own loopback clusters. Choose a free port block
spanning 24 ports per seed.

```bash
export TXA7_ROOT="$(mktemp -d /var/tmp/pg_txanchor/txa-7.XXXXXX)"
git ls-files -z | xargs -0r sha256sum > "$TXA7_ROOT/source.sha256"
python3 -B lab/verify_candidate_matrix.py \
    --root "$TXA7_ROOT/matrix" --port 25000 --seed 43002 --runs 20 --jobs 2 \
    --source-manifest "$TXA7_ROOT/source.sha256"
python3 -B lab/audit_candidate_matrix.py "$TXA7_ROOT/matrix" > "$TXA7_ROOT/matrix-audit.json"
sha256sum --strict --check "$TXA7_ROOT/source.sha256"
```

This run compares the TLS direct client and C validator with separately
observed COMMIT records, timeline history, completed and started replay and
held receipts. It places forks at an interior page end and on each side of a
segment boundary. A completed seed retains its logs, archived WAL hashes and
oracle evidence. A failed seed also retains its physical fixture.

Run the exact capture and PGXS checks, the targeted candidate check and the
stock direct suite with an OpenSSL-enabled production build configured without
`--enable-cassert` or injection points. The existing replay-barrier suite uses
a separate instrumented build of the same PostgreSQL revision, with the
replay barrier described in the TXA-4 evidence. For the production runtime run,
point `PG_CONFIG` to the production build with `pg_txanchor`, `pg_walinspect`
and `pgbench` installed. It exercises concurrent ledger transactions and uses
seeded barrier selection to place authority, backend, promotion and replay
changes at specific stages of actual direct reads.

```bash
python3 -B lab/verify_candidate_runtime.py \
    --root "$TXA7_ROOT/runtime" --port 24670 --seed 44011 \
    --source-manifest "$TXA7_ROOT/source.sha256"
python3 -B lab/verify_model.py \
    --root "$TXA7_ROOT/model" --tlc "$TLA2TOOLS_JAR"
```

Set `TLA2TOOLS_JAR` to the [v1.7.4 TLA+ tools release](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4)
and use Java 17. The runner checks the JAR checksum and records the model
checksum, tool version, state counts, commands and witness traces. [Model bounds](../model/README.md)
