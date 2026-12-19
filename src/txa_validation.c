#include "postgres.h"

#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/transam.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/pg_lsn.h"
#include "utils/timestamp.h"

#include "txa_dml.h"
#include "txa_history.h"

#define TXA_TOKEN_V2_MAX 232
#define TXA_TOKEN_FIELDS 9

typedef struct TxaAnchor
{
    uint64 system;
    Oid database;
    TimeLineID tli;
    XLogRecPtr start;
    XLogRecPtr end;
    const char *digest;
} TxaAnchor;

typedef struct TxaReplay
{
    XLogRecPtr completed;
    TimeLineID completed_tli;
    XLogRecPtr started;
    TimeLineID started_tli;
} TxaReplay;

PG_FUNCTION_INFO_V1(pg_txanchor_validate);
PG_FUNCTION_INFO_V1(pg_txanchor_history);
PG_FUNCTION_INFO_V1(pg_txanchor_capabilities);
PG_FUNCTION_INFO_V1(pg_txanchor_capabilities_0_6);

static bool
parse_uint(const char *field, int radix, int max_digits, uint64 *result)
{
    uint64 value = 0;
    int digits = 0;

    for (; *field; field++)
    {
        int digit;

        if (*field >= '0' && *field <= '9')
            digit = *field - '0';
        else if (*field >= 'A' && *field <= 'F')
            digit = *field - 'A' + 10;
        else
            return false;
        if (++digits > max_digits || digit >= radix ||
            value > (PG_UINT64_MAX - digit) / radix)
            return false;
        value = value * radix + digit;
    }

    *result = value;
    return digits > 0;
}

static bool
parse_lsn(char *field, XLogRecPtr *lsn)
{
    char *slash = strchr(field, '/');
    uint64 high;
    uint64 low;

    if (!slash)
        return false;
    *slash = '\0';
    if (!parse_uint(field, 16, 8, &high) || !parse_uint(slash + 1, 16, 8, &low))
        return false;
    *lsn = (high << 32) | low;
    return true;
}

static bool
valid_timestamp(const char *field)
{
    bool negative = *field == '-';
    uint64 magnitude;
    Timestamp stamp;

    if (!parse_uint(field + negative, 10, 19, &magnitude) || magnitude > PG_INT64_MAX)
        return false;
    stamp = negative ? -(int64) magnitude : (int64) magnitude;
    return IS_VALID_TIMESTAMP(stamp);
}

/* Bound the varlena before any detoasting. All fields are interpreted as ASCII. */
static const char *
parse_token(Datum argument, char buffer[TXA_TOKEN_V2_MAX + 1], TxaAnchor *anchor)
{
    static const char exact[] = "TXA1:v2:exact:";
    static const char request_chars[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.-";
    text *token;
    size_t length;
    char *next;
    char *fields[TXA_TOKEN_FIELDS];
    uint64 database;
    uint64 timeline;
    uint64 xid;

    if (toast_raw_datum_size(argument) > VARHDRSZ + TXA_TOKEN_V2_MAX)
        return "INVALID_TOKEN";
    token = DatumGetTextPP(argument);
    length = VARSIZE_ANY_EXHDR(token);
    memcpy(buffer, VARDATA_ANY(token), length);
    buffer[length] = '\0';
    if (memchr(buffer, '\0', length))
        return "INVALID_TOKEN";
    if (strncmp(buffer, "TXA1:v1:", sizeof("TXA1:v1:") - 1) == 0)
        return "UNSUPPORTED";
    if (strncmp(buffer, exact, sizeof(exact) - 1) != 0)
        return "INVALID_TOKEN";

    next = buffer + sizeof(exact) - 1;
    for (int i = 0; i < TXA_TOKEN_FIELDS - 1; i++)
    {
        char *colon = strchr(next, ':');

        if (!colon)
            return "INVALID_TOKEN";
        fields[i] = next;
        *colon = '\0';
        next = colon + 1;
    }
    fields[8] = next;
    length = strlen(fields[8]);
    if (length == 0 || length > 64 || strspn(fields[8], request_chars) != length ||
        strlen(fields[7]) != TXA_ANCESTRY_HEX_LEN ||
        strspn(fields[7], "0123456789abcdef") != TXA_ANCESTRY_HEX_LEN ||
        !valid_timestamp(fields[6]) ||
        !parse_lsn(fields[4], &anchor->start) || !parse_lsn(fields[5], &anchor->end) ||
        XLogRecPtrIsInvalid(anchor->start) || anchor->start >= anchor->end ||
        !parse_uint(fields[0], 10, 20, &anchor->system) || anchor->system == 0 ||
        !parse_uint(fields[1], 10, 10, &database) || database == 0 || database > PG_UINT32_MAX ||
        !parse_uint(fields[2], 10, 10, &timeline) || timeline == 0 || timeline > PG_UINT32_MAX ||
        !parse_uint(fields[3], 10, 20, &xid) || !TransactionIdIsNormal((TransactionId) xid))
        return "INVALID_TOKEN";

    anchor->database = (Oid) database;
    anchor->tli = (TimeLineID) timeline;
    anchor->digest = fields[7];
    return NULL;
}

static void
read_replay(TxaReplay *replay)
{
    /* Each PG19 API returns a pair from one shared-memory observation. */
    replay->completed = GetXLogReplayRecPtr(&replay->completed_tli);
    replay->started = GetCurrentReplayRecPtr(&replay->started_tli);
}

static bool
branch_contains(const TxaHistory *history, TimeLineID tli, XLogRecPtr point)
{
    XLogRecPtr start;
    XLogRecPtr end;
    int prefix;

    return !XLogRecPtrIsInvalid(point) &&
        txa_history_branch(history, tli, &start, &end, &prefix) &&
        start <= point && point <= end;
}

static bool
read_recovery_history(TxaReplay *replay, TxaHistory *history)
{
    read_replay(replay);
    if (!txa_history_read(replay->started_tli, history))
        return false;

    /* Retrace both points after the file read and reject a timeline switch. */
    read_replay(replay);
    return replay->started_tli == history->tli &&
        replay->completed_tli <= replay->started_tli &&
        replay->completed <= replay->started &&
        branch_contains(history, replay->completed_tli, replay->completed) &&
        branch_contains(history, replay->started_tli, replay->started);
}

static Datum
history_text(const TxaHistory *history)
{
    StringInfoData out;
    text *result;

    initStringInfo(&out);
    for (int i = 0; i < history->count; i++)
    {
        const TxaFork *fork = &history->forks[i];

        if (i > 0)
            appendStringInfoChar(&out, '\n');
        appendStringInfo(&out, "%u\t%X/%X", fork->tli, LSN_FORMAT_ARGS(fork->end));
    }
    result = cstring_to_text_with_len(out.data, out.len);
    pfree(out.data);
    return PointerGetDatum(result);
}

static const char *
local_coverage(const TxaAnchor *anchor, const TxaHistory *history,
               const TxaReplay *replay)
{
    XLogRecPtr start;
    XLogRecPtr end;
    int prefix;
    char digest[TXA_ANCESTRY_HEX_LEN + 1];

    if (!txa_history_branch(history, anchor->tli, &start, &end, &prefix) ||
        !txa_history_hash(history, prefix, digest) ||
        strcmp(digest, anchor->digest) != 0)
        return "HISTORY_UNKNOWN";
    if (anchor->start < start)
        return "INVALID_TOKEN";
    if (anchor->end > end)
        return "HISTORY_UNKNOWN";
    return replay->completed >= anchor->end ? "COVERED" : "BEHIND";
}

static Datum
result_row(FunctionCallInfo fcinfo, Datum *values, bool *nulls, int columns)
{
    TupleDesc desc;

    if (get_call_result_type(fcinfo, NULL, &desc) != TYPEFUNC_COMPOSITE ||
        desc->natts != columns)
        elog(ERROR, "unexpected TXAnchor result type");
    return HeapTupleGetDatum(heap_form_tuple(BlessTupleDesc(desc), values, nulls));
}

/*
 * The replay and history reads rely on recovery behaviour that was verified only on the
 * release this build is for, so on another release validate() and history() refuse, as
 * arm() does.
 */
static bool
release_qualified(void)
{
    const char *server_version;

    return txa_dml_server_qualified(&server_version);
}

Datum
pg_txanchor_validate(PG_FUNCTION_ARGS)
{
    Datum values[12] = {0};
    bool nulls[12] = {false};
    bool qualified = release_qualified();
    uint64 system = GetSystemIdentifier();
    bool recovery = RecoveryInProgress();
    TxaReplay replay = {0};
    TxaHistory history = {0};
    bool known_history = qualified && recovery && read_recovery_history(&replay, &history);
    TxaAnchor anchor;
    char token[TXA_TOKEN_V2_MAX + 1];
    const char *outcome = PG_ARGISNULL(0) ? NULL :
        parse_token(PG_GETARG_DATUM(0), token, &anchor);

    recovery = recovery && RecoveryInProgress();
    if (!qualified)
        outcome = "UNSUPPORTED";
    else if (!outcome)
    {
        if (!PG_ARGISNULL(0) && (anchor.system != system || anchor.database != MyDatabaseId))
            outcome = "CLUSTER_MISMATCH";
        else if (!recovery)
            outcome = "TOPOLOGY_CHANGED";
        else if (!known_history)
            outcome = "HISTORY_UNKNOWN";
        else if (PG_ARGISNULL(0))
            outcome = "OBSERVED";
        else
            outcome = local_coverage(&anchor, &history, &replay);
    }

    values[0] = CStringGetTextDatum(outcome);
    values[1] = CStringGetTextDatum(psprintf(UINT64_FORMAT, system));
    values[2] = ObjectIdGetDatum(MyDatabaseId);
    values[3] = Int32GetDatum(MyProcPid);
    values[4] = TimestampTzGetDatum(MyStartTimestamp);
    values[5] = BoolGetDatum(recovery);
    if (recovery && qualified)
    {
        values[6] = LSNGetDatum(replay.completed);
        values[7] = Int64GetDatum(replay.completed_tli);
        values[8] = LSNGetDatum(replay.started);
        values[9] = Int64GetDatum(replay.started_tli);
    }
    else
        nulls[6] = nulls[7] = nulls[8] = nulls[9] = true;
    if (recovery && known_history)
    {
        values[10] = Int64GetDatum(history.tli);
        values[11] = history_text(&history);
    }
    else
        nulls[10] = nulls[11] = true;

    if (history.forks)
        pfree(history.forks);
    PG_RETURN_DATUM(result_row(fcinfo, values, nulls, lengthof(values)));
}

Datum
pg_txanchor_history(PG_FUNCTION_ARGS)
{
    Datum values[3] = {0};
    bool nulls[3] = {false};
    bool qualified = release_qualified();
    bool recovery = RecoveryInProgress();
    TxaHistory history = {0};
    TxaReplay replay;
    bool known = qualified && (recovery ? read_recovery_history(&replay, &history) :
        txa_history_read(GetWALInsertionTimeLine(), &history));

    if (recovery && !RecoveryInProgress())
        known = false;
    values[0] = CStringGetTextDatum(known ? "OBSERVED" : "HISTORY_UNKNOWN");
    if (known)
    {
        values[1] = Int64GetDatum(history.tli);
        values[2] = history_text(&history);
    }
    else
        nulls[1] = nulls[2] = true;

    if (history.forks)
        pfree(history.forks);
    PG_RETURN_DATUM(result_row(fcinfo, values, nulls, lengthof(values)));
}

Datum
pg_txanchor_capabilities(PG_FUNCTION_ARGS)
{
    PG_RETURN_TEXT_P(cstring_to_text("pg_txanchor/0.5.0 txa-v2-exact direct-physical"));
}

/*
 * Version 0.6.0 adds arm(text, text) with report delivery.  Each extension
 * version names its own symbol, so a 0.5.0 installation that runs this library
 * keeps reporting the profile of its own SQL objects.
 */
Datum
pg_txanchor_capabilities_0_6(PG_FUNCTION_ARGS)
{
    PG_RETURN_TEXT_P(cstring_to_text("pg_txanchor/0.6.0 txa-v2-exact direct-physical token-report"));
}
