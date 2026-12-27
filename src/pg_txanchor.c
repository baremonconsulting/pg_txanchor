#include "postgres.h"

#include "access/detoast.h"
#include "access/genam.h"
#include "access/parallel.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_authid_d.h"
#include "catalog/pg_collation_d.h"
#include "catalog/pg_depend_d.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_proc_d.h"
#include "catalog/pg_type_d.h"
#include "commands/extension.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "parser/scansup.h"
#include "storage/lmgr.h"
#include "storage/sinval.h"
#include "tcop/pquery.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/injection_point.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "txa_dml.h"
#include "txa_history.h"
#include "txa_token.h"

PG_MODULE_MAGIC;

#define TXA_ID_MAX 64
#define TXA_PAYLOAD_MAX 4096

/*
 * The extension version that this library was built from.  negotiate()
 * reports it as a diagnostic next to the version that a database has
 * installed, which can be older.
 */
#define TXA_LIBRARY_VERSION "0.7.0"

/* The longest installed version that negotiate() reports. */
#define TXA_VERSION_MAX 32

/* Bytes of the random value of the backend incarnation. */
#define TXA_INCARNATION_RANDOM_BYTES 16

/*
 * A bound of the document of negotiate().  Every part of the document has a
 * fixed longest form, and their sum stays well below this.
 */
#define TXA_NEGOTIATE_MAX 1024

/* Characters of the longest uint64 or int64, of a uint32 and of an LSN. */
#define TXA_U64_CHARS 20
#define TXA_U32_CHARS 10
#define TXA_LSN_CHARS 17

/*
 * The longest v2 token: the system identifier, database OID, timeline, full
 * XID, the start and end of the commit record, its time, the ancestry digest
 * and the request ID, after the prefix and each followed by a colon but the
 * last.
 */
StaticAssertDecl(TXA_TOKEN_V2_MAX ==
                 sizeof("TXA1:v2:exact:") - 1 +
                 3 * TXA_U64_CHARS + 2 * TXA_U32_CHARS + 2 * TXA_LSN_CHARS +
                 TXA_ANCESTRY_HEX_LEN + TXA_ID_MAX + 8,
                 "TXA_TOKEN_V2_MAX must be the length of the longest v2 token");

/* The longest value of pg_txanchor.commit_token: R1:<seq>:<request ID>:<outcome> */
#define TXA_REPORT_MAX 321
StaticAssertDecl(TXA_REPORT_MAX ==
                 sizeof("R1:") - 1 + TXA_U64_CHARS + 1 + TXA_ID_MAX + 1 + TXA_TOKEN_V2_MAX,
                 "TXA_REPORT_MAX must be the length of the longest reported value");

typedef enum TxaCall
{
    TXA_CALL_OTHER,
    TXA_CALL_ARM,
    TXA_CALL_WRITE,
    TXA_CALL_TAKE,
    TXA_CALL_OBSERVE_XID
} TxaCall;

typedef enum TxaReason
{
    TXA_REASON_NONE,
    TXA_REASON_NO_SUPPORTED_WRITE,
    TXA_REASON_UNSUPPORTED_EFFECT,
    TXA_REASON_SUBXACT_ABORT,
    TXA_REASON_TWO_PHASE,
    TXA_REASON_ABORTED,
    TXA_REASON_DURABILITY,
    TXA_REASON_COMMIT_LINKAGE,
    TXA_REASON_HISTORY
} TxaReason;

/*
 * A report arm also records its sequence number and the session user, which
 * publication compares with the identity at the end of the transaction.
 */
typedef struct TxaRequest
{
    char id[TXA_ID_MAX + 1];
    Oid user_oid;
    Oid extension_oid;
    bool report;
    uint64 seq;
    Oid session_user_oid;
} TxaRequest;

typedef struct TxaDmlState
{
    QueryDesc *query;
    List *foreign_key_peers;
    XLogRecPtr start;
    bool ran;
    bool finishing;
    MemoryContextCallback cleanup;
} TxaDmlState;

typedef struct TxaCapture
{
    bool explicit_begin;
    bool protocol_proved;
    bool prearm_effect_seen;
    bool open_after_message;
    bool armed;
    bool application_dml;
    bool token_v2;
    bool writing;
    bool receipt_written;
    bool dml_incomplete;
    bool internal_insert_seen;
    bool precommit_valid;
    TxaRequest request;
    TxaReason reason;
    Oid relation_oid;
    TxaDmlState *dml;
    XLogRecPtr observed_end;
    XLogRecPtr write_end;
    XLogRecPtr prior_commit_end;
    FullTransactionId full_xid;
    TimeLineID timeline;
    XLogRecPtr branch_start;
    char ancestry[TXA_ANCESTRY_HEX_LEN + 1];
} TxaCapture;

typedef struct TxaResult
{
    bool pending;

    /*
     * While the outcome waits for take, a message has ended outside a
     * transaction, the last one at statement timestamp statement_start.
     */
    bool message_ended;
    TimestampTz statement_start;
    bool token_v2;
    TxaRequest request;
    TxaReason reason;
    uint64 system_identifier;
    Oid database_oid;
    FullTransactionId full_xid;
    TimeLineID timeline;
    XLogRecPtr commit_start;
    XLogRecPtr commit_end;
    TimestampTz commit_time;
    char ancestry[TXA_ANCESTRY_HEX_LEN + 1];
} TxaResult;

/* False on a release this build is not qualified for: see _PG_init(). */
static bool server_qualified;

/*
 * pg_txanchor.commit_token holds the outcome of the last report arm of this
 * session.  Only the identity that the value was published for may see it:
 * published_user and published_session are invalid while it is empty, or
 * while a value that failed to replace it is left over.
 */
static char *commit_token;
static config_handle *commit_token_handle;
static Oid published_user = InvalidOid;
static Oid published_session = InvalidOid;

/*
 * The sequence number of the last report arm of this backend.  The first one
 * draws a random start below 2^52 (txa_arm), so that a value of another
 * backend pairs with an arm only by chance, and every later one adds one.
 */
static uint64 report_seq;
static bool report_seq_started;

/*
 * The random value of the backend incarnation that negotiate() reports.  The
 * first negotiate() call of the backend draws it, and it stays until the
 * backend exits.  It is not drawn in _PG_init: under shared_preload_libraries
 * every backend would inherit the postmaster's value.  It is process memory
 * and no configuration parameter, so no statement, no abort of a transaction
 * or subtransaction and no reset of the session state changes it.
 */
static uint8 incarnation_random[TXA_INCARNATION_RANDOM_BYTES];
static bool incarnation_random_drawn;

/* A result lives only until the next standalone API call on this backend. */
static bool lifecycle_ready;
static TxaCapture capture;
static TxaResult result;
static TxaCall executing_call;
static Oid executing_function;

/*
 * Set when the watch below may have missed a Parse, and from the start in a
 * backend that loaded us lazily, which has not seen the Parses before the
 * load.  exec_simple_query drops the unnamed statement, so only a top-level
 * simple-protocol statement clears this.  A BEGIN over the extended protocol
 * is proved only while it is clear.
 */
static bool unproved_parse_since_simple;

/*
 * No hook runs for a Parse, so the parameter types of the unnamed statement
 * are known only once a Bind of it has run their input functions.  The
 * message watch finds its CachedPlanSource when the Parse ends and tracks it
 * here until PostgreSQL drops it; unnamed_unproved stays set until a Bind of
 * it shows proved parameter types.  While set, arm is unproved.  This also
 * keeps arm from qualifying after an unnamed Parse whose analysis ran a type's
 * input function: by arm the statement is still unbound, or its Bind counted
 * as a statement (txa_classify_portal), or dropping it cleared
 * protocol_proved.  No such state
 * follows a named Parse (see lab/README.md).
 */
static MemoryContext unnamed_source;
static bool unnamed_unproved;

/*
 * No hook runs for a Parse message: exec_parse_message analyses the statement
 * without planning or executing it, and for an empty or comment-only
 * statement it skips parse analysis too.  The statement's one lasting trace
 * is the CachedPlanSource that SaveCachedPlan moves under
 * CacheMemoryContext.  PostgresMain resets MessageContext before it reads
 * each frontend message: the reset deletes MessageContext's children first
 * and then runs MessageContext's own callbacks.  A callback on a child
 * registers one on MessageContext, and that one creates the next child, so
 * txa_message_end runs once after every message without registering a
 * callback on a context during that context's own reset.
 */
static bool preloaded;
static bool message_watch_started;
static bool message_watch_live;
static bool message_folded;

/*
 * The last statement texts that txa_call_source() found to be plain API
 * calls, replaced in turn, and the context in which it parses a text.  A
 * client that prepares its calls alternates between a few texts.
 */
#define TXA_CALL_TEXTS 4

typedef struct TxaCallText
{
    size_t length;
    char text[1024];
} TxaCallText;

static TxaCallText call_texts[TXA_CALL_TEXTS];
static int call_text_next;
static MemoryContext call_text_context;

/*
 * The kinds of call that txa_member_call() found for the last functions of
 * schema txanchor, replaced in turn.  Each entry holds what pg_depend and
 * pg_proc showed while SharedInvalidMessageCounter was known_calls_counter;
 * txa_known_call() says when an entry may stand in for them.
 */
#define TXA_KNOWN_CALLS 8

typedef struct TxaKnownCall
{
    Oid function;               /* InvalidOid while the entry is free */
    Oid extension;
    TxaCall kind;
} TxaKnownCall;

static TxaKnownCall known_calls[TXA_KNOWN_CALLS];
static int known_call_next;
static uint64 known_calls_counter;

/*
 * Whether arm found the parameter types of every named prepared statement
 * proved, with no CachedPlanSource other than the unnamed statement's created
 * since (txa_new_plan_sources clears it).  DEALLOCATE and Close only remove
 * statements, so a proved verdict stays proved until a statement is prepared
 * or parsed; an unproved verdict is not kept.
 */
static bool prepared_proved;
static MemoryContext plan_source_mark;
static MemoryContextCallback message_child_callback;
static MemoryContextCallback message_end_callback;

/*
 * A Bind creates its portal, runs the input functions of its parameters and
 * plans its statement before any statement hook runs, and it starts the
 * executor only of a SELECT.  In PostgreSQL 19.0 the context of every portal
 * is a child named "PortalContext" of TopPortalContext, identified by the
 * portal's name or "<unnamed>", and a new child is linked first.  portal_mark
 * is moved back to the front of those children at the end of every message,
 * so the children ahead of it are the portals created during the message that
 * ends; txa_message_end classifies the ones that survive it.  The first message
 * end after the watch starts classifies every portal (portal_scan_all), since
 * no hook saw the messages before.
 */
static MemoryContext top_portal_context;
static MemoryContext portal_mark;
static MemoryContextCallback portal_mark_callback;
static bool portal_scan_all;
static needs_fmgr_hook_type previous_needs_fmgr;
static fmgr_hook_type previous_fmgr;
static ExecutorStart_hook_type previous_executor_start;
static ExecutorRun_hook_type previous_executor_run;
static ExecutorFinish_hook_type previous_executor_finish;
static ProcessUtility_hook_type previous_process_utility;
static object_access_hook_type previous_object_access;

void _PG_init(void);

PG_FUNCTION_INFO_V1(pg_txanchor_probe_version);
PG_FUNCTION_INFO_V1(pg_txanchor_negotiate_0_7);
PG_FUNCTION_INFO_V1(pg_txanchor_arm);
PG_FUNCTION_INFO_V1(pg_txanchor_arm_dml);
PG_FUNCTION_INFO_V1(pg_txanchor_arm_v2);
PG_FUNCTION_INFO_V1(pg_txanchor_arm_report);
PG_FUNCTION_INFO_V1(pg_txanchor_capture_write);
PG_FUNCTION_INFO_V1(pg_txanchor_take_commit_token);

static const char *
txa_reason_name(TxaReason reason)
{
    switch (reason)
    {
        case TXA_REASON_NO_SUPPORTED_WRITE:
            return "NO_SUPPORTED_WRITE";
        case TXA_REASON_UNSUPPORTED_EFFECT:
            return "UNSUPPORTED_EFFECT";
        case TXA_REASON_SUBXACT_ABORT:
            return "SUBXACT_ABORT";
        case TXA_REASON_TWO_PHASE:
            return "TWO_PHASE";
        case TXA_REASON_ABORTED:
            return "ABORTED";
        case TXA_REASON_DURABILITY:
            return "DURABILITY_UNPROVED";
        case TXA_REASON_COMMIT_LINKAGE:
            return "COMMIT_LINKAGE_UNPROVED";
        case TXA_REASON_HISTORY:
            return "HISTORY_UNKNOWN";
        case TXA_REASON_NONE:
            break;
    }
    return "NO_TOKEN";
}

static void
txa_invalidate(TxaReason reason)
{
    if (capture.armed && capture.reason == TXA_REASON_NONE)
        capture.reason = reason;
}

static void
txa_clear_result(void)
{
    memset(&result, 0, sizeof(result));
}

/* Before arm, an aborted block does not count: see txa_before_begin(). */
static void
txa_other_statement(void)
{
    if (capture.armed)
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
    else if (IsTransactionState())
        capture.prearm_effect_seen = true;
    txa_clear_result();
}

static bool
txa_begin_statement(Node *node)
{
    return node != NULL && IsA(node, TransactionStmt) &&
           (((TransactionStmt *) node)->kind == TRANS_STMT_BEGIN ||
            ((TransactionStmt *) node)->kind == TRANS_STMT_START);
}

/*
 * Without a Sync, PostgreSQL runs the statements of a pipeline segment in one
 * transaction, and BEGIN turns that transaction into a block: statements
 * before BEGIN become part of the transaction that arm() captures.  The first
 * of them runs before the transaction is a block, where the checks that test
 * IsTransactionBlock() do not apply, so any hook activity before the explicit
 * BEGIN, other than BEGIN's own, counts as an effect before arm.
 *
 * The COMMIT or ROLLBACK that ends a failed block runs in the aborted
 * transaction, and no transaction callback follows it to clear the capture,
 * so it must not mark the next transaction.  It has no effect to count.
 */
static void
txa_before_begin(void)
{
    if (!capture.explicit_begin && IsTransactionState())
        capture.prearm_effect_seen = true;
}

static char *
txa_request_id(Datum value)
{
    char *id;
    Size size = toast_raw_datum_size(value);
    Size len;

    if (size <= VARHDRSZ || size > VARHDRSZ + TXA_ID_MAX)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid TXAnchor request or operation ID")));

    len = size - VARHDRSZ;
    id = TextDatumGetCString(value);
    if (len != strlen(id) ||
        strspn(id, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.") != len)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid TXAnchor request or operation ID")));
    return id;
}

static bool
txa_capture_relation_is_exact(Relation relation, Oid extension_oid)
{
    TupleDesc descriptor = RelationGetDescr(relation);
    List *indexes;
    Oid index_oid;
    Relation index_relation;
    bool valid;

    if (getExtensionOfObject(RelationRelationId,
                             RelationGetRelid(relation)) != extension_oid ||
        relation->rd_rel->relkind != RELKIND_RELATION ||
        relation->rd_rel->relam != HEAP_TABLE_AM_OID ||
        relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        relation->rd_rel->relhasrules || relation->rd_rel->relrowsecurity ||
        relation->rd_rel->relforcerowsecurity || relation->rd_rel->relispartition ||
        relation->rd_rel->relhassubclass || relation->trigdesc != NULL ||
        relation->rd_rules != NULL || descriptor->natts != 5 ||
        (descriptor->constr != NULL &&
         (descriptor->constr->num_defval != 0 || descriptor->constr->num_check != 0)))
        return false;

#define TXA_ATTR_OK(n, expected_name, expected_type) \
    (!TupleDescAttr(descriptor, (n) - 1)->attisdropped && \
     TupleDescAttr(descriptor, (n) - 1)->attnotnull && \
     TupleDescAttr(descriptor, (n) - 1)->attgenerated == '\0' && \
     TupleDescAttr(descriptor, (n) - 1)->attidentity == '\0' && \
     TupleDescAttr(descriptor, (n) - 1)->atttypid == (expected_type) && \
     strcmp(NameStr(TupleDescAttr(descriptor, (n) - 1)->attname), \
            (expected_name)) == 0)
    if (!TXA_ATTR_OK(1, "request_id", TEXTOID) ||
        !TXA_ATTR_OK(2, "op_id", TEXTOID) ||
        !TXA_ATTR_OK(3, "payload", TEXTOID) ||
        !TXA_ATTR_OK(4, "committed_at", TIMESTAMPTZOID) ||
        !TXA_ATTR_OK(5, "full_xid", XID8OID))
        return false;
#undef TXA_ATTR_OK

    indexes = RelationGetIndexList(relation);
    if (list_length(indexes) != 1)
    {
        list_free(indexes);
        return false;
    }
    index_oid = linitial_oid(indexes);
    list_free(indexes);
    index_relation = index_open(index_oid, AccessShareLock);
    valid = index_relation->rd_rel->relam == BTREE_AM_OID &&
            index_relation->rd_index->indisprimary &&
            index_relation->rd_index->indisunique &&
            index_relation->rd_index->indimmediate &&
            index_relation->rd_index->indisvalid &&
            index_relation->rd_index->indnkeyatts == 1 &&
            index_relation->rd_index->indnatts == 1 &&
            index_relation->rd_index->indkey.values[0] == 1 &&
            index_relation->rd_opfamily[0] == TEXT_BTREE_FAM_OID &&
            index_relation->rd_opcintype[0] == TEXTOID &&
            index_relation->rd_indcollation[0] == DEFAULT_COLLATION_OID &&
            RelationGetIndexExpressions(index_relation) == NIL &&
            RelationGetIndexPredicate(index_relation) == NIL;
    index_close(index_relation, NoLock);
    return valid;
}

/*
 * Which API call a function of schema txanchor makes: the one its name says,
 * if it is a member of the extension.
 */
static TxaCall
txa_member_call(Oid function, Oid extension)
{
    char *name;
    TxaCall kind = TXA_CALL_OTHER;

    if (getExtensionOfObject(ProcedureRelationId, function) != extension)
        return TXA_CALL_OTHER;
    name = get_func_name(function);
    if (name != NULL)
    {
        if (strcmp(name, "arm") == 0)
            kind = TXA_CALL_ARM;
        else if (strcmp(name, "capture_write") == 0)
            kind = TXA_CALL_WRITE;
        else if (strcmp(name, "take_commit_token") == 0)
            kind = TXA_CALL_TAKE;
        pfree(name);
    }
    return kind;
}

static void
txa_forget_known_calls(void)
{
    bool forgot = false;

    for (int i = 0; i < TXA_KNOWN_CALLS; i++)
    {
        if (OidIsValid(known_calls[i].function))
            forgot = true;
        known_calls[i].function = InvalidOid;
    }
    if (forgot)
        elog(DEBUG2, "pg_txanchor call check: forgot remembered results");
}

/*
 * Every change of pg_proc also advances the message counter, except under
 * debug_discard_caches, which runs the callbacks without messages.  The
 * callback keeps the remembered calls out of use there too.
 *
 * The callback runs inside the processing of invalidation messages, so it
 * must not report anything: a report that is sent can service an interrupt,
 * and an error there would skip the callbacks that follow.  It only forgets;
 * the call check logs nothing for it.
 */
static void
txa_known_calls_callback(Datum arg, SysCacheIdentifier cacheid, uint32 hashvalue)
{
    for (int i = 0; i < TXA_KNOWN_CALLS; i++)
        known_calls[i].function = InvalidOid;
}

/*
 * txa_member_call(), or the kind of call it found before for the same
 * function and extension.
 *
 * A change of pg_depend sends no catcache invalidation that a callback could
 * see; it only makes the next catalog scan take a new snapshot.  What a scan
 * of pg_depend finds is fixed, however, by the invalidation messages that this
 * backend has accepted when it scans, and opening pg_depend accepts them,
 * unless the transaction already holds its AccessShareLock (see
 * LockRelationOid).  A backend that commits a change of pg_depend or pg_proc
 * queues its messages before it releases its locks and before its client
 * learns of the commit, and every accepted message advances
 * SharedInvalidMessageCounter, also a message for another database and a
 * reset of the queue.  The commit itself is visible earlier, from
 * ProcArrayEndTransaction() until AtEOXact_Inval() queues the messages, a
 * window that includes the transaction callbacks of that backend and has no
 * upper bound.  A scan with a new snapshot sees the change there, while a
 * remembered kind gives the result from before it until the messages arrive;
 * COMMIT PREPARED and replay on a standby have the same window, and
 * lab/README.md lists it among the exceptions.  So a remembered kind stands
 * in for the lookup only where the lookup would accept messages, only while
 * no message has been accepted since it was found, and never in a transaction
 * that could have changed the catalogs itself: that needs an XID, which a
 * subtransaction gets only after its top-level transaction has one.
 */
static TxaCall
txa_known_call(Oid function, Oid extension)
{
    uint64 counter;
    TxaCall kind;
    TxaKnownCall *entry;

    if (FullTransactionIdIsValid(GetTopFullTransactionIdIfAny()) ||
        CheckRelationOidLockedByMe(DependRelationId, AccessShareLock, false))
    {
        elog(DEBUG2, "pg_txanchor call check: function %u checked without remembered results",
             function);
        return txa_member_call(function, extension);
    }

    /* Accept the messages that opening pg_depend would accept. */
    AcceptInvalidationMessages();
    counter = SharedInvalidMessageCounter;
    if (counter != known_calls_counter)
    {
        txa_forget_known_calls();
        known_calls_counter = counter;
    }
    for (int i = 0; i < TXA_KNOWN_CALLS; i++)
    {
        if (known_calls[i].function == function && known_calls[i].extension == extension)
        {
            elog(DEBUG2, "pg_txanchor call check: function %u from remembered result",
                 function);
            return known_calls[i].kind;
        }
    }

    kind = txa_member_call(function, extension);

    /*
     * The lookup can accept messages after its scan of pg_depend, when it
     * reads pg_proc: what it found need not reflect them.
     */
    if (SharedInvalidMessageCounter != counter)
    {
        elog(DEBUG2, "pg_txanchor call check: function %u checked, not remembered after an invalidation",
             function);
        return kind;
    }
    entry = &known_calls[known_call_next];
    known_call_next = (known_call_next + 1) % TXA_KNOWN_CALLS;
    entry->function = InvalidOid;
    entry->extension = extension;
    entry->kind = kind;
    entry->function = function;
    elog(DEBUG2, "pg_txanchor call check: function %u checked and remembered", function);
    return kind;
}

/*
 * Recognize a call of the installed API in a plan's target list: one call
 * with constants or external parameters of type text for arguments.  The
 * plan cannot show what parse analysis and the planner ran to produce those
 * constants: see txa_call_source().
 */
static TxaCall
txa_target_call(List *targetlist)
{
    TargetEntry *entry;
    FuncExpr *call;
    ListCell *cell;
    Oid namespace_oid;
    Oid extension_oid;

    if (list_length(targetlist) != 1)
        return TXA_CALL_OTHER;
    entry = linitial_node(TargetEntry, targetlist);
    if (entry->resjunk || !IsA(entry->expr, FuncExpr))
        return TXA_CALL_OTHER;
    call = (FuncExpr *) entry->expr;
    if (call->funcid == F_PG_CURRENT_XACT_ID_IF_ASSIGNED)
        return TXA_CALL_OBSERVE_XID;
    if (call->funcretset || call->funcresulttype != TEXTOID)
        return TXA_CALL_OTHER;
    foreach(cell, call->args)
    {
        Node *arg = lfirst(cell);

        if ((!IsA(arg, Const) &&
             !(IsA(arg, Param) && ((Param *) arg)->paramkind == PARAM_EXTERN)) ||
            exprType(arg) != TEXTOID)
            return TXA_CALL_OTHER;
    }

    namespace_oid = get_namespace_oid("txanchor", true);
    if (!OidIsValid(namespace_oid) || get_func_namespace(call->funcid) != namespace_oid)
        return TXA_CALL_OTHER;
    extension_oid = get_extension_oid("pg_txanchor", true);
    if (!OidIsValid(extension_oid))
        return TXA_CALL_OTHER;
    return txa_known_call(call->funcid, extension_oid);
}

static bool
txa_call_allowed(TxaCall call)
{
    if (capture.armed)
        return call == TXA_CALL_WRITE || call == TXA_CALL_OBSERVE_XID;
    return result.pending ? call == TXA_CALL_TAKE : call == TXA_CALL_ARM;
}

static bool
txa_ri_active(void)
{
    return capture.dml != NULL && capture.dml->finishing &&
           capture.dml->foreign_key_peers != NIL &&
           DatumGetInt32(OidFunctionCall0(F_PG_TRIGGER_DEPTH)) > 0;
}

static void
txa_observe_between_writes(void)
{
    if (capture.armed && capture.application_dml && capture.dml == NULL &&
        !capture.writing && XactLastRecEnd != capture.observed_end)
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
}

/*
 * exec_simple_query drops the unnamed statement and runs each statement in
 * the unnamed portal without a cached plan, with debug_query_string itself as
 * the portal's source text.  exec_bind_message copies the query string into
 * a bound portal and exec_execute_message points debug_query_string at
 * another copy, so an extended-protocol portal never matches, even after a
 * CALL or DO that rolled back released its cached plan.  Cursor portals carry
 * a name.
 */
static bool
txa_simple_protocol_portal(void)
{
    return ActivePortal != NULL && ActivePortal->cplan == NULL &&
           ActivePortal->name != NULL && ActivePortal->name[0] == '\0' &&
           ActivePortal->sourceText != NULL &&
           ActivePortal->sourceText == debug_query_string;
}

static void
txa_note_simple_protocol(void)
{
    if (txa_simple_protocol_portal())
        unproved_parse_since_simple = false;
}

/* The message watch may have missed a Parse: assume it left an unproved statement. */
static void
txa_unobserved_parse(void)
{
    unproved_parse_since_simple = true;
    if (capture.explicit_begin)
    {
        capture.protocol_proved = false;
        if (capture.application_dml)
            txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
    }
}

/*
 * Whether a CachedPlanSource belongs to the unnamed statement.  In PostgreSQL
 * 19.0, exec_parse_message analyses an unnamed statement in a context named
 * "unnamed prepared statement", which CompleteCachedPlan makes a child of the
 * plan source; a named statement, PREPARE and SPI get a "CachedPlanQuery"
 * child instead.
 */
static bool
txa_unnamed_plan_source(MemoryContext source)
{
    MemoryContext child;

    for (child = source->firstchild; child != NULL; child = child->nextchild)
    {
        if (strcmp(child->name, "unnamed prepared statement") == 0)
            return true;
    }
    return false;
}

/*
 * Whether every named prepared statement has proved parameter types, from
 * the kept verdict when there is one.
 */
static bool
txa_prepared_statements_proved(void)
{
    if (!prepared_proved)
        prepared_proved = txa_dml_prepared_parameters();
    return prepared_proved;
}

/* Tokens of a transaction statement, for txa_begin_text. */
typedef enum TxaToken
{
    TXA_TOKEN_END,
    TXA_TOKEN_WORD,
    TXA_TOKEN_COMMA,
    TXA_TOKEN_SEMICOLON,
    TXA_TOKEN_OTHER
} TxaToken;

/* Longer than any keyword of a transaction statement. */
#define TXA_WORD_LEN 16

/*
 * Read the next token of *text, skipping whitespace and comments as the core
 * scanner does, and advance *text past it.  A word of ASCII letters is copied
 * in lower case to word.  Anything a transaction statement cannot hold,
 * including an unterminated comment, is TXA_TOKEN_OTHER.
 */
static TxaToken
txa_next_token(const char **text, char *word)
{
    const char *p = *text;
    int len = 0;

    for (;;)
    {
        if (scanner_isspace(*p))
            p++;
        else if (p[0] == '-' && p[1] == '-')
        {
            while (*p != '\0' && *p != '\n' && *p != '\r')
                p++;
        }
        else if (p[0] == '/' && p[1] == '*')
        {
            /* Comments nest, as in the core scanner. */
            int depth = 0;

            do
            {
                if (*p == '\0')
                    return TXA_TOKEN_OTHER;
                if (p[0] == '/' && p[1] == '*')
                {
                    depth++;
                    p += 2;
                }
                else if (p[0] == '*' && p[1] == '/')
                {
                    depth--;
                    p += 2;
                }
                else
                    p++;
            } while (depth > 0);
        }
        else
            break;
    }
    if (*p == '\0')
    {
        *text = p;
        return TXA_TOKEN_END;
    }
    if (*p == ',' || *p == ';')
    {
        *text = p + 1;
        return *p == ',' ? TXA_TOKEN_COMMA : TXA_TOKEN_SEMICOLON;
    }
    /* An identifier as scan.l delimits it; a keyword is all ASCII letters. */
    while ((*p >= 'A' && *p <= 'Z') || (*p >= 'a' && *p <= 'z'))
    {
        if (len == TXA_WORD_LEN)
            return TXA_TOKEN_OTHER;
        word[len++] = pg_ascii_tolower((unsigned char) *p++);
    }
    if (len == 0 || IS_HIGHBIT_SET(*p) || *p == '_' || *p == '$' ||
        (*p >= '0' && *p <= '9'))
        return TXA_TOKEN_OTHER;
    word[len] = '\0';
    *text = p;
    return TXA_TOKEN_WORD;
}

/* Whether the next token of *text is the word expected. */
static bool
txa_next_word(const char **text, char *word, const char *expected)
{
    return txa_next_token(text, word) == TXA_TOKEN_WORD && strcmp(word, expected) == 0;
}

/*
 * Whether a statement text holds exactly one BEGIN or START TRANSACTION, by
 * the TransactionStmt and TransactionStmtLegacy rules of the PostgreSQL 19.0
 * grammar: BEGIN [WORK | TRANSACTION] or START TRANSACTION, then transaction
 * modes separated by commas or blanks, with empty statements around it.  The
 * text of a saved plan need not parse as a statement on its own (PL/pgSQL
 * saves expressions and assignments), so this never calls the parser, which
 * could raise an error here.  Any text it does not recognise counts.  A
 * PL/pgSQL text that it takes for BEGIN does no harm: PL/pgSQL saves its plans
 * while a function runs, in a statement that the hooks have counted already.
 */
static bool
txa_begin_text(const char *source)
{
    const char *p = source;
    char word[TXA_WORD_LEN + 1];
    TxaToken token;
    bool mode = false;

    if (source == NULL)
        return false;
    while ((token = txa_next_token(&p, word)) == TXA_TOKEN_SEMICOLON)
        ;
    if (token != TXA_TOKEN_WORD)
        return false;
    if (strcmp(word, "begin") == 0)
    {
        token = txa_next_token(&p, word);
        if (token == TXA_TOKEN_WORD &&
            (strcmp(word, "work") == 0 || strcmp(word, "transaction") == 0))
            token = txa_next_token(&p, word);
    }
    else if (strcmp(word, "start") == 0)
    {
        if (!txa_next_word(&p, word, "transaction"))
            return false;
        token = txa_next_token(&p, word);
    }
    else
        return false;

    for (;;)
    {
        /* A comma only separates two modes. */
        if (token == TXA_TOKEN_COMMA)
        {
            if (!mode || txa_next_token(&p, word) != TXA_TOKEN_WORD)
                return false;
        }
        else if (token != TXA_TOKEN_WORD)
            break;
        if (strcmp(word, "isolation") == 0)
        {
            if (!txa_next_word(&p, word, "level") ||
                txa_next_token(&p, word) != TXA_TOKEN_WORD)
                return false;
            if (strcmp(word, "read") == 0)
            {
                if (txa_next_token(&p, word) != TXA_TOKEN_WORD ||
                    (strcmp(word, "committed") != 0 && strcmp(word, "uncommitted") != 0))
                    return false;
            }
            else if (strcmp(word, "repeatable") == 0)
            {
                if (!txa_next_word(&p, word, "read"))
                    return false;
            }
            else if (strcmp(word, "serializable") != 0)
                return false;
        }
        else if (strcmp(word, "read") == 0)
        {
            if (txa_next_token(&p, word) != TXA_TOKEN_WORD ||
                (strcmp(word, "only") != 0 && strcmp(word, "write") != 0))
                return false;
        }
        else if (strcmp(word, "not") == 0)
        {
            if (!txa_next_word(&p, word, "deferrable"))
                return false;
        }
        else if (strcmp(word, "deferrable") != 0)
            return false;
        mode = true;
        token = txa_next_token(&p, word);
    }
    while (token == TXA_TOKEN_SEMICOLON)
        token = txa_next_token(&p, word);
    return token == TXA_TOKEN_END;
}

/*
 * The unnamed statement is gone.  If no Bind proved its parameter types and
 * an explicit BEGIN came first, the transaction's arm is unproved, as it
 * would be had the statement stayed.  Before BEGIN, or after arm, a
 * statement that was never bound ran nothing.
 */
static void
txa_unnamed_dropped(void *arg)
{
    if (arg != unnamed_source)
        return;
    unnamed_source = NULL;
    if (unnamed_unproved)
    {
        unnamed_unproved = false;
        if (capture.explicit_begin && !capture.armed)
            capture.protocol_proved = false;
    }
}

/* Track a new CachedPlanSource of the unnamed statement until it is dropped. */
static void
txa_track_unnamed(MemoryContext source)
{
    MemoryContextCallback *callback;

    /* PostgreSQL drops the previous unnamed statement first. */
    if (unnamed_source != NULL)
        txa_unnamed_dropped(unnamed_source);
    callback = MemoryContextAlloc(source, sizeof(MemoryContextCallback));
    callback->func = txa_unnamed_dropped;
    callback->arg = source;
    MemoryContextRegisterResetCallback(source, callback);
    unnamed_source = source;
    unnamed_unproved = true;
}

/*
 * Account for the CachedPlanSources saved since the previous call.  A named
 * statement makes arm check the named statements again, and the unnamed one
 * is tracked.  A statement other than BEGIN that a Parse saves ahead of an
 * explicit BEGIN joins the transaction that BEGIN turns into a block, so it
 * counts as an effect before arm, like any statement there.
 */
static void
txa_new_plan_sources(void)
{
    MemoryContext context;

    for (context = CacheMemoryContext->firstchild; context != plan_source_mark;
         context = context->nextchild)
    {
        if (context == NULL)
        {
            /* The mark is always a child; a lost mark hides what was saved. */
            prepared_proved = false;
            txa_unobserved_parse();
            break;
        }
        if (strcmp(context->name, "CachedPlanSource") != 0)
            continue;
        if (txa_unnamed_plan_source(context))
            txa_track_unnamed(context);
        else
            prepared_proved = false;
        if (!capture.explicit_begin && IsTransactionState() &&
            !txa_begin_text(context->ident))
            txa_before_begin();
    }
    /* New children go first, so move the mark to the front again. */
    if (CacheMemoryContext->firstchild != plan_source_mark)
    {
        MemoryContextSetParent(plan_source_mark, NULL);
        MemoryContextSetParent(plan_source_mark, CacheMemoryContext);
    }
}

/* Whether a portal holds exactly one BEGIN or START TRANSACTION. */
static bool
txa_portal_begins(Portal portal)
{
    PlannedStmt *stmt;

    if (list_length(portal->stmts) != 1)
        return false;
    stmt = linitial_node(PlannedStmt, portal->stmts);
    return stmt->commandType == CMD_UTILITY && txa_begin_statement(stmt->utilityStmt);
}

/*
 * Whether a portal holds a planned statement that no hook has classified: the
 * executor of a PORTAL_ONE_SELECT portal started in PortalStart, ProcessUtility
 * classifies a utility statement when it runs, and an empty portal runs
 * nothing.  DECLARE, EXPLAIN, CREATE TABLE AS and CALL are utility statements
 * whose parse analysis transforms the statement they carry
 * (stmt_requires_parse_analysis), which can run code that no hook sees, and
 * their Bind need not be followed by an Execute; such a portal counts too.
 */
static bool
txa_portal_unclassified(Portal portal)
{
    ListCell *cell;

    if (portal->strategy == PORTAL_ONE_SELECT)
        return false;
    foreach(cell, portal->stmts)
    {
        PlannedStmt *stmt = lfirst_node(PlannedStmt, cell);

        if (stmt->commandType != CMD_UTILITY ||
            IsA(stmt->utilityStmt, DeclareCursorStmt) ||
            IsA(stmt->utilityStmt, ExplainStmt) ||
            IsA(stmt->utilityStmt, CreateTableAsStmt) ||
            IsA(stmt->utilityStmt, CallStmt))
            return true;
    }
    return false;
}

/*
 * A portal of the one application DML statement that an armed capture
 * checks when it runs.
 */
static bool
txa_portal_armed_dml(Portal portal)
{
    return capture.armed && capture.application_dml && list_length(portal->stmts) == 1 &&
           txa_dml_command(linitial_node(PlannedStmt, portal->stmts)->commandType);
}

/*
 * A Bind of the unnamed statement with proved parameter types proves the
 * statement: its parameter types never change.  Such a portal names no
 * prepared statement, holds a cached plan and a copy of the statement's text,
 * and has a parameter list without fetch hooks, if any.
 */
static void
txa_unnamed_bound(Portal portal)
{
    ParamListInfo params = portal->portalParams;

    if (unnamed_unproved && portal->status != PORTAL_FAILED &&
        portal->prepStmtName == NULL && portal->cplan != NULL &&
        portal->sourceText != NULL && unnamed_source->ident != NULL &&
        strcmp(portal->sourceText, unnamed_source->ident) == 0 &&
        (params == NULL ||
         (params->paramFetch == NULL && params->paramCompile == NULL &&
          txa_dml_parameter_types(params))))
        unnamed_unproved = false;
}

/*
 * Classify a portal that a message created and left behind; before BEGIN and
 * in a block this is how a Bind without an Execute is counted.  A portal that
 * DECLARE or SPI created belongs to a statement that a hook classified
 * already, and classifying it again changes nothing.
 */
static void
txa_classify_portal(Portal portal)
{
    ParamListInfo params = portal->portalParams;

    if (portal->status == PORTAL_FAILED)
        return;

    /*
     * A Bind has run the input function of every parameter type, which does
     * not report itself; outside the proved types that is code of unknown
     * effect, a statement of its own.  A parameter list with fetch hooks did
     * not come from a Bind.
     */
    if (params != NULL && params->paramFetch == NULL && params->paramCompile == NULL &&
        !txa_dml_parameter_types(params))
        txa_other_statement();
    else
        txa_unnamed_bound(portal);
    if (!txa_portal_begins(portal))
        txa_before_begin();
    if ((IsTransactionBlock() || result.pending) && !capture.writing &&
        txa_portal_unclassified(portal) && !txa_portal_armed_dml(portal))
        txa_other_statement();
}

/* The portal that owns a "PortalContext" child of TopPortalContext, or NULL. */
static Portal
txa_context_portal(MemoryContext context)
{
    Portal portal;

    if (context->ident == NULL)
        return NULL;
    portal = GetPortalByName(strcmp(context->ident, "<unnamed>") == 0 ? "" : context->ident);
    if (PortalIsValid(portal) && portal->portalContext == context)
        return portal;
    /* A portal can be named "<unnamed>" too. */
    portal = GetPortalByName(context->ident);
    if (PortalIsValid(portal) && portal->portalContext == context)
        return portal;
    return NULL;
}

/*
 * Classify the portals created since the previous call, or with classify
 * false only skip them, and move the mark to the front.  A portal that cannot
 * be found, a lost mark and a missing TopPortalContext count as a statement
 * that could not be classified.  PostgreSQL 19.0 deletes children of
 * TopPortalContext only with their portal and never resets it, so the mark
 * lives as long as the backend; a reset callback still clears portal_mark
 * if it is deleted.
 */
static void
txa_new_portals(bool classify)
{
    MemoryContext context;
    bool found = false;

    if (top_portal_context == NULL || portal_mark == NULL)
    {
        txa_other_statement();
        return;
    }
    for (context = top_portal_context->firstchild; context != NULL;
         context = context->nextchild)
    {
        if (context == portal_mark)
        {
            found = true;
            if (!portal_scan_all)
                break;
        }
        else if (strcmp(context->name, "PortalContext") == 0)
        {
            Portal portal = txa_context_portal(context);

            if (!classify)
            {
                /*
                 * In a failed block exec_bind_message binds only a COMMIT,
                 * PREPARE TRANSACTION, ROLLBACK or ROLLBACK TO, and only
                 * without parameters, so such a Bind can only prove the
                 * unnamed statement.
                 */
                if (portal != NULL && IsAbortedTransactionBlockState())
                    txa_unnamed_bound(portal);
            }
            else if (portal == NULL)
                txa_other_statement();
            else
                txa_classify_portal(portal);
        }
    }
    portal_scan_all = false;
    /* A mark that is no child cannot be moved; every message then counts. */
    if (!found)
        txa_other_statement();
    else if (top_portal_context->firstchild != portal_mark)
    {
        MemoryContextSetParent(portal_mark, NULL);
        MemoryContextSetParent(portal_mark, top_portal_context);
    }
}

static void
txa_portal_mark_deleted(void *arg)
{
    portal_mark = NULL;
}

/*
 * Writes the outcome that take returns for a result, a token or UNAVAILABLE
 * and the reason, into buf, which holds size bytes, and returns its length,
 * or -1 if it does not fit.  take and publication both call this, and
 * publication runs at the end of a message, after the client may have
 * received the CommandComplete of COMMIT, so it allocates nothing and raises
 * no error.
 */
static int
txa_format_outcome(const TxaResult *taken, char *buf, size_t size)
{
    int length;

    /* txa_request_id admits no colon, so the first three of a value split it. */
    Assert(strchr(taken->request.id, ':') == NULL);
    if (taken->reason != TXA_REASON_NONE)
        length = snprintf(buf, size, "UNAVAILABLE:%s", txa_reason_name(taken->reason));
    else if (taken->token_v2)
        return txa_format_exact_v2(buf, size,
                                   taken->system_identifier, taken->database_oid,
                                   taken->timeline, U64FromFullTransactionId(taken->full_xid),
                                   taken->commit_start, taken->commit_end,
                                   taken->commit_time, taken->ancestry,
                                   taken->request.id);
    else
        length = snprintf(buf, size,
                          "TXA1:v1:exact:" UINT64_FORMAT ":%u:%u:" UINT64_FORMAT ":%X/%X:%s",
                          taken->system_identifier, taken->database_oid, taken->timeline,
                          U64FromFullTransactionId(taken->full_xid),
                          LSN_FORMAT_ARGS(taken->commit_end), taken->request.id);
    if (length < 0 || (size_t) length >= size)
        return -1;
    return length;
}

/* Whether pg_txanchor.commit_token exists and holds a value. */
static inline bool
txa_commit_token_held(void)
{
    return commit_token != NULL && commit_token[0] != '\0';
}

/*
 * Sets pg_txanchor.commit_token to value, visible to the given user and
 * session user only, or to no identity if the value is empty or the set
 * fails.  Every set uses the same source: a lower one would leave a published
 * value in place, and a higher one would change only the reset value of every
 * later set.  PGC_S_OVERRIDE also keeps the value out of the GUC stack, so a
 * rollback leaves it.  The end of a message passes WARNING and holds
 * interrupts, since there nothing may raise an error and a WARNING checks for
 * interrupts.
 */
static void
txa_set_commit_token(const char *value, Oid user, Oid session, int elevel)
{
    Assert(elevel >= ERROR || InterruptHoldoffCount > 0);
    published_user = InvalidOid;
    published_session = InvalidOid;
    if (set_config_with_handle("pg_txanchor.commit_token", commit_token_handle, value,
                               PGC_INTERNAL, PGC_S_OVERRIDE, BOOTSTRAP_SUPERUSERID,
                               GUC_ACTION_SET, true, elevel, false) > 0 &&
        value[0] != '\0')
    {
        published_user = user;
        published_session = session;
    }
}

/*
 * Publishes the outcome of a transaction armed with report at the end of the
 * message that ended it; PostgresMain reports the parameter to the client
 * with the ReadyForQuery that follows.  The outcome is consumed in any case.
 * If the user or the session user is no longer the one that armed, the value
 * is empty, so that no other identity sees the outcome and the client finds
 * no token.  The value is formatted on the stack; only the copy that
 * set_config makes can fail, with a WARNING, and then the client finds the
 * previous value, whose sequence number is not its own.
 */
static void
txa_publish(void)
{
    TxaResult published = result;
    char value[TXA_REPORT_MAX + 1];

    HOLD_INTERRUPTS();
    txa_clear_result();
    if (GetOuterUserId() != published.request.user_oid ||
        GetSessionUserId() != published.request.session_user_oid)
        value[0] = '\0';
    else
    {
        int prefix = snprintf(value, sizeof(value), "R1:" UINT64_FORMAT ":%s:",
                              published.request.seq, published.request.id);

        /* Give the outcome the room that take gives it. */
        Assert(prefix > 0 && sizeof(value) - prefix >= TXA_TOKEN_V2_MAX + 1);
        if (txa_format_outcome(&published, value + prefix, TXA_TOKEN_V2_MAX + 1) < 0)
            strlcpy(value + prefix, "UNAVAILABLE:COMMIT_LINKAGE_UNPROVED", TXA_TOKEN_V2_MAX + 1);
    }
    txa_set_commit_token(value, published.request.user_oid,
                         published.request.session_user_oid, WARNING);
    RESUME_INTERRUPTS();
}

static void
txa_watch_next_message(void)
{
    MemoryContext watch = AllocSetContextCreate(MessageContext,
                                                "pg_txanchor message watch",
                                                ALLOCSET_SMALL_SIZES);

    MemoryContextRegisterResetCallback(watch, &message_child_callback);
    message_watch_live = true;
}

/* Runs after a message, once MessageContext's children are gone. */
static void
txa_message_end(void *arg)
{
    message_watch_live = false;
    txa_new_plan_sources();
    /* Nothing in an aborted block runs before it ends. */
    txa_new_portals(!IsAbortedTransactionBlockState());
    /* Without a Sync the next message joins this transaction. */
    if (IsTransactionState())
        capture.open_after_message = true;
    message_folded = false;
    /* The accounting above may have discarded the outcome: publish after it. */
    if (result.pending && result.request.report)
        txa_publish();
    /* What is left waits for take: see txa_result_survives(). */
    if (result.pending && !IsTransactionOrTransactionBlock())
    {
        result.message_ended = true;
        result.statement_start = GetCurrentStatementStartTimestamp();
    }

    /*
     * A change of identity that a function made and that outlasts the message
     * reaches no hook, so empty a value whose identity is no longer the
     * current one.  That includes a value whose identity a failed set left
     * invalid.
     */
    if (txa_commit_token_held() &&
        (GetOuterUserId() != published_user || GetSessionUserId() != published_session))
    {
        HOLD_INTERRUPTS();
        txa_set_commit_token("", InvalidOid, InvalidOid, WARNING);
        RESUME_INTERRUPTS();
    }
    txa_watch_next_message();
}

static void
txa_message_child_deleted(void *arg)
{
    MemoryContextRegisterResetCallback(MessageContext, &message_end_callback);
}

/*
 * Every hook calls this: in a regular backend it makes sure the message watch
 * is running.
 */
static void
txa_observe_message(void)
{
    MemoryContext context;

    if (message_watch_live || !AmRegularBackendProcess() ||
        MessageContext == NULL || CacheMemoryContext == NULL)
        return;

    if (!message_watch_started)
    {
        /*
         * A preloaded library has run its hooks since the backend started, so
         * a CachedPlanSource that already exists came from a Parse before the
         * watch started, or from work before the first message.  A lazy load
         * is covered by unproved_parse_since_simple's initial value. Likewise
         * a portal that exists now came from a Bind no hook saw, or from the
         * current message; the first message end classifies them all.
         */
        if (preloaded)
        {
            for (context = CacheMemoryContext->firstchild; context != NULL;
                 context = context->nextchild)
            {
                if (strcmp(context->name, "CachedPlanSource") == 0)
                    unproved_parse_since_simple = true;
            }
        }
        plan_source_mark = AllocSetContextCreate(CacheMemoryContext,
                                                 "pg_txanchor plan source mark",
                                                 ALLOCSET_SMALL_SIZES);
        for (context = TopMemoryContext->firstchild; context != NULL;
             context = context->nextchild)
        {
            if (strcmp(context->name, "TopPortalContext") == 0)
                top_portal_context = context;
        }
        /* Without it every message counts as a statement. */
        if (top_portal_context != NULL)
        {
            portal_mark = AllocSetContextCreate(top_portal_context,
                                                "pg_txanchor portal mark",
                                                ALLOCSET_SMALL_SIZES);
            portal_mark_callback.func = txa_portal_mark_deleted;
            MemoryContextRegisterResetCallback(portal_mark, &portal_mark_callback);
        }
        portal_scan_all = true;
        message_child_callback.func = txa_message_child_deleted;
        message_end_callback.func = txa_message_end;
        message_watch_started = true;
    }
    else
    {
        /* The watch stopped (an error in txa_message_end); messages went unchecked. */
        txa_unobserved_parse();
        capture.open_after_message = true;
        txa_new_plan_sources();
        txa_other_statement();
        txa_new_portals(false);
    }
    txa_watch_next_message();
}

/*
 * Parse and Bind can invoke user-defined type I/O or domain checks without
 * entering the statement's executor.  Once armed for application DML, observe
 * the entry of every user-defined function, those included.
 */
static bool
txa_needs_fmgr(Oid function)
{
    return (previous_needs_fmgr && previous_needs_fmgr(function)) ||
           (capture.armed && capture.application_dml &&
            function >= FirstNormalObjectId);
}

static void
txa_fmgr(FmgrHookEventType event, FmgrInfo *function, Datum *arg)
{
    if (previous_fmgr)
        previous_fmgr(event, function, arg);
    if (event == FHET_START && capture.armed && capture.application_dml &&
        function->fn_oid >= FirstNormalObjectId &&
        function->fn_oid != executing_function)
        txa_other_statement();
}

/*
 * A FunctionCall message, the fastpath interface behind libpq's PQfn and its
 * large-object functions, calls one function outside any statement: no
 * parser, executor or utility hook runs, and fmgr_info() resolves a built-in
 * function before it consults needs_fmgr_hook.  PostgreSQL 19.0's
 * HandleFunctionRequest reports the call as OAT_FUNCTION_EXECUTE before it
 * makes it.  Expressions, aggregates, CALL and the foreign-key fast path
 * report their functions the same way, but the message of a statement sets
 * debug_query_string before parse analysis, planning or execution, and the
 * function that handles the message clears it at its end, as PostgresMain
 * does in error recovery.  It does not set it for a FunctionCall.  So in a
 * regular backend an execution without debug_query_string counts as a
 * statement of its own.  The other executions without it, a deferred check
 * at the Sync that commits an implicit transaction and a login event
 * trigger, cannot run in an armed transaction, and the transaction callback
 * clears what they mark.
 *
 * Within the message of a statement, functions are reported while a Bind
 * reads its parameters (a domain's CHECK), while the planner folds constants
 * (evaluate_expr reaches ExecInitFunc) and while a portal starts or runs.
 * PostgreSQL 19.0 sets ActivePortal only in PortalStart, PortalRun,
 * PortalRunFetch and PersistHoldablePortal, and restores it when they return
 * or fail.  A portal that starts or runs executes a statement that
 * ExecutorStart or ProcessUtility has classified, so the functions it reports
 * need nothing more.  Any other
 * function runs before the next statement of the message is classified, and
 * ExecutorStart classifies a statement by its plan, in which a folded call is
 * a constant.  So such a function marks the message as folded until
 * ExecutorStart has classified the next statement, the message ends or the
 * transaction ends: an API call classified while the mark is set is not a
 * controlled call, since a function computed one of its arguments.  A
 * function that the D5 expression check admits (txa_dml_function_allowed)
 * keeps the folded constants of application DML exact; any other function
 * counts as a statement of its own, whatever ran earlier in the message.  An
 * executor that starts while the planner folds a constant, in the body of
 * the function that it evaluates, clears the mark, but that function has
 * counted already: the D5 check admits no function that starts an executor.
 * The Bind itself is classified when its message ends (txa_new_portals).
 */
static void
txa_object_access(ObjectAccessType access, Oid class_id, Oid object_id,
                  int sub_id, void *arg)
{
    if (previous_object_access)
        previous_object_access(access, class_id, object_id, sub_id, arg);
    if (access != OAT_FUNCTION_EXECUTE || !AmRegularBackendProcess())
        return;
    if (debug_query_string != NULL && message_watch_live)
    {
        if (ActivePortal != NULL)
            return;
        message_folded = true;
        if (txa_dml_function_allowed(object_id))
            return;
    }
    txa_observe_message();
    txa_other_statement();
}

static TxaCall
txa_plan_call(PlannedStmt *stmt)
{
    Plan *plan = stmt->planTree;

    if (stmt->commandType != CMD_SELECT || stmt->hasModifyingCTE ||
        !IsA(plan, Result) || plan->lefttree != NULL || plan->righttree != NULL ||
        plan->qual != NIL || plan->initPlan != NIL || stmt->subplans != NIL ||
        ((Result *) plan)->resconstantqual != NULL)
        return TXA_CALL_OTHER;
    return txa_target_call(plan->targetlist);
}

/*
 * Whether a raw statement is one SELECT of one function call whose arguments
 * are untyped string literals or parameters, by position.  Parse analysis of
 * such a call runs no code for a literal but the input function of text; a
 * parameter's input function runs at Bind, and txa_call_source checks the
 * parameter types.
 */
static bool
txa_plain_call(Node *node)
{
    SelectStmt *select;
    ResTarget *target;
    FuncCall *call;
    ListCell *cell;

    if (!IsA(node, SelectStmt))
        return false;
    select = (SelectStmt *) node;
    if (select->op != SETOP_NONE || select->distinctClause != NIL ||
        select->intoClause != NULL || select->fromClause != NIL ||
        select->whereClause != NULL || select->groupClause != NIL ||
        select->havingClause != NULL || select->windowClause != NIL ||
        select->valuesLists != NIL || select->sortClause != NIL ||
        select->limitOffset != NULL || select->limitCount != NULL ||
        select->lockingClause != NIL || select->withClause != NULL ||
        list_length(select->targetList) != 1)
        return false;
    target = linitial_node(ResTarget, select->targetList);
    if (target->indirection != NIL || !IsA(target->val, FuncCall))
        return false;
    call = (FuncCall *) target->val;
    if (call->agg_order != NIL || call->agg_filter != NULL || call->over != NULL ||
        call->agg_within_group || call->agg_star || call->agg_distinct ||
        call->func_variadic)
        return false;
    foreach(cell, call->args)
    {
        Node *arg = lfirst(cell);

        if (IsA(arg, A_Const) && IsA(&((A_Const *) arg)->val, String))
            continue;
        if (!IsA(arg, ParamRef))
            return false;
    }
    return true;
}

/*
 * The plan of an API call shows only the constants that parse analysis and
 * planning left of its arguments.  On the way they can run code for an
 * argument that no hook of this extension sees: the input or typmod function
 * of a typed literal, a SQL function that the planner inlines, a planner
 * support function, the comparison behind GREATEST or a subscripting handler.
 * Of the functions that run while the planner works, only one that it
 * evaluates reports itself (txa_object_access).  So a call qualifies only
 * when its own text leaves parse analysis nothing to run but the input
 * function of text (txa_plain_call), when its parameters are of type text,
 * and when its plan names no function but the call's that is not built in.
 * Inlining records the function that it removes, so a SQL function inlined
 * around the call does not qualify; a support function of the call itself
 * can replace the call and records nothing, which lab/README.md lists with
 * the other C code that only a superuser can install.
 *
 * Only a statement of the active portal qualifies.  PostgreSQL parsed its
 * text as a whole statement, so the text parses again without an error,
 * which need not hold for a statement that a function runs through SPI:
 * PL/pgSQL parses an expression in a mode of its own.  Such a statement
 * counts here.  A cursor that a function opens is a portal of its own, whose
 * text PL/pgSQL parsed as a whole statement; a call in it is judged by that
 * text, and the statement that ran the function has counted already.  No
 * setting changes what the lexer reads from a text, but backslash_quote
 * decides whether a backslash before a quote in an escape string raises an
 * error, so a text that holds one does not qualify: parsing it again here
 * could raise that error after the client's own parse succeeded.  The last
 * few texts that qualified are kept, so the prepared calls of a client are
 * not parsed again.
 */
static bool
txa_call_source(QueryDesc *desc)
{
    PlannedStmt *stmt = desc->plannedstmt;
    ParamListInfo params = desc->params;
    FuncExpr *call;
    uint32 hash;
    ListCell *cell;
    const char *call_text;
    size_t length;
    List *raw;
    bool plain;
    MemoryContext old_context;

    if (ActivePortal == NULL || desc->sourceText == NULL ||
        desc->sourceText != ActivePortal->sourceText ||
        !list_member_ptr(ActivePortal->stmts, stmt) || stmt->stmt_location < 0 ||
        (size_t) stmt->stmt_location > strlen(desc->sourceText))
        return false;

    /*
     * A parameter of another type reaches the call through a coercion, which
     * a custom plan folds into a constant and a generic plan keeps, so the
     * same call would qualify or count by the plan cache's choice.  Only
     * parameters of type text qualify.  A parameter list with fetch hooks
     * does not show the types of its parameters.
     */
    if (params != NULL)
    {
        if (params->paramFetch != NULL || params->paramCompile != NULL)
            return false;
        for (int i = 0; i < params->numParams; i++)
        {
            if (params->params[i].ptype != TEXTOID)
                return false;
        }
    }

    call = castNode(FuncExpr,
                    linitial_node(TargetEntry, stmt->planTree->targetlist)->expr);
    hash = GetSysCacheHashValue1(PROCOID, ObjectIdGetDatum(call->funcid));
    foreach(cell, stmt->invalItems)
    {
        PlanInvalItem *item = lfirst_node(PlanInvalItem, cell);

        if (item->cacheId == PROCOID && item->hashValue != hash)
            return false;
    }

    call_text = desc->sourceText + stmt->stmt_location;
    if (stmt->stmt_len > 0)
        length = strnlen(call_text, stmt->stmt_len);
    else
        length = strlen(call_text);
    for (size_t i = 1; i < length; i++)
    {
        if (call_text[i] == '\'' && call_text[i - 1] == '\\')
            return false;
    }
    if (length == 0)
        return false;
    for (int i = 0; i < TXA_CALL_TEXTS; i++)
    {
        if (call_texts[i].length == length &&
            memcmp(call_texts[i].text, call_text, length) == 0)
            return true;
    }

    if (call_text_context == NULL)
        call_text_context = AllocSetContextCreate(TopMemoryContext,
                                                  "TXAnchor call text",
                                                  ALLOCSET_SMALL_SIZES);
    old_context = MemoryContextSwitchTo(call_text_context);
    raw = raw_parser(pnstrdup(call_text, length), RAW_PARSE_DEFAULT);
    plain = list_length(raw) == 1 && txa_plain_call(linitial_node(RawStmt, raw)->stmt);
    MemoryContextSwitchTo(old_context);
    MemoryContextReset(call_text_context);
    if (plain && length <= sizeof(call_texts[0].text))
    {
        TxaCallText *entry = &call_texts[call_text_next];

        memcpy(entry->text, call_text, length);
        entry->length = length;
        call_text_next = (call_text_next + 1) % TXA_CALL_TEXTS;
    }
    return plain;
}

static TxaDmlState *
txa_tracked_dml(QueryDesc *desc)
{
    if (capture.dml != NULL && capture.dml->query == desc)
        return capture.dml;
    return NULL;
}

/*
 * The portal context owns the tracking state and its peers. An ERROR can
 * discard that context before the normal ExecutorFinish path runs.
 */
static void
txa_forget_dml(void *arg)
{
    if (capture.dml == arg)
    {
        capture.dml = NULL;
        capture.dml_incomplete = true;
    }
}

static void
txa_executor_start(QueryDesc *desc, int eflags)
{
    PlannedStmt *stmt = desc->plannedstmt;
    TxaDmlState *state;

    txa_observe_message();
    txa_before_begin();
    txa_note_simple_protocol();
    if (capture.writing)
    {
        if (!capture.internal_insert_seen && stmt->commandType == CMD_INSERT &&
            !stmt->hasModifyingCTE && IsA(stmt->planTree, ModifyTable) &&
            list_length(((ModifyTable *) stmt->planTree)->resultRelations) == 1 &&
            rt_fetch(((ModifyTable *) stmt->planTree)->nominalRelation,
                     stmt->rtable)->relid == capture.relation_oid)
            capture.internal_insert_seen = true;
        else
            txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
    }
    else if (capture.armed && capture.application_dml && capture.dml == NULL &&
             txa_dml_command(stmt->commandType))
    {
        List *peers = NIL;

        txa_observe_between_writes();
        if (capture.reason == TXA_REASON_NONE &&
            !(eflags & (EXEC_FLAG_EXPLAIN_ONLY | EXEC_FLAG_SKIP_TRIGGERS)) &&
            txa_dml_plan(desc, &peers) && XactLastRecEnd == capture.observed_end)
        {
            /* Track from before ExecutorStart, including any nested effects. */
            state = palloc0_object(TxaDmlState);
            state->query = desc;
            state->start = XactLastRecEnd;
            state->foreign_key_peers = peers;
            state->cleanup.func = txa_forget_dml;
            state->cleanup.arg = state;
            MemoryContextRegisterResetCallback(CurrentMemoryContext, &state->cleanup);
            capture.dml = state;
        }
        else
        {
            list_free(peers);
            txa_other_statement();
        }
    }
    else if ((IsTransactionBlock() || result.pending) &&
             !(txa_ri_active() && txa_ri_plan(stmt, capture.dml->foreign_key_peers)) &&
             !(txa_call_allowed(message_folded ? TXA_CALL_OTHER : txa_plan_call(stmt)) &&
               txa_call_source(desc)))
        txa_other_statement();

    if (previous_executor_start)
        previous_executor_start(desc, eflags);
    else
        standard_ExecutorStart(desc, eflags);
    /* Functions that executor startup reports belong to this statement. */
    message_folded = false;

    state = txa_tracked_dml(desc);
    if (state != NULL &&
        (!txa_dml_open_indexes(desc) || XactLastRecEnd != state->start))
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
}

static void
txa_executor_run(QueryDesc *desc, ScanDirection direction, uint64 count)
{
    TxaDmlState *state = txa_tracked_dml(desc);
    TxaCall saved_call = executing_call;
    Oid saved_function = executing_function;
    TxaCall call = executing_call;
    Oid function = InvalidOid;

    txa_observe_message();
    txa_before_begin();
    if (state != NULL)
    {
        if (state->ran || !ScanDirectionIsForward(direction) || count != 0 ||
            XactLastRecEnd != state->start)
            txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        state->ran = true;
    }
    else
    {
        txa_observe_between_writes();
        /* A portal can be started by Bind before an application arms. */
        if (capture.armed && capture.application_dml && !capture.writing &&
            !(txa_ri_active() &&
              txa_ri_plan(desc->plannedstmt, capture.dml->foreign_key_peers)) &&
            !txa_call_allowed(txa_plan_call(desc->plannedstmt)))
            txa_other_statement();
    }

    if (capture.writing || saved_call != TXA_CALL_OTHER || !ScanDirectionIsForward(direction))
        call = TXA_CALL_OTHER;
    else if (capture.explicit_begin || result.pending)
        call = txa_plan_call(desc->plannedstmt);
    if (call != TXA_CALL_OTHER)
    {
        TargetEntry *entry = linitial_node(TargetEntry,
                                            desc->plannedstmt->planTree->targetlist);

        function = castNode(FuncExpr, entry->expr)->funcid;
    }

    /* Without a change there is nothing to restore after an error. */
    if (call == saved_call && function == saved_function)
    {
        if (previous_executor_run)
            previous_executor_run(desc, direction, count);
        else
            standard_ExecutorRun(desc, direction, count);
        return;
    }
    executing_call = call;
    executing_function = function;
    PG_TRY();
    {
        if (previous_executor_run)
            previous_executor_run(desc, direction, count);
        else
            standard_ExecutorRun(desc, direction, count);
    }
    PG_FINALLY();
    {
        executing_call = saved_call;
        executing_function = saved_function;
    }
    PG_END_TRY();
}

static bool
txa_record_write(XLogRecPtr before)
{
    FullTransactionId top = GetTopFullTransactionIdIfAny();

    if (!FullTransactionIdIsValid(top) || XactLastRecEnd <= before ||
        (FullTransactionIdIsValid(capture.full_xid) &&
         !FullTransactionIdEquals(capture.full_xid, top)))
    {
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        return false;
    }
    capture.full_xid = top;
    capture.write_end = capture.observed_end = XactLastRecEnd;
    return true;
}

static void
txa_executor_finish(QueryDesc *desc)
{
    TxaDmlState *state = txa_tracked_dml(desc);

    txa_observe_message();
    txa_before_begin();
    if (state == NULL)
    {
        if (previous_executor_finish)
            previous_executor_finish(desc);
        else
            standard_ExecutorFinish(desc);
        return;
    }
    state->finishing = true;

    PG_TRY();
    {
        if (previous_executor_finish)
            previous_executor_finish(desc);
        else
            standard_ExecutorFinish(desc);
    }
    PG_FINALLY();
    {
        if (capture.dml == state)
            state->finishing = false;
    }
    PG_END_TRY();

    if (capture.dml == state)
    {
        if (capture.reason == TXA_REASON_NONE)
        {
            if (!state->ran || desc->estate->es_total_processed == 0)
            {
                if (XactLastRecEnd != state->start)
                    txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
            }
            else
                txa_record_write(state->start);
        }
        capture.dml = NULL;
        list_free(state->foreign_key_peers);
    }
}

static bool
txa_utility_allowed(Node *utility)
{
    if (IsA(utility, TransactionStmt))
    {
        TransactionStmt *txn = (TransactionStmt *) utility;

        switch (txn->kind)
        {
            case TRANS_STMT_COMMIT:
            case TRANS_STMT_ROLLBACK:
                return !txn->chain;
            case TRANS_STMT_SAVEPOINT:
            case TRANS_STMT_RELEASE:
            case TRANS_STMT_ROLLBACK_TO:
            case TRANS_STMT_PREPARE:
                return true;
            default:
                return false;
        }
    }
    if (IsA(utility, VariableSetStmt))
    {
        VariableSetStmt *set = (VariableSetStmt *) utility;

        return set->name != NULL && strcmp(set->name, "synchronous_commit") == 0;
    }
    if (IsA(utility, VariableShowStmt))
        return strcmp(((VariableShowStmt *) utility)->name, "synchronous_commit") == 0;
    return false;
}

/*
 * Whether a utility statement empties pg_txanchor.commit_token: DISCARD ALL
 * and RESET ALL, which reset the session, and every SET, SET LOCAL and RESET
 * of role or session_authorization, which SET ROLE and SET SESSION
 * AUTHORIZATION are too.  A quoted name keeps its case, and the GUC code finds
 * the parameter regardless, so the names compare without regard to case.
 */
static bool
txa_clearing_statement(Node *node)
{
    if (IsA(node, DiscardStmt))
        return ((DiscardStmt *) node)->target == DISCARD_ALL;
    if (IsA(node, VariableSetStmt))
    {
        VariableSetStmt *set = (VariableSetStmt *) node;

        return set->kind == VAR_RESET_ALL ||
               (set->name != NULL &&
                (pg_strcasecmp(set->name, "role") == 0 ||
                 pg_strcasecmp(set->name, "session_authorization") == 0));
    }
    return false;
}

static void
txa_process_utility(PlannedStmt *stmt, const char *query_string,
                    bool read_only_tree, ProcessUtilityContext context,
                    ParamListInfo params, QueryEnvironment *query_env,
                    DestReceiver *dest, QueryCompletion *qc)
{
    Node *node = stmt->utilityStmt;
    bool begin = txa_begin_statement(node);
    bool block_before = IsTransactionBlock();

    txa_observe_message();
    if (!begin)
        txa_before_begin();
    txa_note_simple_protocol();
    txa_observe_between_writes();
    if (capture.armed && capture.application_dml &&
        (capture.dml != NULL || !txa_dml_single_statement(query_string)))
        txa_other_statement();
    if (result.pending || capture.writing ||
        (IsTransactionBlock() && (!begin || capture.explicit_begin) &&
         !txa_utility_allowed(node)))
        txa_other_statement();

    /*
     * Empty the value before the statement runs, at any level, so that it
     * stays empty even if the statement then fails or its transaction rolls
     * back.  ResetAllOptions skips PGC_INTERNAL parameters, so RESET ALL and
     * DISCARD ALL would leave it.
     */
    if (txa_commit_token_held() && txa_clearing_statement(node))
        txa_set_commit_token("", InvalidOid, InvalidOid, ERROR);

    if (previous_process_utility)
        previous_process_utility(stmt, query_string, read_only_tree, context,
                                 params, query_env, dest, qc);
    else
        standard_ProcessUtility(stmt, query_string, read_only_tree, context,
                                params, query_env, dest, qc);

    /*
     * A procedure or DO block that commits continues in a new transaction,
     * where a cached simple expression reaches no hook, so count the
     * statement again in the transaction it ends in.
     */
    if (!begin)
        txa_before_begin();

    if (begin && !capture.explicit_begin && context == PROCESS_UTILITY_TOPLEVEL &&
        IsTransactionBlock() && GetCurrentTransactionNestLevel() == 1)
    {
        bool simple = txa_simple_protocol_portal();

        capture.explicit_begin = true;

        /*
         * A simple-protocol BEGIN follows the drop of the unnamed statement;
         * it is recognised by the same test that clears the condition.  An
         * extended-protocol BEGIN qualifies only when the watch has missed no
         * Parse since the last simple-protocol statement; arm checks the
         * unnamed statement and the named ones.  BEGIN must be the only
         * statement of its text: a Parse holds one statement, and
         * exec_simple_query opens an implicit block before each statement of
         * a longer string, so a simple-protocol BEGIN outside a block is
         * alone; inside one (a longer string, or pipelined messages before
         * it) its text is parsed again.  arm checks the named prepared
         * statements.
         */
        capture.protocol_proved = ActivePortal != NULL &&
                                  (simple || !unproved_parse_since_simple) &&
                                  (!simple || !block_before ||
                                   txa_dml_single_statement(query_string));

        /*
         * A simple-protocol BEGIN has also dropped the unnamed statement, so
         * a Bind of it earlier in this transaction, which runs input
         * functions without reaching a hook, left no trace.  That BEGIN
         * therefore qualifies only if its own message started the
         * transaction: no earlier message ended with the transaction open,
         * and the transaction started with this statement.  The second test
         * covers the first messages of a backend that loaded the library at
         * start (shared, session or local preload), which arrive before any
         * hook has started the message watch.
         */
        if (txa_simple_protocol_portal() &&
            (capture.open_after_message ||
             GetCurrentTransactionStartTimestamp() != GetCurrentStatementStartTimestamp()))
            capture.prearm_effect_seen = true;
    }
}

static void
txa_precommit(void)
{
    TimeLineID timeline;
    if (!capture.armed || capture.reason != TXA_REASON_NONE)
        return;
    if (XLogRecPtrIsInvalid(capture.write_end))
    {
        txa_invalidate(TXA_REASON_NO_SUPPORTED_WRITE);
        return;
    }
    if (capture.dml != NULL || capture.dml_incomplete ||
        XactLastRecEnd != capture.write_end ||
        (MyXactFlags & XACT_FLAGS_ACCESSEDTEMPNAMESPACE))
    {
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        return;
    }
    if (!FullTransactionIdEquals(GetTopFullTransactionIdIfAny(), capture.full_xid))
    {
        txa_invalidate(TXA_REASON_COMMIT_LINKAGE);
        return;
    }
    if (RecoveryInProgress() || !enableFsync || wal_level < WAL_LEVEL_REPLICA ||
        synchronous_commit <= SYNCHRONOUS_COMMIT_OFF)
    {
        txa_invalidate(TXA_REASON_DURABILITY);
        return;
    }

    capture.prior_commit_end = XactLastCommitEnd;
    timeline = GetWALInsertionTimeLine();
    if (capture.token_v2 && timeline != capture.timeline)
    {
        txa_invalidate(TXA_REASON_HISTORY);
        return;
    }
    capture.timeline = timeline;
    capture.precommit_valid = true;
}

/* Called after RecordTransactionCommit(), while the top-level XID is valid. */
static void
txa_commit_result(void)
{
    TimeLineID flush_tli;
    XLogRecPtr flush;

    if (result.reason != TXA_REASON_NONE)
        return;
    if (!capture.precommit_valid ||
        !FullTransactionIdEquals(GetTopFullTransactionIdIfAny(), capture.full_xid) ||
        XactLastCommitEnd <= capture.write_end ||
        XactLastCommitEnd == capture.prior_commit_end ||
        XLogRecPtrIsValid(XactLastRecEnd))
    {
        result.reason = TXA_REASON_COMMIT_LINKAGE;
        return;
    }

    flush = GetFlushRecPtr(&flush_tli);
    if (!enableFsync || wal_level < WAL_LEVEL_REPLICA ||
        synchronous_commit <= SYNCHRONOUS_COMMIT_OFF ||
        flush_tli != capture.timeline || flush < XactLastCommitEnd)
    {
        result.reason = TXA_REASON_DURABILITY;
        return;
    }
    if (capture.token_v2)
    {
        /*
         * The pinned server has inserted the top-level COMMIT, saved its
         * end and cleared XactLastRecEnd before invoking this callback.
         * The WAL-bearing commit initialized its stop timestamp already.
         */
        XLogRecPtr start = ProcLastRecPtr;
        TimestampTz time = GetCurrentTransactionStopTimestamp();

        if (start < capture.write_end || start < capture.branch_start ||
            start >= XactLastCommitEnd || !IS_VALID_TIMESTAMP(time))
        {
            result.reason = TXA_REASON_COMMIT_LINKAGE;
            return;
        }
        result.token_v2 = true;
        result.commit_start = start;
        result.commit_time = time;
        memcpy(result.ancestry, capture.ancestry, sizeof(result.ancestry));
    }
    result.system_identifier = GetSystemIdentifier();
    result.database_oid = MyDatabaseId;
    result.full_xid = capture.full_xid;
    result.timeline = capture.timeline;
    result.commit_end = XactLastCommitEnd;
}

/*
 * Between two messages of the client, a backend runs transactions of its own
 * that no hook sees: it accepts invalidation messages when the queue asks it
 * to catch up, and it reads the notification queue for a listening session,
 * also just before ReadyForQuery.  Their end must not discard an outcome that
 * take has yet to return.
 *
 * In PostgreSQL 19.0, every message that can start a transaction sets
 * statement_timestamp() first, a transaction starts at the statement
 * timestamp unless a procedure starts it, and the backend starts
 * transactions of its own only while none is open.  txa_message_end()
 * records the statement timestamp at the end of every message that leaves no
 * transaction open, also of one that failed before it started a transaction,
 * so a transaction of the backend's own starts at the recorded timestamp.  A
 * transaction that a message of the client starts ends the outcome when it
 * ends, even one that no hook sees, such as an empty query's.  If it ends
 * within that message, the end of the message is not recorded yet; if a
 * later message ends it, the message that started it left it open, as BEGIN,
 * COMMIT AND CHAIN and an extended-protocol message before Sync do, and was
 * not recorded either.  Either way it started at the statement timestamp of a
 * later message than the recorded one, which differs unless the clock
 * returned the same microsecond for both.  take would then still return the
 * armed transaction's outcome.
 */
static bool
txa_result_survives(XactEvent event)
{
    return event == XACT_EVENT_COMMIT && !capture.armed && result.message_ended &&
           GetCurrentTransactionStartTimestamp() == result.statement_start;
}

static void
txa_xact_callback(XactEvent event, void *arg)
{
    if (event == XACT_EVENT_PRE_COMMIT)
        txa_precommit();
    else if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT ||
             event == XACT_EVENT_PREPARE)
    {
        /*
         * The outcome of the transaction is decided, so nothing here may
         * allocate or raise an error.  Checked builds hold a critical section
         * to make either fail loudly.
         */
#ifdef USE_ASSERT_CHECKING
        START_CRIT_SECTION();
#endif
        /* Deferred triggers report their functions while COMMIT runs. */
        message_folded = false;
        if (!txa_result_survives(event))
            txa_clear_result();
        if (capture.armed)
        {
            result.pending = true;
            result.request = capture.request;
            if (event == XACT_EVENT_ABORT)
                result.reason = TXA_REASON_ABORTED;
            else if (event == XACT_EVENT_PREPARE)
                result.reason = TXA_REASON_TWO_PHASE;
            else
            {
                result.reason = capture.reason;
                txa_commit_result();
            }
        }
        memset(&capture, 0, sizeof(capture));
        lifecycle_ready = true;
#ifdef USE_ASSERT_CHECKING
        END_CRIT_SECTION();
#endif
    }
}

static void
txa_subxact_callback(SubXactEvent event, SubTransactionId my_subid,
                     SubTransactionId parent_subid, void *arg)
{
    if (event == SUBXACT_EVENT_ABORT_SUB)
    {
        /*
         * The message of a failed Bind ends in an aborted subtransaction,
         * where its portal is not classified, and a rollback hides what ran
         * in the subtransaction.  Before arm it counts as an effect.
         */
        if (!capture.armed)
            capture.prearm_effect_seen = true;
        txa_invalidate(TXA_REASON_SUBXACT_ABORT);
        capture.dml = NULL;
    }
}

/*
 * Show hook of pg_txanchor.commit_token, used by SHOW, current_setting() and
 * the ParameterStatus message alike.  It tests for an empty value first, so
 * the report of the initial value under shared_preload_libraries calls no
 * function that needs an established session.  It allocates nothing and
 * raises no error.
 */
static const char *
txa_show_commit_token(void)
{
    if (commit_token == NULL || commit_token[0] == '\0')
        return "";
    if (GetUserId() != published_user || GetSessionUserId() != published_session)
        return "";
    return commit_token;
}

void
_PG_init(void)
{
    const char *server_version;

    /*
     * On another release, load without hooks or callbacks, so that the server starts and
     * every arm call refuses.
     */
    if (!txa_dml_server_qualified(&server_version))
    {
        ereport(WARNING,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("TXAnchor capture is disabled on this PostgreSQL release"),
                 errdetail("This TXAnchor build is qualified for PostgreSQL %s, server_version_num %s; "
                           "the server reports server_version_num %s.",
                           PG_VERSION, CppAsString2(PG_VERSION_NUM),
                           server_version ? server_version : "(none)"),
                 errhint("Arm calls return UNSUPPORTED:SERVER_VERSION_UNQUALIFIED until a build "
                         "qualified for this release is installed.")));
        return;
    }
    server_qualified = true;

    /*
     * Only the extension sets the parameter, at the end of a message and in
     * ProcessUtility, so it is internal, like in_hot_standby, and SET, ALTER
     * SYSTEM, the configuration file and connection options cannot change it.
     * It is reported to the client, which reads the outcome there.
     */
    DefineCustomStringVariable("pg_txanchor.commit_token",
                               "Outcome of the last transaction armed with report delivery.",
                               NULL,
                               &commit_token,
                               "",
                               PGC_INTERNAL,
                               GUC_REPORT | GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL |
                               GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE,
                               NULL, NULL, txa_show_commit_token);
    MarkGUCPrefixReserved("pg_txanchor");
    commit_token_handle = get_config_handle("pg_txanchor.commit_token");

    /* A backend that loaded us mid-transaction must finish that transaction. */
    lifecycle_ready = !IsTransactionState();
    /* The watch missed the Parses before a lazy load; a preload checks them. */
    preloaded = process_shared_preload_libraries_in_progress;
    unproved_parse_since_simple = !preloaded;
    txa_note_simple_protocol();
    /* A lazy load inside a backend watches messages from now on. */
    txa_observe_message();

    previous_needs_fmgr = needs_fmgr_hook;
    needs_fmgr_hook = txa_needs_fmgr;
    previous_fmgr = fmgr_hook;
    fmgr_hook = txa_fmgr;
    previous_executor_start = ExecutorStart_hook;
    ExecutorStart_hook = txa_executor_start;
    previous_executor_run = ExecutorRun_hook;
    ExecutorRun_hook = txa_executor_run;
    previous_executor_finish = ExecutorFinish_hook;
    ExecutorFinish_hook = txa_executor_finish;
    previous_process_utility = ProcessUtility_hook;
    ProcessUtility_hook = txa_process_utility;
    previous_object_access = object_access_hook;
    object_access_hook = txa_object_access;
    RegisterXactCallback(txa_xact_callback, NULL);
    RegisterSubXactCallback(txa_subxact_callback, NULL);
    CacheRegisterSyscacheCallback(PROCOID, txa_known_calls_callback, (Datum) 0);
}

Datum
pg_txanchor_probe_version(PG_FUNCTION_ARGS)
{
    PG_RETURN_TEXT_P(cstring_to_text("pg_txanchor/0.4.0 pg19-exact-capture-probe"));
}

/*
 * Whether this backend has the random value of its incarnation, drawing it if
 * it has none yet.  A failed draw is not remembered, so a later call tries
 * again.
 */
static bool
txa_incarnation_random(void)
{
    uint8 drawn[TXA_INCARNATION_RANDOM_BYTES];

    if (incarnation_random_drawn)
        return true;
#ifdef USE_INJECTION_POINTS
    /* A test shows the answer of a backend whose random source fails. */
    if (IS_INJECTION_POINT_ATTACHED("pg-txanchor-incarnation-random"))
        return false;
#endif
    if (!pg_strong_random(drawn, sizeof(drawn)))
        return false;
    memcpy(incarnation_random, drawn, sizeof(incarnation_random));
    incarnation_random_drawn = true;
    return true;
}

/*
 * The version of pg_txanchor that this database has installed, or NULL.  The
 * value goes into a document that is ASCII and bounded, so a catalogue value
 * that is not a short string of version characters is left out, and so is the
 * version of a database in which the extension is not installed.
 */
static char *
txa_installed_version(void)
{
    HeapTuple tuple;
    char *version;
    size_t length;

    tuple = SearchSysCache1(EXTENSIONNAME, CStringGetDatum("pg_txanchor"));
    if (!HeapTupleIsValid(tuple))
        return NULL;
    version = TextDatumGetCString(SysCacheGetAttrNotNull(EXTENSIONNAME, tuple,
                                                         Anum_pg_extension_extversion));
    ReleaseSysCache(tuple);
    length = strlen(version);
    if (length == 0 || length > TXA_VERSION_MAX ||
        strspn(version, "0123456789abcdefghijklmnopqrstuvwxyz"
               "ABCDEFGHIJKLMNOPQRSTUVWXYZ._-") != length)
        return NULL;
    return version;
}

/*
 * negotiate() of version 0.7.0: the contract identifier that this version
 * offers with its effective state, the capability words, the accepted arming
 * modes, the backend incarnation and diagnostics, as one JSON document.
 *
 * The result is a text value, so a later version adds members without a
 * change of the result type.  A later version that changes the identifiers,
 * words, modes or members binds the SQL function to a symbol of its own, and
 * the library keeps this one: the objects of 0.7.0 under a newer library
 * report only what they have themselves.
 *
 * The state is data and never an error.  When more than one condition holds,
 * the one that concerns the most cycles is reported.  LATE_LOAD is not a
 * state: this call can be the statement that loads the library, and the
 * condition ends with that statement's transaction.  The role of the node and
 * the durability settings are not read either; arm, validate and commit
 * decide them.  Every refusal of arm stays where it is.
 *
 * The incarnation is null exactly when the random value could not be drawn.
 * The state is then BACKEND_INCARNATION_UNAVAILABLE, or
 * SERVER_VERSION_UNQUALIFIED on a release that the library is not qualified
 * for, because that state is reported first.
 *
 * The function only reads capture state.  It is not a call that capture
 * recognises: in an armed transaction, or between COMMIT and take, the
 * statement that calls it counts as any other statement (txa_other_statement).
 *
 * unproved_parse_since_simple is cleared while the portal of a top-level
 * statement of the simple protocol is the active one: by txa_executor_start
 * and txa_process_utility, and by _PG_init when the library loads at such a
 * moment.  A plain statement of that protocol, such as SELECT
 * txanchor.negotiate(), runs the function in that portal after one of the
 * three, so it is never answered PROTOCOL_UNPROVED.  The reason can answer a
 * call in a statement of the extended protocol or in a FunctionCall message.
 * It can also answer a call that loads the library in a portal of its own
 * inside a statement of the simple protocol, as EXECUTE of a prepared
 * statement does: _PG_init then leaves the value that a load on demand starts
 * with, and no hook of that statement ran before the load.
 */
Datum
pg_txanchor_negotiate_0_7(PG_FUNCTION_ARGS)
{
    StringInfoData doc;
    const char *state;
    char *version;
    bool incarnation;
    bool report;

    /*
     * A parallel worker has a PID, a start time and module state of its own.
     * The function is declared PARALLEL RESTRICTED; a wrapper with another
     * label must not make a worker draw a value or answer for the backend
     * that the client talks to.
     */
    if (IsParallelWorker())
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_TRANSACTION_STATE),
                 errmsg("cannot execute %s in a parallel worker", "txanchor.negotiate()")));

    incarnation = txa_incarnation_random();
    if (!server_qualified)
        state = "SERVER_VERSION_UNQUALIFIED";
    else if (!incarnation)
        state = "BACKEND_INCARNATION_UNAVAILABLE";
    else if (unproved_parse_since_simple)
        state = "PROTOCOL_UNPROVED";
    else
        state = "ready";

    initStringInfo(&doc);
    appendStringInfo(&doc, "{\"contracts\": {\"txa-physical/1\": {\"state\": \"%s\"}}, ", state);

    /*
     * The word says that this backend can publish the value: the parameter
     * exists, and the backend is a regular one, the only kind in which
     * txa_observe_message starts the message watch.  Neither changes in the
     * life of the backend, so the word holds for a result that a client
     * keeps.  arm asks txa_report_ready(), which also needs the watch to run
     * at that moment; in a regular backend a hook has started it before a
     * function called in a message runs.
     */
    report = AmRegularBackendProcess() && commit_token_handle != NULL;
    appendStringInfo(&doc, "\"capabilities\": [%s], ",
                     report ? "\"token-report\"" : "");
    appendStringInfoString(&doc, "\"arming_modes\": [\"explicit\"], ");
    if (incarnation)
    {
        appendStringInfo(&doc,
                         "\"incarnation\": {\"system_identifier\": \"" UINT64_FORMAT "\", "
                         "\"database_oid\": %u, \"backend_pid\": %d, "
                         "\"backend_start_us\": " INT64_FORMAT ", \"random\": \"",
                         GetSystemIdentifier(), MyDatabaseId, MyProcPid, MyStartTimestamp);
        for (int i = 0; i < TXA_INCARNATION_RANDOM_BYTES; i++)
            appendStringInfo(&doc, "%02x", incarnation_random[i]);
        appendStringInfoString(&doc, "\"}, ");
    }
    else
        appendStringInfoString(&doc, "\"incarnation\": null, ");
    appendStringInfoString(&doc, "\"diagnostics\": {");
    version = txa_installed_version();
    if (version != NULL)
        appendStringInfo(&doc, "\"extension_version\": \"%s\", ", version);
    appendStringInfoString(&doc, "\"library_version\": \"" TXA_LIBRARY_VERSION "\", "
                           "\"library_server_version_num\": " CppAsString2(PG_VERSION_NUM) "}}");
    Assert(doc.len <= TXA_NEGOTIATE_MAX);
    PG_RETURN_TEXT_P(cstring_to_text_with_len(doc.data, doc.len));
}

/*
 * Whether the end of the message that ends a transaction armed now would
 * publish its outcome: only while the message watch runs, which
 * txa_observe_message starts in a regular backend only, and only where the
 * parameter exists.
 */
static bool
txa_report_ready(void)
{
    return message_watch_live && commit_token_handle != NULL;
}

/*
 * arm(text, text) checks the request ID, then the delivery, then everything
 * that arm(text) checks before HISTORY_UNKNOWN, then whether the outcome can
 * be delivered, and draws the start of the sequence numbers on its first use.
 * All of that comes before arm writes to the capture state, so a refused
 * report arm leaves nothing behind and takes no sequence number.
 */
static Datum
txa_arm(FunctionCallInfo fcinfo, bool application_dml, bool token_v2, bool report)
{
    char *id = txa_request_id(PG_GETARG_DATUM(0));
    Oid extension_oid;
    uint64 seq = 0;

    if (report && strcmp(text_to_cstring(PG_GETARG_TEXT_PP(1)), "report") != 0)
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:TOKEN_DELIVERY"));
    if (!server_qualified)
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:SERVER_VERSION_UNQUALIFIED"));
    if (!lifecycle_ready)
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:LATE_LOAD"));
    if (!capture.explicit_begin || !IsTransactionBlock() ||
        GetCurrentTransactionNestLevel() != 1)
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:EXPLICIT_TOP_LEVEL_TRANSACTION_REQUIRED"));
    if (executing_call != TXA_CALL_ARM)
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:CONTROLLED_CALL_REQUIRED"));
    if (RecoveryInProgress())
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:WRITER_REQUIRED"));
    if (capture.armed)
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:ALREADY_ARMED"));
    if (application_dml && (!capture.protocol_proved || unnamed_unproved ||
                            ActivePortal == NULL ||
                            !txa_dml_single_statement(ActivePortal->sourceText) ||
                            !txa_prepared_statements_proved()))
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:PROTOCOL_UNPROVED"));
    /* Catalog lookups can prune a page without assigning an XID. */
    if (capture.prearm_effect_seen ||
        FullTransactionIdIsValid(GetTopFullTransactionIdIfAny()) ||
        (MyXactFlags & XACT_FLAGS_ACCESSEDTEMPNAMESPACE))
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS"));

    extension_oid = get_extension_oid("pg_txanchor", false);
    if (application_dml && XLogRecPtrIsValid(XactLastRecEnd))
        PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:ARM_MUST_PRECEDE_EFFECTS"));
    if (report)
    {
        if (!txa_report_ready())
            PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:TOKEN_DELIVERY"));

        /*
         * Drawn here, not in _PG_init: under shared_preload_libraries every
         * backend would inherit the postmaster's start.  Below 2^52 every
         * number is exact in a double, for a client that converts it anyway.
         */
        if (report_seq_started)
            seq = report_seq + 1;
        else if (pg_strong_random(&seq, sizeof(seq)))
            seq >>= 12;
        else
            PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:TOKEN_DELIVERY"));
    }

    capture.request.extension_oid = extension_oid;
    if (token_v2)
    {
        capture.timeline = GetWALInsertionTimeLine();
        if (!txa_history_digest(capture.timeline, capture.ancestry, &capture.branch_start))
            PG_RETURN_TEXT_P(cstring_to_text("UNSUPPORTED:HISTORY_UNKNOWN"));
    }
    capture.request.user_oid = GetOuterUserId();
    capture.request.session_user_oid = GetSessionUserId();
    strlcpy(capture.request.id, id, sizeof(capture.request.id));
    capture.observed_end = XactLastRecEnd;
    capture.application_dml = application_dml;
    capture.token_v2 = token_v2;
    if (!report)
    {
        capture.armed = true;
        PG_RETURN_TEXT_P(cstring_to_text("ARMED"));
    }

    /* The number is used once, even if the reply below fails. */
    capture.request.report = true;
    capture.request.seq = seq;
    report_seq = seq;
    report_seq_started = true;
    capture.armed = true;
    PG_RETURN_TEXT_P(cstring_to_text(psprintf("ARMED:" UINT64_FORMAT, seq)));
}

Datum
pg_txanchor_arm(PG_FUNCTION_ARGS)
{
    return txa_arm(fcinfo, false, false, false);
}

Datum
pg_txanchor_arm_dml(PG_FUNCTION_ARGS)
{
    return txa_arm(fcinfo, true, false, false);
}

Datum
pg_txanchor_arm_v2(PG_FUNCTION_ARGS)
{
    return txa_arm(fcinfo, true, true, false);
}

Datum
pg_txanchor_arm_report(PG_FUNCTION_ARGS)
{
    return txa_arm(fcinfo, true, true, true);
}

Datum
pg_txanchor_capture_write(PG_FUNCTION_ARGS)
{
    char *request_id = txa_request_id(PG_GETARG_DATUM(0));
    Oid namespace_oid;
    Relation relation;
    Oid argtypes[5] = {TEXTOID, TEXTOID, TEXTOID, TIMESTAMPTZOID, XID8OID};
    Datum values[5];
    XLogRecPtr before;
    int spi_result;

    if (!capture.armed || strcmp(capture.request.id, request_id) != 0 ||
        capture.request.user_oid != GetOuterUserId())
    {
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:REQUEST_MISMATCH"));
    }
    if (capture.reason != TXA_REASON_NONE)
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:TRANSACTION_INELIGIBLE"));
    txa_observe_between_writes();
    if (executing_call != TXA_CALL_WRITE || capture.receipt_written ||
        capture.dml != NULL || capture.reason != TXA_REASON_NONE)
    {
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:CONTROLLED_CALL_REQUIRED"));
    }

    (void) txa_request_id(PG_GETARG_DATUM(1));
    if (toast_raw_datum_size(PG_GETARG_DATUM(2)) > VARHDRSZ + TXA_PAYLOAD_MAX)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid TXAnchor payload size")));

    namespace_oid = get_namespace_oid("txanchor", false);
    capture.relation_oid = get_relname_relid("capture_receipts", namespace_oid);
    if (!OidIsValid(capture.relation_oid))
        ereport(ERROR,
                (errcode(ERRCODE_UNDEFINED_TABLE),
                 errmsg("TXAnchor capture table is missing")));

    relation = table_open(capture.relation_oid, RowExclusiveLock);
    if (get_extension_oid("pg_txanchor", true) != capture.request.extension_oid ||
        !txa_capture_relation_is_exact(relation, capture.request.extension_oid))
    {
        table_close(relation, NoLock);
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:CAPTURE_TABLE_INELIGIBLE"));
    }
    table_close(relation, NoLock);

    txa_observe_between_writes();
    if (capture.reason != TXA_REASON_NONE)
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:TRANSACTION_INELIGIBLE"));
    values[0] = PG_GETARG_DATUM(0);
    values[1] = PG_GETARG_DATUM(1);
    values[2] = PG_GETARG_DATUM(2);
    values[3] = TimestampTzGetDatum(GetCurrentTimestamp());
    values[4] = UInt64GetDatum(U64FromFullTransactionId(GetTopFullTransactionId()));
    before = XactLastRecEnd;

    capture.writing = true;
    PG_TRY();
    {
        if (SPI_connect() != SPI_OK_CONNECT)
            elog(ERROR, "SPI_connect failed");
        spi_result = SPI_execute_with_args(
            "INSERT INTO txanchor.capture_receipts(request_id, op_id, payload, committed_at, full_xid) "
            "VALUES ($1, $2, $3, $4, $5)",
            5, argtypes, values, NULL, false, 0);
        if (spi_result != SPI_OK_INSERT || SPI_processed != 1)
            elog(ERROR, "TXAnchor controlled write did not insert one row");
        if (SPI_finish() != SPI_OK_FINISH)
            elog(ERROR, "SPI_finish failed");
    }
    PG_FINALLY();
    {
        capture.writing = false;
    }
    PG_END_TRY();

    if (!capture.internal_insert_seen || capture.reason != TXA_REASON_NONE ||
        !txa_record_write(before))
    {
        txa_invalidate(TXA_REASON_UNSUPPORTED_EFFECT);
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:TRANSACTION_INELIGIBLE"));
    }
    capture.receipt_written = true;
    PG_RETURN_TEXT_P(cstring_to_text("CAPTURED"));
}

Datum
pg_txanchor_take_commit_token(PG_FUNCTION_ARGS)
{
    char *id = txa_request_id(PG_GETARG_DATUM(0));
    TxaResult taken = result;
    char outcome[TXA_TOKEN_V2_MAX + 1];
    int length;

    txa_clear_result();
    if (!taken.pending)
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:NO_TOKEN"));
    if (executing_call != TXA_CALL_TAKE || IsTransactionBlock())
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:CONTROLLED_CALL_REQUIRED"));
    if (strcmp(taken.request.id, id) != 0 || taken.request.user_oid != GetOuterUserId() ||
        taken.request.extension_oid != get_extension_oid("pg_txanchor", true))
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:REQUEST_MISMATCH"));
    length = txa_format_outcome(&taken, outcome, sizeof(outcome));
    if (length < 0)
        PG_RETURN_TEXT_P(cstring_to_text("UNAVAILABLE:COMMIT_LINKAGE_UNPROVED"));
    PG_RETURN_TEXT_P(cstring_to_text_with_len(outcome, length));
}
