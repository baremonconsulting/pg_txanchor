#include "postgres.h"

#if PG_VERSION_NUM != 190000
#error "TXAnchor requires PostgreSQL 19.0 for parameter proof"
#endif

#include "access/genam.h"
#include "access/relation.h"
#include "access/transam.h"
#include "catalog/catalog.h"
#include "catalog/namespace.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_constraint.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_trigger.h"
#include "catalog/pg_type_d.h"
#include "commands/trigger.h"
#include "executor/executor.h"
#include "funcapi.h"
#include "nodes/nodeFuncs.h"
#include "nodes/readfuncs.h"
#include "parser/parse_param.h"
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/tuplestore.h"

#include "txa_dml.h"

static ParseParamRefHook core_fixed_paramref;
static ParseParamRefHook core_variable_paramref;
static CoerceParamHook core_variable_coerce;

/*
 * Whether the server reports the server_version_num of the release this build is for.
 * Capture relies on internals of that release: VarParamState and the node shapes that the
 * D5 checks read, the memory contexts of a message and of a saved plan, where a
 * transaction takes its start time and when a function call reaches object_access_hook.
 * The read functions rely on the order in which recovery publishes replay positions. Each
 * of them is reviewed again for a new minor release. On another release _PG_init()
 * installs no hook and arm(), validate() and history() refuse.
 */
bool
txa_dml_server_qualified(const char **server_version)
{
    *server_version = GetConfigOption("server_version_num", true, false);
    return *server_version != NULL && strcmp(*server_version, CppAsString2(PG_VERSION_NUM)) == 0;
}

/* Call only after txa_dml_server_qualified() returned true. */
void
txa_dml_init(void)
{
    ParseState *pstate;
    Oid *types = NULL;
    int count = 0;

    /* The setup functions expose the identities of the core static callbacks. */
    pstate = make_parsestate(NULL);
    setup_parse_fixed_parameters(pstate, NULL, 0);
    core_fixed_paramref = pstate->p_paramref_hook;
    pfree(pstate->p_ref_hook_state);
    setup_parse_variable_parameters(pstate, &types, &count);
    core_variable_paramref = pstate->p_paramref_hook;
    core_variable_coerce = pstate->p_coerce_param_hook;
    pfree(pstate->p_ref_hook_state);
    free_parsestate(pstate);
}

bool
txa_dml_command(CmdType command)
{
    return command == CMD_INSERT || command == CMD_UPDATE || command == CMD_DELETE;
}

/* Only these core types can supply values or I/O to an admitted statement. */
static bool
txa_type(Oid type)
{
    switch (type)
    {
        case BOOLOID:
        case INT2OID:
        case INT4OID:
        case INT8OID:
        case FLOAT4OID:
        case FLOAT8OID:
        case NUMERICOID:
        case TEXTOID:
        case VARCHAROID:
        case BPCHAROID:
        case BYTEAOID:
        case UUIDOID:
        case JSONOID:
        case JSONBOID:
        case DATEOID:
        case TIMEOID:
        case TIMESTAMPOID:
        case TIMESTAMPTZOID:
        case INTERVALOID:
        case NAMEOID:
        case OIDOID:
        case TIDOID:
        case XIDOID:
        case XID8OID:
            return true;
    }
    return false;
}

static bool
txa_declared_types(const Oid *types, int count)
{
    if (count < 0 || (Size) count > MaxAllocSize / sizeof(Oid) ||
        (count > 0 && types == NULL))
        return false;
    for (int i = 0; i < count; i++)
    {
        if (!txa_type(types[i]))
            return false;
    }
    return true;
}

/*
 * The PG19.0 wire Parse path installs VarParamState in parse_param.c.
 * Read it only on the client's original source during core variable-param
 * analysis. The fixed-param path reuses already checked declarations.
 */
bool
txa_dml_parse_parameters(ParseState *pstate)
{
    struct
    {
        Oid **types;
        int *count;
    } declared;

    if (pstate->parentParseState != NULL || pstate->p_pre_columnref_hook != NULL ||
        pstate->p_post_columnref_hook != NULL)
        return false;
    if (pstate->p_paramref_hook == NULL && pstate->p_coerce_param_hook == NULL)
        return pstate->p_ref_hook_state == NULL;
    if (pstate->p_paramref_hook == core_fixed_paramref &&
        pstate->p_coerce_param_hook == NULL)
        return pstate->p_ref_hook_state != NULL;
    if (pstate->p_paramref_hook != core_variable_paramref ||
        pstate->p_coerce_param_hook != core_variable_coerce ||
        pstate->p_sourcetext == NULL || pstate->p_sourcetext != debug_query_string ||
        pstate->p_ref_hook_state == NULL)
        return false;

    memcpy(&declared, pstate->p_ref_hook_state, sizeof(declared));
    if (declared.types == NULL || declared.count == NULL)
        return false;
    return txa_declared_types(*declared.types, *declared.count);
}

static bool
txa_prepared_parameter_array(const ArrayType *types)
{
    Size size = ARR_SIZE(types);
    Size header_size = ARR_OVERHEAD_NONULLS(1);
    Size data_size;
    int count;

    if (size < sizeof(ArrayType) || ARR_ELEMTYPE(types) != REGTYPEOID ||
        ARR_HASNULL(types))
        return false;
    if (ARR_NDIM(types) == 0)
        return size == sizeof(ArrayType);
    if (ARR_NDIM(types) != 1 || size < header_size || ARR_LBOUND(types)[0] != 1)
        return false;

    count = ARR_DIMS(types)[0];
    data_size = size - header_size;
    if (count <= 0 || data_size % sizeof(Oid) != 0 ||
        (Size) count != data_size / sizeof(Oid))
        return false;
    return txa_declared_types((const Oid *) ARR_DATA_PTR(types), count);
}

/*
 * A simple BEGIN drops PostgreSQL's unnamed statement; an extended BEGIN
 * relies on pg_txanchor.c's unproved_parse_since_simple for it.  A client can
 * still bind a named statement without executing it, so check existing
 * declarations, including unused parameters, before any application effects
 * can qualify.
 */
bool
txa_dml_prepared_parameters(void)
{
    LOCAL_FCINFO(call, 0);
    FmgrInfo info;
    ReturnSetInfo result = {0};
    TupleTableSlot *slot;
    Form_pg_attribute attr;
    bool valid = false;

    result.type = T_ReturnSetInfo;
    result.econtext = CreateStandaloneExprContext();
    result.allowedModes = SFRM_Materialize;
    fmgr_info(F_PG_PREPARED_STATEMENT, &info);
    InitFunctionCallInfoData(*call, &info, 0, InvalidOid, NULL, (Node *) &result);
    (void) FunctionCallInvoke(call);
    if (call->isnull || result.returnMode != SFRM_Materialize ||
        result.setResult == NULL || result.setDesc == NULL || result.setDesc->natts < 4)
        goto cleanup;
    attr = TupleDescAttr(result.setDesc, 3);
    if (attr->attisdropped || attr->atttypid != REGTYPEARRAYOID ||
        strcmp(NameStr(attr->attname), "parameter_types") != 0)
        goto cleanup;

    slot = MakeSingleTupleTableSlot(result.setDesc, &TTSOpsMinimalTuple);
    valid = true;
    while (valid && tuplestore_gettupleslot(result.setResult, true, false, slot))
    {
        bool isnull;
        Datum datum = slot_getattr(slot, 4, &isnull);

        if (isnull)
            valid = false;
        else
        {
            ArrayType *types = DatumGetArrayTypeP(datum);

            valid = txa_prepared_parameter_array(types);
            if ((Pointer) types != DatumGetPointer(datum))
                pfree(types);
        }
        ExecClearTuple(slot);
    }
    ExecDropSingleTupleTableSlot(slot);
cleanup:
    if (result.setResult != NULL)
        tuplestore_end(result.setResult);
    if (result.setDesc != NULL)
        FreeTupleDesc(result.setDesc);
    FreeExprContext(result.econtext, true);
    return valid;
}

/*
 * Check identities before planner evaluation and again on the executed plan.
 * Volatility markings alone cannot certify effects or type support.
 */
static bool
txa_function(Oid function)
{
#define TXA_COMPARISONS(prefix) \
        case F_##prefix##EQ: case F_##prefix##NE: \
        case F_##prefix##LT: case F_##prefix##LE: \
        case F_##prefix##GT: case F_##prefix##GE:
#define TXA_INT_ARITHMETIC(prefix) \
        case F_##prefix##UP: case F_##prefix##UM: \
        case F_##prefix##PL: case F_##prefix##MI: \
        case F_##prefix##MUL: case F_##prefix##DIV: case F_##prefix##MOD:
    switch (function)
    {
        TXA_COMPARISONS(BOOL)
        TXA_COMPARISONS(INT2)
        TXA_COMPARISONS(INT4)
        TXA_COMPARISONS(INT8)
        TXA_COMPARISONS(INT24)
        TXA_COMPARISONS(INT42)
        TXA_COMPARISONS(INT28)
        TXA_COMPARISONS(INT82)
        TXA_COMPARISONS(INT48)
        TXA_COMPARISONS(INT84)
        TXA_COMPARISONS(BPCHAR)
        TXA_COMPARISONS(BYTEA)
        TXA_COMPARISONS(NUMERIC_)
        TXA_COMPARISONS(UUID_)
        TXA_INT_ARITHMETIC(INT2)
        TXA_INT_ARITHMETIC(INT4)
        TXA_INT_ARITHMETIC(INT8)
        case F_INT2_INT4:
        case F_INT2_INT8:
        case F_INT4_INT2:
        case F_INT4_INT8:
        case F_INT8_INT2:
        case F_INT8_INT4:
        case F_NUMERIC_ADD:
        case F_NUMERIC_SUB:
        case F_NUMERIC_MUL:
        case F_NUMERIC_DIV:
        case F_TEXTEQ:
        case F_TEXTNE:
        case F_TEXT_LT:
        case F_TEXT_LE:
        case F_TEXT_GT:
        case F_TEXT_GE:
        case F_TEXTCAT:
        case F_TEXTLEN:
        case F_CHAR_LENGTH_TEXT:
        case F_LOWER_TEXT:
        case F_UPPER_TEXT:
        case F_REPEAT:
        case F_MD5_TEXT:
        case F_MD5_BYTEA:
        case F_OIDEQ:
        case F_TIDEQ:
        case F_NOW:
        case F_CLOCK_TIMESTAMP:
        case F_PG_CURRENT_XACT_ID_IF_ASSIGNED:
            return true;
    }
#undef TXA_COMPARISONS
#undef TXA_INT_ARITHMETIC
    return false;
}

/*
 * The input and output functions of the proved types.  The planner folds an
 * I/O coercion between them, which the D5 expression check admits, by calling
 * both.
 */
static bool
txa_io_function(Oid function)
{
    switch (function)
    {
        case F_BOOLIN:
        case F_BOOLOUT:
        case F_INT2IN:
        case F_INT2OUT:
        case F_INT4IN:
        case F_INT4OUT:
        case F_INT8IN:
        case F_INT8OUT:
        case F_FLOAT4IN:
        case F_FLOAT4OUT:
        case F_FLOAT8IN:
        case F_FLOAT8OUT:
        case F_NUMERIC_IN:
        case F_NUMERIC_OUT:
        case F_TEXTIN:
        case F_TEXTOUT:
        case F_VARCHARIN:
        case F_VARCHAROUT:
        case F_BPCHARIN:
        case F_BPCHAROUT:
        case F_BYTEAIN:
        case F_BYTEAOUT:
        case F_UUID_IN:
        case F_UUID_OUT:
        case F_JSON_IN:
        case F_JSON_OUT:
        case F_JSONB_IN:
        case F_JSONB_OUT:
        case F_DATE_IN:
        case F_DATE_OUT:
        case F_TIME_IN:
        case F_TIME_OUT:
        case F_TIMESTAMP_IN:
        case F_TIMESTAMP_OUT:
        case F_TIMESTAMPTZ_IN:
        case F_TIMESTAMPTZ_OUT:
        case F_INTERVAL_IN:
        case F_INTERVAL_OUT:
        case F_NAMEIN:
        case F_NAMEOUT:
        case F_OIDIN:
        case F_OIDOUT:
        case F_TIDIN:
        case F_TIDOUT:
        case F_XIDIN:
        case F_XIDOUT:
        case F_XID8IN:
        case F_XID8OUT:
            return true;
    }
    return false;
}

/*
 * Whether the D5 expression check admits a call of this function, or the
 * planner calls it to fold an expression that the check admits.
 */
bool
txa_dml_function_allowed(Oid function)
{
    return txa_function(function) || txa_io_function(function);
}

static bool
txa_operator(Oid operator)
{
    return OidIsValid(operator) && operator < FirstUnpinnedObjectId &&
           txa_function(get_opcode(operator));
}

/* Return true to stop the walk at the first unproved node. */
static bool
txa_unproved_expression(Node *node, void *unused)
{
    if (node == NULL)
        return false;

    switch (nodeTag(node))
    {
        case T_List:
        case T_TargetEntry:
        case T_CaseWhen:
            break;
        case T_Param:
            return ((Param *) node)->paramkind != PARAM_EXTERN ||
                   !txa_type(exprType(node));
        case T_Const:
        case T_Var:
        case T_SetToDefault:
        case T_RelabelType:
        case T_CoerceViaIO:
        case T_CollateExpr:
        case T_BoolExpr:
        case T_NullTest:
        case T_BooleanTest:
        case T_CaseExpr:
        case T_CaseTestExpr:
        case T_CoalesceExpr:
        case T_SQLValueFunction:
            if (!txa_type(exprType(node)))
                return true;
            break;
        case T_FuncExpr:
        {
            FuncExpr *call = (FuncExpr *) node;

            if (call->funcretset || !txa_function(call->funcid) ||
                !txa_type(call->funcresulttype))
                return true;
            break;
        }
        case T_OpExpr:
        case T_DistinctExpr:
        case T_NullIfExpr:
        {
            OpExpr *op = (OpExpr *) node;

            if (op->opretset || !txa_operator(op->opno) ||
                (OidIsValid(op->opfuncid) && op->opfuncid != get_opcode(op->opno)) ||
                !txa_type(op->opresulttype))
                return true;
            break;
        }
        default:
            return true;
    }
    return expression_tree_walker(node, txa_unproved_expression, unused);
}

static bool
txa_expression(Node *node)
{
    return !txa_unproved_expression(node, NULL);
}

static RawStmt *
txa_raw_statement(const char *source)
{
    List *raw;

    if (source == NULL)
        return NULL;
    raw = raw_parser(source, RAW_PARSE_DEFAULT);
    return list_length(raw) == 1 ? linitial_node(RawStmt, raw) : NULL;
}

bool
txa_dml_single_statement(const char *source)
{
    return txa_raw_statement(source) != NULL;
}

/* Recover the named target even when execution uses a previously cached plan. */
static bool
txa_source_target(const char *source, CmdType command, Oid relid)
{
    RawStmt *raw = txa_raw_statement(source);
    RangeVar *target = NULL;

    if (raw == NULL)
        return false;
    switch (command)
    {
        case CMD_INSERT:
            if (IsA(raw->stmt, InsertStmt))
            {
                InsertStmt *insert = (InsertStmt *) raw->stmt;

                if (insert->withClause || insert->onConflictClause ||
                    (insert->selectStmt != NULL &&
                     (!IsA(insert->selectStmt, SelectStmt) ||
                      ((SelectStmt *) insert->selectStmt)->valuesLists == NIL)))
                    return false;
                target = insert->relation;
            }
            break;
        case CMD_UPDATE:
            if (IsA(raw->stmt, UpdateStmt))
            {
                UpdateStmt *update = (UpdateStmt *) raw->stmt;

                if (update->withClause || update->fromClause != NIL)
                    return false;
                target = update->relation;
            }
            break;
        case CMD_DELETE:
            if (IsA(raw->stmt, DeleteStmt))
            {
                DeleteStmt *delete = (DeleteStmt *) raw->stmt;

                if (delete->withClause || delete->usingClause != NIL)
                    return false;
                target = delete->relation;
            }
            break;
        default:
            break;
    }
    /* The analysed query or plan has already locked this relation. */
    return target != NULL && RangeVarGetRelid(target, NoLock, true) == relid;
}

static bool
txa_heap(Relation relation)
{
    Oid oid = RelationGetRelid(relation);
    Form_pg_class form = relation->rd_rel;
    List *children;
    bool ordinary;

    if (form->relkind != RELKIND_RELATION || form->relam != HEAP_TABLE_AM_OID ||
        form->relpersistence != RELPERSISTENCE_PERMANENT ||
        form->relhasrules || relation->rd_rules != NULL || form->relispartition ||
        form->relrowsecurity || form->relforcerowsecurity ||
        IsCatalogRelation(relation) || IsToastNamespace(form->relnamespace) ||
        has_superclass(oid))
        return false;
    if (OidIsValid(form->reltoastrelid) &&
        (get_rel_relkind(form->reltoastrelid) != RELKIND_TOASTVALUE ||
         get_rel_persistence(form->reltoastrelid) != RELPERSISTENCE_PERMANENT))
        return false;
    children = find_inheritance_children(oid, NoLock);
    ordinary = children == NIL;
    list_free(children);
    return ordinary;
}

static bool
txa_index(Relation index)
{
    Form_pg_index form = index->rd_index;

    if (index->rd_rel->relam != BTREE_AM_OID || !form->indimmediate ||
        form->indisexclusion)
        return false;
    for (int i = 0; i < form->indnkeyatts; i++)
    {
        if (!OidIsValid(index->rd_opfamily[i]) ||
            index->rd_opfamily[i] >= FirstUnpinnedObjectId ||
            !txa_type(index->rd_opcintype[i]))
            return false;
    }
    return txa_expression((Node *) RelationGetIndexExpressions(index)) &&
           txa_expression((Node *) RelationGetIndexPredicate(index));
}

static bool
txa_columns(Relation relation, CmdType command)
{
    TupleDesc desc = RelationGetDescr(relation);
    TupleConstr *constraints = desc->constr;

    for (int i = 0; i < desc->natts; i++)
    {
        Form_pg_attribute attr = TupleDescAttr(desc, i);

        if (!attr->attisdropped && !txa_type(attr->atttypid))
            return false;
    }
    if (constraints == NULL || command == CMD_DELETE)
        return true;
    /* Ordinary defaults are already expanded in the rewritten query. */
    for (int i = 0; i < constraints->num_defval; i++)
    {
        AttrDefault *def = &constraints->defval[i];

        if (TupleDescAttr(desc, def->adnum - 1)->attgenerated &&
            !txa_expression(stringToNode(def->adbin)))
            return false;
    }
    for (int i = 0; i < constraints->num_check; i++)
    {
        if (constraints->check[i].ccenforced &&
            !txa_expression(stringToNode(constraints->check[i].ccbin)))
            return false;
    }
    return true;
}

static bool
txa_fk_operators(HeapTuple tuple, AttrNumber attribute)
{
    ArrayType *ops = DatumGetArrayTypeP(SysCacheGetAttrNotNull(CONSTROID, tuple,
                                                              attribute));
    Oid *ids = (Oid *) ARR_DATA_PTR(ops);

    if (ARR_NDIM(ops) != 1 || ARR_HASNULL(ops) || ARR_ELEMTYPE(ops) != OIDOID)
        return false;
    for (int i = 0; i < ArrayGetNItems(ARR_NDIM(ops), ARR_DIMS(ops)); i++)
    {
        if (!txa_operator(ids[i]))
            return false;
    }
    return true;
}

static bool
txa_fk_action(char action)
{
    return action == FKCONSTR_ACTION_NOACTION || action == FKCONSTR_ACTION_RESTRICT;
}

static Oid
txa_fk_peer(Relation relation, const Trigger *trigger)
{
    Oid peer = InvalidOid;
    Oid constraint_oid;
    Oid constraint_index;
    Oid constraint_relation;
    HeapTuple tuple;
    Form_pg_constraint constraint;
    int event;
    bool referencing;
    char action = 0;

    if (SessionReplicationRole != SESSION_REPLICATION_ROLE_ORIGIN ||
        !trigger->tgisinternal || trigger->tgisclone ||
        trigger->tgenabled != TRIGGER_FIRES_ON_ORIGIN ||
        trigger->tgdeferrable || trigger->tginitdeferred ||
        trigger->tgqual != NULL || trigger->tgnattr != 0 ||
        trigger->tgnargs != 0 || !OidIsValid(trigger->tgconstraint))
        return InvalidOid;
    switch (trigger->tgfoid)
    {
        case F_RI_FKEY_CHECK_INS:
            referencing = true;
            event = TRIGGER_TYPE_INSERT;
            break;
        case F_RI_FKEY_CHECK_UPD:
            referencing = true;
            event = TRIGGER_TYPE_UPDATE;
            break;
        case F_RI_FKEY_NOACTION_DEL:
        case F_RI_FKEY_RESTRICT_DEL:
            referencing = false;
            event = TRIGGER_TYPE_DELETE;
            action = trigger->tgfoid == F_RI_FKEY_NOACTION_DEL ?
                     FKCONSTR_ACTION_NOACTION : FKCONSTR_ACTION_RESTRICT;
            break;
        case F_RI_FKEY_NOACTION_UPD:
        case F_RI_FKEY_RESTRICT_UPD:
            referencing = false;
            event = TRIGGER_TYPE_UPDATE;
            action = trigger->tgfoid == F_RI_FKEY_NOACTION_UPD ?
                     FKCONSTR_ACTION_NOACTION : FKCONSTR_ACTION_RESTRICT;
            break;
        default:
            return InvalidOid;
    }
    if (!TRIGGER_TYPE_MATCHES(trigger->tgtype, TRIGGER_TYPE_ROW,
                              TRIGGER_TYPE_AFTER, event))
        return InvalidOid;

    /*
     * The catalogue access below can accept invalidation messages and rebuild
     * the relcache entry, which frees the TriggerDesc that "trigger" points
     * into.  Copy the fields still needed and do not use "trigger" after this.
     */
    constraint_oid = trigger->tgconstraint;
    constraint_index = trigger->tgconstrindid;
    constraint_relation = trigger->tgconstrrelid;

    tuple = SearchSysCache1(CONSTROID, ObjectIdGetDatum(constraint_oid));
    if (!HeapTupleIsValid(tuple))
        return InvalidOid;
    constraint = (Form_pg_constraint) GETSTRUCT(tuple);
    if (constraint->contype == CONSTRAINT_FOREIGN && constraint->conenforced &&
        constraint->convalidated && !constraint->condeferrable &&
        !constraint->condeferred && !constraint->conperiod &&
        !OidIsValid(constraint->conparentid) &&
        txa_fk_action(constraint->confupdtype) &&
        txa_fk_action(constraint->confdeltype) &&
        (constraint->confmatchtype == FKCONSTR_MATCH_SIMPLE ||
         constraint->confmatchtype == FKCONSTR_MATCH_FULL) &&
        constraint_index == constraint->conindid &&
        RelationGetRelid(relation) == (referencing ? constraint->conrelid :
                                                    constraint->confrelid) &&
        constraint_relation == (referencing ? constraint->confrelid :
                                             constraint->conrelid) &&
        (referencing || action == (event == TRIGGER_TYPE_UPDATE ?
                                    constraint->confupdtype : constraint->confdeltype)) &&
        txa_fk_operators(tuple, Anum_pg_constraint_conpfeqop) &&
        txa_fk_operators(tuple, Anum_pg_constraint_conppeqop) &&
        txa_fk_operators(tuple, Anum_pg_constraint_conffeqop))
    {
        Relation other = relation_open(constraint_relation, AccessShareLock);
        Relation key_index = index_open(constraint->conindid, AccessShareLock);

        if (txa_heap(other) && txa_columns(other, CMD_DELETE) &&
            key_index->rd_index->indrelid == constraint->confrelid &&
            key_index->rd_index->indisunique && key_index->rd_index->indisvalid &&
            txa_index(key_index))
            peer = RelationGetRelid(other);
        index_close(key_index, NoLock);
        relation_close(other, NoLock);
    }
    ReleaseSysCache(tuple);
    return peer;
}

static bool
txa_relation(Oid oid, CmdType command, List **peers)
{
    Relation relation = relation_open(oid, NoLock);
    bool valid = txa_heap(relation) && txa_columns(relation, command);
    List *indexes = valid ? RelationGetIndexList(relation) : NIL;
    ListCell *cell;

    foreach(cell, indexes)
    {
        Relation index = index_open(lfirst_oid(cell), AccessShareLock);

        valid = txa_index(index);
        index_close(index, NoLock);
        if (!valid)
            break;
    }
    list_free(indexes);
    if (valid && relation->trigdesc != NULL)
    {
        for (int i = 0; i < relation->trigdesc->numtriggers; i++)
        {
            Oid peer = txa_fk_peer(relation, &relation->trigdesc->triggers[i]);

            if (!OidIsValid(peer))
            {
                valid = false;
                break;
            }
            if (peers != NULL)
                *peers = list_append_unique_oid(*peers, peer);
        }
    }
    /* NO ACTION can first look for a replacement key in the parent itself. */
    if (valid && peers != NULL && *peers != NIL)
        *peers = list_append_unique_oid(*peers, oid);
    relation_close(relation, NoLock);
    return valid;
}

static bool
txa_range_table(List *table, Index target)
{
    ListCell *cell;

    foreach(cell, table)
    {
        RangeTblEntry *rte = lfirst_node(RangeTblEntry, cell);

        if (rte->securityQuals != NIL)
            return false;
        switch (rte->rtekind)
        {
            case RTE_RELATION:
                if ((Index) foreach_current_index(cell) + 1 != target)
                    return false;
                break;
            case RTE_VALUES:
                if (!txa_expression((Node *) rte->values_lists))
                    return false;
                break;
            case RTE_RESULT:
                break;
            default:
                return false;
        }
    }
    return true;
}

bool
txa_dml_query(Query *query, const char *source, bool rewritten)
{
    RangeTblEntry *target;

    if (!txa_dml_command(query->commandType) || query->querySource != QSRC_ORIGINAL ||
        !query->canSetTag || query->resultRelation <= 0 ||
        query->resultRelation > list_length(query->rtable) ||
        query->hasModifyingCTE || query->cteList != NIL || query->hasSubLinks ||
        query->hasAggs || query->hasWindowFuncs || query->hasTargetSRFs ||
        query->hasRowSecurity || query->onConflict != NULL ||
        query->withCheckOptions != NIL || query->rowMarks != NIL ||
        !txa_range_table(query->rtable, query->resultRelation))
        return false;
    target = rt_fetch(query->resultRelation, query->rtable);
    return target->rtekind == RTE_RELATION &&
           txa_source_target(source, query->commandType, target->relid) &&
           txa_expression((Node *) query->targetList) &&
           txa_expression((Node *) query->returningList) &&
           txa_expression(query->jointree->quals) &&
           (!rewritten || txa_relation(target->relid, query->commandType, NULL));
}

static bool
txa_scan_plan(Plan *plan, Index target)
{
    if (plan == NULL)
        return true;
    if (plan->initPlan != NIL || plan->parallel_aware ||
        !txa_expression((Node *) plan->targetlist) ||
        !txa_expression((Node *) plan->qual))
        return false;
    switch (nodeTag(plan))
    {
        case T_Result:
            if (!txa_expression(((Result *) plan)->resconstantqual))
                return false;
            break;
        case T_ValuesScan:
            if (!txa_expression((Node *) ((ValuesScan *) plan)->values_lists))
                return false;
            break;
        case T_SeqScan:
            if (((SeqScan *) plan)->scan.scanrelid != target)
                return false;
            break;
        case T_TidScan:
            if (((TidScan *) plan)->scan.scanrelid != target ||
                !txa_expression((Node *) ((TidScan *) plan)->tidquals))
                return false;
            break;
        case T_IndexScan:
        {
            IndexScan *scan = (IndexScan *) plan;

            if (scan->scan.scanrelid != target ||
                !txa_expression((Node *) scan->indexqual) ||
                !txa_expression((Node *) scan->indexqualorig) ||
                !txa_expression((Node *) scan->indexorderby) ||
                !txa_expression((Node *) scan->indexorderbyorig))
                return false;
            break;
        }
        case T_BitmapHeapScan:
            if (((BitmapHeapScan *) plan)->scan.scanrelid != target ||
                !txa_expression((Node *) ((BitmapHeapScan *) plan)->bitmapqualorig))
                return false;
            break;
        case T_BitmapIndexScan:
            if (((BitmapIndexScan *) plan)->scan.scanrelid != target ||
                !txa_expression((Node *) ((BitmapIndexScan *) plan)->indexqual) ||
                !txa_expression((Node *) ((BitmapIndexScan *) plan)->indexqualorig))
                return false;
            break;
        case T_BitmapAnd:
        case T_BitmapOr:
        {
            List *children = IsA(plan, BitmapAnd) ? ((BitmapAnd *) plan)->bitmapplans :
                                                   ((BitmapOr *) plan)->bitmapplans;
            ListCell *cell;

            foreach(cell, children)
            {
                if (!txa_scan_plan(lfirst(cell), target))
                    return false;
            }
            break;
        }
        default:
            return false;
    }
    return txa_scan_plan(plan->lefttree, target) && txa_scan_plan(plan->righttree, target);
}

/* Whether every parameter of a list without fetch hooks has a proved type. */
bool
txa_dml_parameter_types(ParamListInfo params)
{
    if (params == NULL)
        return true;
    for (int i = 0; i < params->numParams; i++)
    {
        if (!txa_type(params->params[i].ptype))
            return false;
    }
    return true;
}

/* Whether every parameter value came through the I/O of a proved type. */
bool
txa_dml_parameters(ParamListInfo params)
{
    if (params != NULL && (params->paramFetch != NULL || params->paramCompile != NULL))
        return false;
    return txa_dml_parameter_types(params);
}

bool
txa_dml_plan(QueryDesc *desc, List **foreign_key_peers)
{
    PlannedStmt *stmt = desc->plannedstmt;
    ModifyTable *modify;
    RangeTblEntry *target;
    Index index;

    if (!txa_dml_command(stmt->commandType) || !stmt->canSetTag ||
        stmt->hasModifyingCTE || stmt->subplans != NIL || stmt->rowMarks != NIL ||
        !IsA(stmt->planTree, ModifyTable) || !txa_dml_parameters(desc->params))
        return false;
    modify = (ModifyTable *) stmt->planTree;
    if (modify->operation != stmt->commandType || !modify->canSetTag ||
        modify->rootRelation != 0 || modify->onConflictAction != ONCONFLICT_NONE ||
        modify->mergeActionLists != NIL || modify->withCheckOptionLists != NIL ||
        modify->rowMarks != NIL || modify->fdwDirectModifyPlans != NULL ||
        list_length(modify->resultRelations) != 1 || modify->plan.initPlan != NIL ||
        !txa_expression((Node *) modify->plan.targetlist) ||
        !txa_expression((Node *) modify->plan.qual) ||
        !txa_expression((Node *) modify->returningLists))
        return false;
    index = linitial_int(modify->resultRelations);
    if (index == 0 || index > (Index) list_length(stmt->rtable) ||
        index != modify->nominalRelation || !txa_range_table(stmt->rtable, index))
        return false;
    target = rt_fetch(index, stmt->rtable);
    return target->rtekind == RTE_RELATION &&
           txa_source_target(desc->sourceText, stmt->commandType, target->relid) &&
           txa_scan_plan(modify->plan.lefttree, index) &&
           modify->plan.righttree == NULL &&
           txa_relation(target->relid, stmt->commandType, foreign_key_peers);
}

bool
txa_dml_open_indexes(QueryDesc *desc)
{
    ModifyTableState *modify = (ModifyTableState *) desc->planstate;
    ResultRelInfo *target;

    if (!IsA(modify, ModifyTableState) || modify->mt_nrels != 1)
        return false;
    target = modify->resultRelInfo;
    for (int i = 0; i < target->ri_NumIndices; i++)
    {
        if (target->ri_IndexRelationDescs[i] != NULL &&
            !txa_index(target->ri_IndexRelationDescs[i]))
            return false;
    }
    return true;
}

static bool
txa_ri_relations(List *table, List *peers)
{
    ListCell *cell;
    bool found = false;

    foreach(cell, table)
    {
        RangeTblEntry *rte = lfirst_node(RangeTblEntry, cell);

        if (rte->securityQuals != NIL ||
            (rte->rtekind != RTE_RELATION && rte->rtekind != RTE_RESULT))
            return false;
        if (rte->rtekind == RTE_RELATION)
        {
            if (!list_member_oid(peers, rte->relid))
                return false;
            found = true;
        }
    }
    return found;
}

/* Called only inside an approved core RI trigger during ExecutorFinish. */
bool
txa_ri_query(Query *query, List *peers)
{
    return query->commandType == CMD_SELECT && !query->hasModifyingCTE &&
           !query->hasSubLinks && query->cteList == NIL && !query->hasRowSecurity &&
           txa_ri_relations(query->rtable, peers) &&
           txa_expression((Node *) query->targetList) &&
           txa_expression(query->jointree->quals);
}

bool
txa_ri_plan(PlannedStmt *stmt, List *peers)
{
    return stmt->commandType == CMD_SELECT && !stmt->hasModifyingCTE &&
           stmt->subplans == NIL && txa_ri_relations(stmt->rtable, peers);
}
