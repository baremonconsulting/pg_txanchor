#ifndef TXA_DML_H
#define TXA_DML_H

#include "executor/execdesc.h"
#include "nodes/parsenodes.h"
#include "parser/parse_node.h"

extern bool txa_dml_server_qualified(const char **server_version);
extern void txa_dml_init(void);
extern bool txa_dml_command(CmdType command);
extern bool txa_dml_prepared_parameters(void);
extern bool txa_dml_parse_parameters(ParseState *pstate);
extern bool txa_dml_single_statement(const char *source);
extern bool txa_dml_function_allowed(Oid function);
extern bool txa_dml_parameter_types(ParamListInfo params);
extern bool txa_dml_parameters(ParamListInfo params);
extern bool txa_dml_query(Query *query, const char *source, bool rewritten);
extern bool txa_dml_plan(QueryDesc *desc, List **foreign_key_peers);
extern bool txa_dml_open_indexes(QueryDesc *desc);
extern bool txa_ri_query(Query *query, List *peers);
extern bool txa_ri_plan(PlannedStmt *stmt, List *peers);

#endif
