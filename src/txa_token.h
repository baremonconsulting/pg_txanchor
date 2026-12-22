#ifndef TXA_TOKEN_H
#define TXA_TOKEN_H

#include "access/xlogdefs.h"

#define TXA_TOKEN_V2_MAX 232

/* Format the exact v2 outcome without allocating or raising an error. */
static inline int
txa_format_exact_v2(char *buf, size_t size,
                    uint64 system_identifier, Oid database_oid,
                    TimeLineID timeline, uint64 full_xid,
                    XLogRecPtr commit_start, XLogRecPtr commit_end,
                    int64 commit_time, const char *ancestry,
                    const char *request_id)
{
    int length;

    length = snprintf(buf, size,
                      "TXA1:v2:exact:" UINT64_FORMAT ":%u:%u:" UINT64_FORMAT
                      ":%X/%X:%X/%X:" INT64_FORMAT ":%s:%s",
                      system_identifier, database_oid, timeline, full_xid,
                      LSN_FORMAT_ARGS(commit_start), LSN_FORMAT_ARGS(commit_end),
                      commit_time, ancestry, request_id);
    if (length < 0 || (size_t) length >= size)
        return -1;
    return length;
}

#endif                          /* TXA_TOKEN_H */
