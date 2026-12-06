#ifndef TXA_HISTORY_H
#define TXA_HISTORY_H

#include "access/xlogdefs.h"

#define TXA_ANCESTRY_HEX_LEN 32

typedef struct TxaFork
{
    TimeLineID tli;
    XLogRecPtr end;
} TxaFork;

typedef struct TxaHistory
{
    TimeLineID tli;
    int count;
    TxaFork *forks;
} TxaHistory;

extern bool txa_history_read(TimeLineID tli, TxaHistory *history);
extern bool txa_history_branch(const TxaHistory *history, TimeLineID tli,
                               XLogRecPtr *start, XLogRecPtr *end, int *prefix);
extern bool txa_history_hash(const TxaHistory *history, int prefix,
                             char digest[TXA_ANCESTRY_HEX_LEN + 1]);
extern bool txa_history_digest(TimeLineID tli, char digest[TXA_ANCESTRY_HEX_LEN + 1],
                               XLogRecPtr *branch_start);

#endif
