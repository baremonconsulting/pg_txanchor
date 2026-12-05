#ifndef TXA_HISTORY_H
#define TXA_HISTORY_H

#include "access/xlogdefs.h"

#define TXA_ANCESTRY_HEX_LEN 32

extern bool txa_history_digest(TimeLineID tli, char digest[TXA_ANCESTRY_HEX_LEN + 1],
                               XLogRecPtr *branch_start);

#endif
