#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xlog_internal.h"
#include "common/cryptohash.h"
#include "common/sha2.h"
#include "storage/fd.h"

#include "txa_history.h"

#define TXA_HISTORY_LIMIT 65536

static bool
read_history(TimeLineID tli, char *buffer)
{
    char path[MAXPGPATH];
    struct stat status, after;
    size_t used = 0;
    int flags = O_RDONLY | PG_BINARY | O_NONBLOCK;
    int fd;
    bool ok = false;

    TLHistoryFilePath(path, tli);
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    fd = OpenTransientFile(path, flags);
    if (fd < 0)
        return false;

    if (fstat(fd, &status) == 0 && S_ISREG(status.st_mode) &&
        status.st_size > 0 && status.st_size <= TXA_HISTORY_LIMIT)
    {
        while (used < TXA_HISTORY_LIMIT + 1)
        {
            ssize_t count = read(fd, buffer + used, TXA_HISTORY_LIMIT + 1 - used);

            if (count < 0 && errno == EINTR)
                continue;
            if (count < 0)
                break;
            if (count == 0)
            {
                ok = used == (size_t) status.st_size &&
                    memchr(buffer, '\0', used) == NULL &&
                    lstat(path, &after) == 0 &&
                    status.st_dev == after.st_dev && status.st_ino == after.st_ino &&
                    status.st_size == after.st_size &&
                    status.st_mtim.tv_sec == after.st_mtim.tv_sec &&
                    status.st_mtim.tv_nsec == after.st_mtim.tv_nsec &&
                    status.st_ctim.tv_sec == after.st_ctim.tv_sec &&
                    status.st_ctim.tv_nsec == after.st_ctim.tv_nsec;
                break;
            }
            used += count;
        }
    }

    CloseTransientFile(fd);
    if (ok)
        buffer[used] = '\0';
    return ok;
}

static bool
parse_uint32(const char **cursor, int base, uint32 *parsed)
{
    const char *start = *cursor;
    const char *at;
    uint64 value = 0;
    int max_digits = (base == 10) ? 10 : 8;

    for (at = start; *at != '\0'; at++)
    {
        int digit;

        if (*at >= '0' && *at <= '9')
            digit = *at - '0';
        else if (*at >= 'A' && *at <= 'F')
            digit = 10 + *at - 'A';
        else if (*at >= 'a' && *at <= 'f')
            digit = 10 + *at - 'a';
        else
            break;
        if (digit >= base)
            break;
        if (at - start == max_digits)
            return false;
        value = value * base + digit;
    }

    if (at == start || value > PG_UINT32_MAX)
        return false;
    *cursor = at;
    *parsed = (uint32) value;
    return true;
}

static bool
parse_fork(const char *line, TimeLineID *parent, XLogRecPtr *position)
{
    uint32 high, low;

    if (*line < '1' || *line > '9' || !parse_uint32(&line, 10, parent) ||
        (*line != ' ' && *line != '\t'))
        return false;
    line += strspn(line, " \t");
    if (!parse_uint32(&line, 16, &high) || *line++ != '/' ||
        !parse_uint32(&line, 16, &low) ||
        (*line != '\0' && *line != ' ' && *line != '\t'))
        return false;
    *position = ((XLogRecPtr) high << 32) | low;
    return true;
}

/*
 * Use only fixed pg_wal history filenames and expose only parsed intervals.
 * The current descendant's complete history also supplies its ancestors.
 */
bool
txa_history_read(TimeLineID tli, TxaHistory *history)
{
    char *raw;
    char *line;
    TimeLineID last_tli = 0;
    XLogRecPtr last_end = InvalidXLogRecPtr;
    bool ok = false;

    *history = (TxaHistory) { .tli = tli };
    if (tli == 0)
        return false;
    if (tli == 1)
        return true;

    raw = palloc(TXA_HISTORY_LIMIT + 1);
    if (!read_history(tli, raw))
        goto done;

    /* A valid line needs at least a TLI, a separator and an LSN. */
    history->forks = palloc((strlen(raw) / 5 + 1) * sizeof(TxaFork));
    for (line = raw; line != NULL;)
    {
        char *next = strchr(line, '\n');
        char *end = next ? next : line + strlen(line);
        TimeLineID parent;
        XLogRecPtr position;

        if (next)
            next++;
        while (end > line && (end[-1] == ' ' || end[-1] == '\t' || end[-1] == '\r'))
            end--;
        *end = '\0';
        line += strspn(line, " \t\r");
        if (*line != '\0' && *line != '#')
        {
            if (!parse_fork(line, &parent, &position) || parent >= tli ||
                (last_tli == 0 ? parent != 1 : parent <= last_tli) ||
                XLogRecPtrIsInvalid(position) || position < last_end)
                goto done;
            history->forks[history->count++] = (TxaFork) { parent, position };
            last_tli = parent;
            last_end = position;
        }
        line = next;
    }
    ok = history->count > 0;

done:
    pfree(raw);
    if (!ok && history->forks)
    {
        pfree(history->forks);
        history->forks = NULL;
        history->count = 0;
    }
    return ok;
}

bool
txa_history_branch(const TxaHistory *history, TimeLineID tli,
                   XLogRecPtr *start, XLogRecPtr *end, int *prefix)
{
    *start = InvalidXLogRecPtr;
    for (int i = 0; i < history->count; i++)
    {
        if (history->forks[i].tli == tli)
        {
            *end = history->forks[i].end;
            *prefix = i;
            return true;
        }
        *start = history->forks[i].end;
    }

    if (history->tli != tli)
        return false;
    *end = PG_UINT64_MAX;
    *prefix = history->count;
    return true;
}

bool
txa_history_hash(const TxaHistory *history, int prefix,
                 char digest[TXA_ANCESTRY_HEX_LEN + 1])
{
    static const char hex[] = "0123456789abcdef";
    pg_cryptohash_ctx *hash;
    uint8 bytes[PG_SHA256_DIGEST_LENGTH];
    bool ok;

    Assert(prefix >= 0 && prefix <= history->count);
    if (prefix == 0)
    {
        memcpy(digest, "e3b0c44298fc1c149afbf4c8996fb924", TXA_ANCESTRY_HEX_LEN + 1);
        return true;
    }

    hash = pg_cryptohash_create(PG_SHA256);
    if (hash == NULL)
        return false;
    ok = pg_cryptohash_init(hash) == 0;
    for (int i = 0; ok && i < prefix; i++)
    {
        char entry[32];
        int size = snprintf(entry, sizeof(entry), "%s%u:%08X%08X",
                            i == 0 ? "" : ";", history->forks[i].tli,
                            LSN_FORMAT_ARGS(history->forks[i].end));

        ok = size > 0 && size < sizeof(entry) &&
            pg_cryptohash_update(hash, (const uint8 *) entry, size) == 0;
    }
    ok = ok && pg_cryptohash_final(hash, bytes, sizeof(bytes)) == 0;
    pg_cryptohash_free(hash);
    if (!ok)
        return false;

    for (int i = 0; i < TXA_ANCESTRY_HEX_LEN / 2; i++)
    {
        digest[2 * i] = hex[bytes[i] >> 4];
        digest[2 * i + 1] = hex[bytes[i] & 15];
    }
    digest[TXA_ANCESTRY_HEX_LEN] = '\0';
    return true;
}

/* Read only at arm. The commit callback uses the saved digest and branch floor. */
bool
txa_history_digest(TimeLineID tli, char digest[TXA_ANCESTRY_HEX_LEN + 1],
                   XLogRecPtr *branch_start)
{
    TxaHistory history;
    bool ok;

    if (!txa_history_read(tli, &history))
        return false;
    *branch_start = history.count == 0 ? InvalidXLogRecPtr :
        history.forks[history.count - 1].end;
    ok = txa_history_hash(&history, history.count, digest);
    if (history.forks)
        pfree(history.forks);
    return ok;
}
