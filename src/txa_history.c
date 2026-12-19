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

/*
 * The digest that arm last computed from a history file on this backend, with
 * the identity that read_history() verified for the file.  PostgreSQL writes a
 * history file once, under a temporary name, and renames it into place before
 * the new timeline can be written.  A write, a truncation or a change of mode
 * moves the inode change time, a replacement changes the inode, and a removal
 * makes lstat() fail, so a file of the same identity holds the history that
 * was read, as long as pg_wal is on a local POSIX file system and nothing but
 * PostgreSQL writes it.  A change that keeps the size within the same tick of
 * the file system clock as the previous one keeps the identity, and so can a
 * new file that gets the inode number of the removed one in that tick.
 */
typedef struct TxaKnownHistory
{
    TimeLineID tli;             /* 0 while nothing is remembered */
    struct stat identity;
    XLogRecPtr branch_start;
    char digest[TXA_ANCESTRY_HEX_LEN + 1];
} TxaKnownHistory;

static TxaKnownHistory known_history;

static bool
same_file(const struct stat *a, const struct stat *b)
{
    return a->st_dev == b->st_dev && a->st_ino == b->st_ino &&
        a->st_size == b->st_size &&
        a->st_mtim.tv_sec == b->st_mtim.tv_sec &&
        a->st_mtim.tv_nsec == b->st_mtim.tv_nsec &&
        a->st_ctim.tv_sec == b->st_ctim.tv_sec &&
        a->st_ctim.tv_nsec == b->st_ctim.tv_nsec;
}

/* On success, *identity is the file's status after the read. */
static bool
read_history(TimeLineID tli, char *buffer, struct stat *identity)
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
                    same_file(&status, &after);
                break;
            }
            used += count;
        }
    }

    CloseTransientFile(fd);
    if (ok)
    {
        buffer[used] = '\0';
        if (identity != NULL)
            *identity = after;
    }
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
 * For a timeline after the first, *identity is the status of the file read.
 */
static bool
history_read(TimeLineID tli, TxaHistory *history, struct stat *identity)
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
    if (!read_history(tli, raw, identity))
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
txa_history_read(TimeLineID tli, TxaHistory *history)
{
    return history_read(tli, history, NULL);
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

/*
 * Read only at arm. The commit callback uses the saved digest and branch floor.
 * The digest of a file whose identity has not changed since this backend read
 * it is reused; validation reads the file every time.
 */
bool
txa_history_digest(TimeLineID tli, char digest[TXA_ANCESTRY_HEX_LEN + 1],
                   XLogRecPtr *branch_start)
{
    TxaHistory history;
    char path[MAXPGPATH];
    struct stat identity;
    bool ok;

    if (tli >= 2 && known_history.tli == tli)
    {
        TLHistoryFilePath(path, tli);
        if (lstat(path, &identity) == 0 && S_ISREG(identity.st_mode) &&
            same_file(&identity, &known_history.identity))
        {
            memcpy(digest, known_history.digest, TXA_ANCESTRY_HEX_LEN + 1);
            *branch_start = known_history.branch_start;
            elog(DEBUG2, "pg_txanchor history: timeline %u digest from remembered file", tli);
            return true;
        }
    }
    known_history.tli = 0;

    if (!history_read(tli, &history, &identity))
        return false;
    *branch_start = history.count == 0 ? InvalidXLogRecPtr :
        history.forks[history.count - 1].end;
    ok = txa_history_hash(&history, history.count, digest);
    if (history.forks)
        pfree(history.forks);
    if (ok && tli >= 2)
    {
        known_history.identity = identity;
        known_history.branch_start = *branch_start;
        memcpy(known_history.digest, digest, TXA_ANCESTRY_HEX_LEN + 1);
        known_history.tli = tli;
        elog(DEBUG2, "pg_txanchor history: timeline %u file read and remembered", tli);
    }
    return ok;
}
