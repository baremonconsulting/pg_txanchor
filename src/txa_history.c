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
    struct stat status;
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
        status.st_size <= TXA_HISTORY_LIMIT)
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
                ok = used != 0 && memchr(buffer, '\0', used) == NULL;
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

static bool
hash_forks(char *line, TimeLineID tli, pg_cryptohash_ctx *hash,
           XLogRecPtr *branch_start)
{
    TimeLineID last_tli = 0;
    XLogRecPtr last_end = InvalidXLogRecPtr;

    while (line != NULL)
    {
        char *next = strchr(line, '\n');
        char *end = next ? next : line + strlen(line);
        TimeLineID parent;
        XLogRecPtr position;
        char entry[32];
        int size;

        if (next)
            next++;
        while (end > line && (end[-1] == ' ' || end[-1] == '\t' || end[-1] == '\r'))
            end--;
        *end = '\0';
        line += strspn(line, " \t\r");
        if (*line == '\0' || *line == '#')
        {
            line = next;
            continue;
        }
        if (!parse_fork(line, &parent, &position) || parent >= tli ||
            (last_tli == 0 ? parent != 1 : parent <= last_tli) ||
            XLogRecPtrIsInvalid(position) || position < last_end)
            return false;

        size = snprintf(entry, sizeof(entry), "%s%u:%08X%08X",
                        last_tli == 0 ? "" : ";", parent, LSN_FORMAT_ARGS(position));
        if (size < 0 || size >= sizeof(entry) ||
            pg_cryptohash_update(hash, (const uint8 *) entry, size) != 0)
            return false;
        last_tli = parent;
        last_end = position;
        line = next;
    }

    *branch_start = last_end;
    return last_tli != 0;
}

/* Read only at arm. The commit callback uses the saved digest and branch floor. */
bool
txa_history_digest(TimeLineID tli, char digest[TXA_ANCESTRY_HEX_LEN + 1],
                   XLogRecPtr *branch_start)
{
    static const char hex[] = "0123456789abcdef";
    pg_cryptohash_ctx *hash;
    uint8 bytes[PG_SHA256_DIGEST_LENGTH];
    char *raw;
    bool ok;

    if (tli == 0)
        return false;
    if (tli == 1)
    {
        memcpy(digest, "e3b0c44298fc1c149afbf4c8996fb924", TXA_ANCESTRY_HEX_LEN + 1);
        *branch_start = InvalidXLogRecPtr;
        return true;
    }

    raw = palloc(TXA_HISTORY_LIMIT + 1);
    ok = read_history(tli, raw);
    if (ok)
    {
        hash = pg_cryptohash_create(PG_SHA256);
        if (hash == NULL)
            ok = false;
        else
        {
            ok = pg_cryptohash_init(hash) == 0 && hash_forks(raw, tli, hash, branch_start) &&
                pg_cryptohash_final(hash, bytes, sizeof(bytes)) == 0;
            pg_cryptohash_free(hash);
        }
    }
    pfree(raw);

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
