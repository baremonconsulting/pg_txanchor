/* Check the production formatter against the fixed synthetic wire vectors. */
#include "postgres_fe.h"

#include "txa_token.h"

typedef struct TokenVector
{
    const char *name;
    uint64 system;
    Oid database;
    TimeLineID timeline;
    uint64 xid;
    XLogRecPtr start;
    XLogRecPtr end;
    int64 time;
    const char *ancestry;
    const char *request;
    const char *expected;
} TokenVector;

static const TokenVector vectors[] = {
#include "token_format_vectors.inc"
};

static int
format_vector(const TokenVector *vector, char *buf, size_t size)
{
    return txa_format_exact_v2(buf, size, vector->system, vector->database,
                               vector->timeline, vector->xid, vector->start,
                               vector->end, vector->time, vector->ancestry,
                               vector->request);
}

int
main(void)
{
    for (size_t i = 0; i < lengthof(vectors); i++)
    {
        const TokenVector *vector = &vectors[i];
        size_t length = strlen(vector->expected);
        char buf[TXA_TOKEN_V2_MAX + 2];

        if (length > TXA_TOKEN_V2_MAX)
        {
            fprintf(stderr, "%s: oversized canonical fixture\n", vector->name);
            return EXIT_FAILURE;
        }

        /* There must be room for both the expected bytes and the terminator. */
        memset(buf, '!', sizeof(buf));
        if (format_vector(vector, buf, length + 1) != (int) length ||
            memcmp(buf, vector->expected, length + 1) != 0 ||
            buf[length + 1] != '!')
        {
            fprintf(stderr, "%s: formatter differs from the fixture\n", vector->name);
            return EXIT_FAILURE;
        }

        memset(buf, '!', sizeof(buf));
        if (format_vector(vector, buf, length) != -1 || buf[length] != '!')
        {
            fprintf(stderr, "%s: formatter failed the short-buffer check\n", vector->name);
            return EXIT_FAILURE;
        }
    }

    printf("PASS: %zu canonical formatter vectors (exact fit and short buffer)\n",
           (size_t) lengthof(vectors));
    return EXIT_SUCCESS;
}
