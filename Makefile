MODULE_big = pg_txanchor
OBJS = src/pg_txanchor.o
EXTENSION = pg_txanchor
DATA = sql/pg_txanchor--0.1.0.sql
REGRESS = pg_txanchor
REGRESS_OPTS = --inputdir=test

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
