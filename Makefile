MODULE_big = pg_txanchor
OBJS = src/pg_txanchor.o src/txa_dml.o src/txa_history.o src/txa_validation.o
EXTENSION = pg_txanchor
DATA = sql/pg_txanchor--0.1.0.sql \
	sql/pg_txanchor--0.2.0.sql \
	sql/pg_txanchor--0.1.0--0.2.0.sql \
	sql/pg_txanchor--0.3.0.sql \
	sql/pg_txanchor--0.2.0--0.3.0.sql \
	sql/pg_txanchor--0.4.0.sql \
	sql/pg_txanchor--0.3.0--0.4.0.sql \
	sql/pg_txanchor--0.4.0--0.5.0.sql \
	sql/pg_txanchor--0.5.0--0.6.0.sql \
	sql/pg_txanchor--0.6.0--0.7.0.sql
REGRESS =
REGRESS_OPTS = --inputdir=test --schedule=test/serial_schedule

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

# Use an explicit schedule because both tests create and drop pg_txanchor.
# Invoke the PGXS runner with the schedule as its only list of tests.
installcheck: submake
	$(pg_regress_installcheck) $(REGRESS_OPTS)
