AIKE := ../aike/target/debug/aike
ifeq ($(shell uname),Darwin)
SO_EXT := dylib
else
SO_EXT := so
endif
# Module resolution for a bare "postgres" specifier, highest priority first:
#   1. <exe>/../../lib/aike/modules   (a packaged/installed aike — wins outright)
#   2. the importing file's directory  (this is what resolves `tests/*.mjs`)
#   3. CWD
#   4. $AIKE_LIB_PATH
#
# So `build` copies the artifact to tests/postgres.aike to land in tier 2, and
# no env var is needed. AIKE_LIB_PATH would not help even if set: tier 4 only
# decides when 1-3 all miss, and the loader probes name.{js,ts,aike} only —
# never the raw cargo artifact (postgres.dll / libpostgres.so).
#
# AIKE must be an aike with no tier-1 modules dir, otherwise tier 1 shadows the
# copy and the suite silently tests an installed postgres.aike instead of this
# working tree.
ifeq ($(OS),Windows_NT)
LIB := target/debug/postgres.dll
else
LIB := target/debug/libpostgres.$(SO_EXT)
endif
RUN := $(AIKE) -m

build:
	mbx build
	cp $(LIB) tests/postgres.aike

test: build
	$(RUN) tests/crud.mjs
	$(RUN) tests/transaction.mjs
	$(RUN) tests/concurrent_cursors.mjs
	$(RUN) tests/types.mjs
	$(RUN) tests/types_full.mjs
	$(RUN) tests/vector.mjs
	$(RUN) tests/batching.mjs
	$(RUN) tests/strict.mjs
	$(RUN) tests/pool_exhaustion.mjs
	$(RUN) tests/ordering.mjs

# Timings only, no assertions.
bench: build
	$(RUN) tests/bench.mjs
	$(RUN) tests/scan_bench.mjs
	$(RUN) tests/iter_cost.mjs

clean:
	mbx clean
	rm -f tests/postgres.aike

.PHONY: build test bench clean
