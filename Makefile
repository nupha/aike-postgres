AIKE := ../aike/target/debug/aike
ifeq ($(shell uname),Darwin)
SO_EXT := dylib
else
SO_EXT := so
endif
RUN := AIKE_LIB_PATH=$(CURDIR)/target/debug $(AIKE) -m

build:
	cargo build
	cp target/debug/libpostgres.$(SO_EXT) tests/postgres.aike

test: build
	$(RUN) tests/crud.mjs
	$(RUN) tests/transaction.mjs
	$(RUN) tests/concurrent_cursors.mjs
	$(RUN) tests/types.mjs
	$(RUN) tests/types_full.mjs
	$(RUN) tests/vector.mjs

clean:
	cargo clean
	rm -f tests/postgres.aike

.PHONY: build test clean
