BLOOD ?= $(shell command -v blood 2>/dev/null || echo "$(HOME)/.blood/bin/blood")
BUILD_DIR ?= .blood/bin
BIN := $(BUILD_DIR)/bsync
RELEASE_BIN := $(BUILD_DIR)/bsync-release
LINT_FILES := main.blood store.blood plan.blood watch.blood serve.blood stores/local.blood stores/mem.blood stores/http.blood stores/s3.blood bsync_tests.blood

.PHONY: check test lint build build-release test-e2e test-s3 test-linux test-all bench clean

check:
	"$(BLOOD)" check

test:
	"$(BLOOD)" test

lint:
	"$(BLOOD)" lint $(LINT_FILES)

build:
	@mkdir -p "$(BUILD_DIR)"
	"$(BLOOD)" build bsync.main -o "$(BIN)"

build-release:
	@mkdir -p "$(BUILD_DIR)"
	"$(BLOOD)" build bsync.main --release -o "$(RELEASE_BIN)"

bench: build-release
	PYTHONDONTWRITEBYTECODE=1 BSYNC_BIN="$(RELEASE_BIN)" BLOOD_BIN="$(BLOOD)" python3 bench/bench.py --runs 5

test-e2e: build
	PYTHONDONTWRITEBYTECODE=1 BSYNC_BIN="$(BIN)" python3 -m unittest tests/e2e_test.py -v

test-s3: build
	PYTHONDONTWRITEBYTECODE=1 BSYNC_BIN="$(BIN)" python3 -m unittest tests/s3_test.py -v

test-linux:
	docker build -f Dockerfile.linux-test -t bsync-linux-test .
	docker run --rm bsync-linux-test

test-all: check lint test test-e2e test-s3

clean:
	rm -rf "$(BUILD_DIR)"
