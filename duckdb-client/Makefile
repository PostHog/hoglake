PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=hoglake
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# A released DuckDB loads only an extension stamped with its own version.
# DuckDB's build takes that version from OVERRIDE_GIT_DESCRIBE; without it
# a build of the pinned tree is stamped with a dev version (its commit
# hash), whatever tags the clone has. The pin lives in fetch-deps.sh.
OVERRIDE_GIT_DESCRIBE ?= $(shell sed -n 's/^DUCKDB_TAG=//p' ${PROJ_DIR}scripts/fetch-deps.sh)

# Core extensions needed for testing. parquet is in-tree; httpfs is the
# s3 filesystem for integration tests against the dev MinIO.
DEFAULT_TEST_EXTENSION_DEPS=
FULL_TEST_EXTENSION_DEPS=httpfs

# Stabilize all tests in CI
ifdef CI
TEST_FLAGS:=--stabilize-tests
endif
# ~[.] excludes hidden/slow (.test_slow) tests
T ?= $(TEST_FLAGS) "~[.]test/*"

ifeq (${BUILD_EXTENSION_TEST_DEPS}, full)
	USE_MERGED_VCPKG_MANIFEST:=1
endif

deps:
	${PROJ_DIR}scripts/fetch-deps.sh

# Serial sqllogictests. DuckDB 2.0's runner (duckdb/scripts/ci/run_tests.py)
# runs test files in parallel, and this suite's files share catalogs; given a
# runner path that does not exist, the upstream rules below run the unittest
# binary directly, one file at a time. Set TEST_RUNNER_SCRIPT to override.
TEST_RUNNER_SCRIPT ?= /nonexistent

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile
