# Requires: pip install -e ".[langgraph,benchmark]"

.PHONY: benchmark benchmark-check conformance-pg pg-commit-budget cost-benchmark cost-benchmark-check tla-java-check tla-check-1 tla-check-2 tla-check-3 tla-check test-durations help

benchmark:  ## Run all three LangGraph benchmarks and write latest.json
	python tools/run_benchmarks.py

benchmark-check:  ## Check latest.json drift against expected.json (skips benchmark run)
	python tools/benchmark_drift_check.py

cost-benchmark:  ## Run the change-rate × answer-sensitivity cost sweep and write cost_sweep.json
	python tools/run_cost_sweep.py

cost-benchmark-check: cost-benchmark  ## Re-run the cost sweep, then drift-check it against expected_cost.json
	python tools/cost_drift_check.py

PG_CONFORMANCE_FILES := tests/conformance/test_pg_epoch.py tests/conformance/test_pg_epoch_compare.py tests/conformance/test_pg_fan_in.py tests/conformance/test_pg_generation_bump_race.py tests/conformance/test_pg_lost_commit.py tests/conformance/test_pg_three_leg_negative_controls.py tests/conformance/test_pg_tier1.py

# Each of these tests skips itself without a database or the driver, so a run
# that lacks either is refused here instead of passing with nothing run.
conformance-pg:  ## Race separate processes, lose the answers of commits and test the coordinator epoch on a throwaway Postgres; needs CCS_TEST_PG_DSN and psycopg
	@test -n "$$CCS_TEST_PG_DSN" || { echo "ERROR: set CCS_TEST_PG_DSN to the owner DSN of a Postgres you can throw away"; exit 1; }
	@python -c 'import psycopg' || { echo "ERROR: python on PATH cannot import psycopg: activate an environment with the coherent-row extra"; exit 1; }
	python -m pytest -v -rs -m real_substrate -n 0 $(PG_CONFORMANCE_FILES)

pg-commit-budget:  ## Measure how often one artifact can be committed on a throwaway Postgres; needs CCS_TEST_PG_DSN and pgbench
	python tools/run_pg_commit_budget.py

TLA2TOOLS := formal/tla/lib/tla2tools.jar
TLC := java -XX:+UseParallelGC -cp $(TLA2TOOLS) tlc2.TLC -workers auto

tla-java-check:  ## Fail unless Java 17+ is on PATH; every TLA+ target depends on this
	@java -version 2>&1 | head -1 | grep -qE '"(1[7-9]|[2-9][0-9])\.' || { echo "ERROR: Java 17+ required for TLC model checker"; exit 1; }

# CI runs the three bins as parallel jobs (their times are in
# formal/tla/README.md, CI time budget); together they are tla-check's twelve
# specs, with the same configs.
tla-check-1: tla-java-check  ## TLA+ bin 1: EffectGate, EpochFence
	$(TLC) -config formal/tla/EffectGate_CI.cfg formal/tla/EffectGate.tla
	$(TLC) -config formal/tla/EpochFence_CI.cfg formal/tla/EpochFence.tla
	$(TLC) -config formal/tla/EpochFence_TwoArtifacts_CI.cfg formal/tla/EpochFence.tla

tla-check-2: tla-java-check  ## TLA+ bin 2: Retention, Snapshot, OCC
	$(TLC) -config formal/tla/Retention_CI.cfg formal/tla/Retention.tla
	$(TLC) -config formal/tla/Snapshot_CI.cfg formal/tla/Snapshot.tla
	$(TLC) -config formal/tla/OCC_CI.cfg formal/tla/OCC.tla

tla-check-3: tla-java-check  ## TLA+ bin 3: Fencing, ZombieRevoke, MESI_Standalone, CrashRecovery, WorkspaceVersion, BasisGate, EffectRecord
	$(TLC) -config formal/tla/Fencing_CI.cfg formal/tla/Fencing.tla
	$(TLC) -config formal/tla/ZombieRevoke_CI.cfg formal/tla/ZombieRevoke.tla
	$(TLC) -config formal/tla/MESI_Standalone.cfg formal/tla/MESI_Standalone.tla
	$(TLC) -config formal/tla/CrashRecovery_CI.cfg formal/tla/CrashRecovery.tla
	$(TLC) -config formal/tla/WorkspaceVersion_CI.cfg formal/tla/WorkspaceVersion.tla
	$(TLC) -config formal/tla/BasisGate_CI.cfg formal/tla/BasisGate.tla
	$(TLC) -config formal/tla/EffectRecord_CI.cfg formal/tla/EffectRecord.tla

tla-check: tla-check-1 tla-check-2 tla-check-3  ## Run TLC model checker on MESI, CrashRecovery, OCC, Fencing, ZombieRevoke, EpochFence, EffectGate, Retention, Snapshot, WorkspaceVersion, BasisGate, and EffectRecord specs

# Each TLC run already uses every core (-workers auto), so `make -j` would
# start three JVMs fighting for the same cores: run every target in order.
.NOTPARALLEL:

# NOTE: AtomicPublish (SB-18) is intentionally NOT in the CI sweep yet — its
# write-set state space (2^|Artifacts| x MaxVersion^|Artifacts|) needs a bounded
# encoding / state constraint to converge in the CI budget (plan Unit 1, deferred).
# The spec parses + semantically validates; wire it in once the CI config is tuned:
#   $(TLC) -config formal/tla/AtomicPublish_CI.cfg formal/tla/AtomicPublish.tla

TEST_DURATIONS := tests/.test_durations

test-durations:  ## Time the whole suite serially and rewrite tests/.test_durations, which CI uses to balance its test shards
	python -m pytest -q -p no:cacheprovider --store-durations --clean-durations --durations-path $(TEST_DURATIONS)

help:  ## List available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  %-20s %s\n", $$1, $$2}'
