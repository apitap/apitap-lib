#!/usr/bin/env python3
"""Run the release gate: every e2e leg, in one command, with one verdict.

Until now the gate was a list in someone's head — `docs/stability.md` names
"the release gate runs itself" as the first thing 1.0 waits on, and the reason
it does not is that starting it meant remembering 30-odd script names and which
rig each one needs. This does not make CI run it, but it removes the
remembering, and it makes a partial gate impossible to mistake for a full one.

    python3 benchmarks/gate.py                # everything the rig can run
    python3 benchmarks/gate.py --only tls     # legs whose name matches
    python3 benchmarks/gate.py --list         # what would run, and why not

Run it from the repo root on the bench VPS, against the containers
`benchmarks/run-server.sh` brings up, with the release wheel installed in the
interpreter you invoke it with:

    ~/gate-venv/bin/python benchmarks/gate.py

**A skipped leg is a reported leg.** Cloud legs need `BQ_SA`; if it is unset
they are listed as SKIP in the summary and the exit code still reflects that
the gate was partial. A gate that quietly runs 30 of 44 and prints "all green"
is worse than no gate, because it reads like proof.
"""
import argparse
import collections
import glob
import os
import re
import subprocess
import sys
import tempfile
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "benchmarks"))

import _claims  # noqa: E402  (benchmarks/ is not a package)

# One leg: a script, what it proves in words, extra env, the capabilities it
# needs, its argv, and the CLAIMS cells it proves.
#
# `requires` is a set of capability names, not container names: the point is to
# say WHY a leg cannot run, in words the operator can act on. A leg runs only
# when every capability it names is present.
#
# `argv` is why the leg count is larger than the script count: a few scripts
# take a selector and ARE several legs. e2e_logbased_dests.py is three — the
# same drain into ClickHouse, MySQL and Iceberg — and running it bare is not a
# lighter version of the gate, it is a crash (IndexError on sys.argv[1]). The
# first draft of this file ran it bare and reported a FAIL that was mine.
#
# `proves` maps a claim id (benchmarks/_claims.py) to the engines this leg
# proves it on, and may not be empty: a leg that backs no named claim backs its
# own regression claim, `leg.<stem>[.<argv>]`, listed in benchmarks/README.md.
Leg = collections.namedtuple("Leg", "script what env requires argv proves")


def leg(script, what, requires=(), argv=(), proves=None, env=None):
    argv = list(argv)
    return Leg(script, what, env or {}, frozenset(requires), argv,
               proves or {_claims.leg_claim_id(script, argv): (_claims.LEG_ENGINE,)})


LEGS = [
    leg("e2e_failure_modes.py",    "what a killed run leaves behind"),
    leg("e2e_concurrent_runs.py",  "two runs of one table cannot collide",
        proves={"guard.bulk-vs-bulk": ("pg",)}),
    leg("e2e_replace_hazards.py",  "replace never publishes a partial table"),
    leg("e2e_state_contract.py",   "_apitap_state means one thing in both lanes", argv=["pg"],
        proves={"state.cross-lane-refusal": ("pg",)}),
    leg("e2e_state_contract.py",   "the same contract, asked of MySQL", argv=["my"],
        proves={"state.cross-lane-refusal": ("my",)}),
    leg("e2e_state_contract.py",   "the same contract, asked of ClickHouse", argv=["ch"],
        proves={"state.cross-lane-refusal": ("ch",)}),
    leg("e2e_state_contract.py",   "the same contract, asked of Iceberg", {"iceberg"}, ["ice"],
        proves={"state.cross-lane-refusal": ("ice",)}),
    leg("e2e_long_names.py",       "a name at the identifier limit is safe"),
    leg("e2e_url_errors.py",       "bad URLs fail at probe, not mid-copy"),
    leg("e2e_progress.py",         "the progress record says what it means"),
    leg("e2e_read.py",             "read() -> Arrow/polars, typed end to end"),
    leg("e2e_savepoint.py",        "a streamed savepoint rolls back for real"),
    leg("e2e_http_deadline.py",    "HTTP deadlines bound a stuck destination"),

    leg("e2e_logbased.py",         "Postgres CDC: every operation the WAL saw",
        proves={"truncate.reaches-dest": ("pg-src",)}),
    leg("e2e_logbased_dests.py",   "the same drain into ClickHouse", argv=["ch"]),
    leg("e2e_logbased_dests.py",   "the same drain into MySQL", argv=["my"]),
    leg("e2e_logbased_dests.py",   "the same drain into Iceberg", {"iceberg"}, ["ice"]),
    leg("e2e_logbased_multi.py",   "many tables share ONE replication slot"),
    leg("e2e_cdc_types.py",        "bootstrap and drain agree on every type"),
    leg("e2e_cdc_retention.py",    "a schedule paused past retention is refused"),
    leg("e2e_toast_rekey.py",      "a key-changing UPDATE keeps its TOAST cols",
        proves={"changelog.rekey-toast": ("ch",), "leg.e2e_toast_rekey": (_claims.LEG_ENGINE,)}),
    leg("e2e_partitioned.py",      "a partitioned table replicates at all"),
    leg("e2e_relayout.py",         "one window never spans a source table's column change"),
    leg("e2e_sigterm.py",          "SIGTERM lands the window in flight",
        proves={"graceful.stop-releases-lock": ("ch(pg-src)",)}),
    leg("e2e_sigterm_my.py",       "the same, on the MySQL lane",
        proves={"graceful.stop-releases-lock": ("ch(my-src)",)}),

    leg("e2e_mysql84.py",          "MySQL 8.4 both ways", {"mysql84"},
        proves={"truncate.reaches-dest": ("my84-src",), "truncate.only-window": ("my84-src",)}),
    leg("e2e_mariadb_cdc.py",      "MariaDB binlog as a CDC source", {"mariadb"},
        proves={"truncate.reaches-dest": ("maria-src",), "truncate.only-window": ("maria-src",)}),
    leg("e2e_changelog_replay.py", "a replayed changelog window is not appended twice", {"mariadb"},
        proves={"changelog.replay-not-doubled": ("ch",), "changelog.group-replay": ("ch",),
                "changelog.seq-continuation": ("ch",), "changelog.rewind-refused": ("ch",)}),
    leg("e2e_cdc_guard.py",        "a drain and a bulk run refuse each other",
        proves={"guard.drain-vs-bulk": ("ch", "pg"), "guard.drain-vs-drain": ("ch", "pg")}),
    leg("e2e_bootstrap_lock.py",   "a bootstrap keeps the drain's lock to its last statement", argv=["pg"],
        proves={"bootstrap.keeps-lock": ("pg",), "guard.drain-vs-drain": ("pg",)}),
    leg("e2e_bootstrap_lock.py",   "a MySQL-source bootstrap keeps the drain's lock", {"mariadb"}, ["my"],
        proves={"bootstrap.keeps-lock": ("my",), "guard.drain-vs-drain": ("my",)}),
    leg("e2e_cdc_lease.py",        "a killed drain's lock clears itself",
        proves={"lease.killed-drain-self-heals": ("ch",), "lease.live-never-collected": ("ch",),
                "guard.no-lease-no-collect": ("ch",)}),
    leg("e2e_cdc_evict_ch.py",     "an evicted ClickHouse drain stays evicted", {"mariadb"},
        proves={"check.evicted-stops-within-statement": ("ch",), "ch.lease-survives-ttl-merge": ("ch",),
                "lease.killed-drain-self-heals": ("ch",)}),
    leg("e2e_cdc_fence_my.py",     "the MySQL lease, asked of the MySQL server",
        proves={"fence.evicted-writes-nothing": ("my",), "lease.killed-drain-self-heals": ("my",),
                "lease.live-never-collected": ("my",), "keeper.skips-own-held-row": ("my",),
                "collect.claim-then-crash": ("my",)}),
    leg("e2e_my_gtid_dest.py",     "CDC into a GTID-enforced MySQL", {"my-gtid"},
        proves={"my.gtid-destination": ("my-gtid",)}),
    leg("e2e_cdc_fence.py",        "an evicted drain writes nothing more",
        proves={"fence.evicted-writes-nothing": ("pg",), "keeper.skips-own-held-row": ("pg",),
                "lease.killed-drain-self-heals": ("pg",), "lease.live-never-collected": ("pg",)}),
    leg("e2e_cdc_apply_orphan.py", "a drain that loses its source joins its apply before letting go",
        {"cpu>0.6"}, proves={"cdc.apply-joined-on-error": ("pg",)}),
    leg("e2e_slots.py",            "slots=N: each group holds its own tenure",
        proves={"slots.groups-independent": ("pg",)}),
    leg("e2e_slots_bootstrap_serial.py", "a slots=N first run bootstraps one table at a time across its groups"),
    leg("e2e_my_liveness.py",      "a dead binlog peer is noticed"),

    leg("e2e_ch_source.py",        "ClickHouse -> ClickHouse, RowBinary relayed"),
    leg("e2e_ch_cluster.py",       "a replicated destination is refused, not scattered", {"ch-cluster"}),
    leg("e2e_ch_body_cap.py",      "APITAP_CH_MAX_BODY for proxied ClickHouse", {"ch-proxy"}),
    leg("e2e_changelog_ch.py",     "changelog=True on ClickHouse"),
    leg("e2e_changelog_my.py",     "changelog=True on MySQL"),

    leg("e2e_tls.py",              "Postgres TLS, verified not just offered", {"tls-pg"}),
    leg("e2e_tls_mysql.py",        "MySQL TLS, same", {"tls-my"}),

    leg("e2e_review_gate.py",      "the findings of the 0.42.0 review, as proofs"),

    leg("e2e_guard_matrix.py",     "the guard asks Postgres the same questions", argv=["pg"],
        proves={"guard.drain-vs-bulk": ("pg",), "guard.no-lease-no-collect": ("pg",),
                "collect.claim-then-crash": ("pg",)}),
    leg("e2e_guard_matrix.py",     "the guard asks MySQL the same questions", argv=["my"],
        proves={"guard.bulk-vs-bulk": ("my",), "guard.drain-vs-bulk": ("my",),
                "guard.no-lease-no-collect": ("my",), "collect.claim-then-crash": ("my",)}),
    leg("e2e_guard_matrix.py",     "the guard asks ClickHouse the same questions", argv=["ch"],
        proves={"guard.bulk-vs-bulk": ("ch",), "guard.drain-vs-bulk": ("ch",),
                "guard.no-lease-no-collect": ("ch",), "collect.claim-then-crash": ("ch",)}),
    leg("e2e_guard_matrix.py",     "the guard asks S3 (MinIO) the same questions", {"iceberg"}, ["s3"],
        proves={"guard.bulk-vs-bulk": ("s3",)}),
    leg("e2e_guard_matrix.py",     "the guard asks Iceberg the same questions", {"iceberg"}, ["ice"],
        proves={"guard.bulk-vs-bulk": ("ice",)}),

    leg("e2e_bq_cdc.py",           "CDC into BigQuery via staging + MERGE", {"bq"},
        proves={"bq.replica-one-row-per-key": ("bq",), "leg.e2e_bq_cdc": (_claims.LEG_ENGINE,)}),
    leg("e2e_toast_rekey.py",      "a key-changing UPDATE keeps its TOAST cols, into BigQuery", {"bq"},
        env={"DESTS": "bq"}, proves={"bq.replica-rekey-toast": ("bq",)}),
    leg("e2e_state_contract.py",   "the state contract, asked of BigQuery", {"bq"}, ["bq"],
        proves={"state.cross-lane-refusal": ("bq",)}),
    leg("e2e_bq_guard.py",         "a BigQuery bulk run meets a drain's announcement", {"bq"},
        proves={"bq.bulk-meets-cdc-lock": ("bq",), "guard.no-lease-no-collect": ("bq",)}),
    leg("e2e_guard_matrix.py",     "the guard asks BigQuery the same questions", {"bq"}, ["bq"],
        proves={"guard.bulk-vs-bulk": ("bq",), "guard.drain-vs-bulk": ("bq",),
                "guard.drain-vs-drain": ("bq",),
                "collect.claim-then-crash": ("bq",)}),
    leg("e2e_cdc_lease_bq.py",     "a BigQuery drain's lease and fence, asked of BigQuery", {"bq", "mariadb"},
        proves={"lease.killed-drain-self-heals": ("bq",), "lease.live-never-collected": ("bq",),
                "guard.no-lease-no-collect": ("bq",), "fence.evicted-writes-nothing": ("bq",)}),
    leg("e2e_bq_multi_drain.py",   "four drains in one dataset, and a transaction past the TTL", {"bq"},
        proves={"bq.multi-drain-one-dataset": ("bq",)}),
    leg("e2e_bq_state_compact.py", "a state compaction never erases a row a sibling committed", {"bq"},
        proves={"bq.multi-drain-one-dataset": ("bq",)}),
    leg("e2e_bq_readback_pages.py", "D3: a changelog's masked readback past one BigQuery page", {"bq"}),
    leg("e2e_bq_empty_bootstrap.py", "D4: a CDC bootstrap of an empty table creates its BigQuery target", {"bq"}),
    leg("e2e_my_cdc_dests.py",     "D8: MySQL binary columns land BYTES in BigQuery, bulk and binlog",
        {"bq"}, argv=["bq"]),
    leg("e2e_bq_numeric.py",       "an unconstrained Postgres numeric lands exact, BIGNUMERIC, in BigQuery", {"bq"}),
    leg("e2e_bq_job_retry.py",     "a BigQuery bulk job that finished with a transient error runs again as a new job", {"bq"}),
    leg("e2e_bq_bytes.py",         "a Postgres bytea lands BYTES in BigQuery on either lane, bulk and WAL", {"bq"}),
    leg("e2e_bq_bool_lanes.py",    "N19: a Postgres boolean is BOOL in BigQuery on either lane", {"bq"}),
    leg("e2e_bq_cluster_keys.py",  "R22: the CDC bootstrap clusters only on columns BigQuery can cluster", {"bq"}),
    leg("e2e_bq_state_dml.py",     "D19: bulk state rows spend no load job on _apitap_state", {"bq"}),
    leg("e2e_cdc_lease_bq.py",     "a 0.56.0 BigQuery victim beside this collector: the residual",
        {"bq", "mariadb", "wheel-0560"}, ["0560"], proves={"compat.bq-0560-victim": ("bq@0560",)}),
    leg("e2e_changelog_replay.py", "a replayed changelog window is not appended twice, on BigQuery",
        {"bq", "mariadb"}, ["bq"],
        proves={"changelog.replay-not-doubled": ("bq",), "changelog.group-replay": ("bq",),
                "changelog.seq-continuation": ("bq",)}),

    leg("e2e_rolling_upgrade.py",  "0.55.1 beside this release, Postgres", {"wheel-0551"}, ["0551", "pg"],
        proves={"compat.old-bulk-refused-by-new-drain": ("pg@0551",),
                "compat.new-drain-refused-by-old-bulk": ("pg@0551",),
                "compat.old-drain-writes-nothing": ("pg@0551",),
                "compat.rollback-leaks": ("pg@0551",)}),
    leg("e2e_rolling_upgrade.py",  "0.55.1 beside this release, ClickHouse", {"wheel-0551"}, ["0551", "ch"],
        proves={"compat.old-bulk-refused-by-new-drain": ("ch@0551",),
                "compat.new-drain-refused-by-old-bulk": ("ch@0551",)}),
    leg("e2e_rolling_upgrade.py",  "0.55.1 beside this release, BigQuery", {"wheel-0551", "bq"}, ["0551", "bq"],
        proves={"compat.old-bulk-refused-by-new-drain": ("bq@0551",),
                "compat.new-drain-refused-by-old-bulk": ("bq@0551",)}),
    leg("e2e_changelog_upgrade.py", "0.55.1 straight to this release keeps a changelog's order",
        {"wheel-0551", "mariadb"}, ["ch"], proves={"changelog.upgrade-stamp-boundary": ("ch",)}),
    leg("e2e_changelog_upgrade.py", "the same, into BigQuery",
        {"wheel-0551", "mariadb", "bq"}, ["bq"], proves={"changelog.upgrade-stamp-boundary": ("bq",)}),
    leg("e2e_rolling_upgrade.py",  "0.56.0 beside this release, Postgres", {"wheel-0560"}, ["0560", "pg"],
        proves={"compat.old-bulk-refused-by-new-drain": ("pg@0560",)}),
    leg("e2e_rolling_upgrade.py",  "0.56.0 beside this release, ClickHouse", {"wheel-0560"}, ["0560", "ch"],
        proves={"compat.old-bulk-refused-by-new-drain": ("ch@0560",)}),
    leg("e2e_rolling_upgrade.py",  "0.56.0 beside this release, BigQuery", {"wheel-0560", "bq"}, ["0560", "bq"],
        proves={"compat.old-bulk-refused-by-new-drain": ("bq@0560",)}),
    leg("e2e_changelog_bq.py",     "changelog=True on BigQuery", {"bq"},
        proves={"bq.job-identity": ("bq",), "leg.e2e_changelog_bq": (_claims.LEG_ENGINE,)}),
    leg("e2e_changelog_group.py",  "changelog partition/order overrides", {"bq"}),
    leg("e2e_changelog_percolumn.py", "per-column changelog config", {"bq"}),

    leg("e2e_parquet_capped.py",   "parquet pipes fit the cage they are planned into",
        {"iceberg", "cores>=4"},
        proves={"memory.parquet-fits-cage": ("s3",),
                "leg.e2e_parquet_capped": (_claims.LEG_ENGINE,)}),
    leg("e2e_to_parquet_memory.py", "Reader.to_parquet() stays under the memory gate in the 256 MB cage",
        {"cores>=4"},
        proves={"leg.e2e_to_parquet_memory": (_claims.LEG_ENGINE,)}),
    leg("e2e_iceberg_merge_capped.py", "an Iceberg merge delta does not grow memory",
        {"iceberg"},
        proves={"memory.iceberg-merge-flat": ("ice",),
                "leg.e2e_iceberg_merge_capped": (_claims.LEG_ENGINE,)}),

    leg("e2e_worker_cancel.py", "a failed worker stops its siblings before staging is swept",
        argv=["pg"], proves={"bulk.sibling-cancel": ("pg",)}),
    leg("e2e_worker_cancel.py", "the same, into ClickHouse",
        argv=["ch"], proves={"bulk.sibling-cancel": ("ch",)}),
    leg("e2e_worker_cancel.py", "the same, into S3 (MinIO)", {"iceberg"}, ["s3"],
        proves={"bulk.sibling-cancel": ("s3",)}),
    leg("e2e_worker_cancel.py", "the same, into BigQuery", {"bq"}, ["bq"],
        proves={"bulk.sibling-cancel": ("bq",)}),
    leg("e2e_worker_cancel.py", "the same, into MySQL", argv=["my"],
        proves={"bulk.sibling-cancel": ("my",)}),

    leg("e2e_fk_guard.py",         "a destination FK into a group is refused before any row moves"),
    leg("e2e_my_charset_guard.py", "a non-UTF-8 string column is refused before a CDC run", {"mariadb"}),
    leg("e2e_myengine_commit.py",  "a MyISAM transaction ends on its QUERY COMMIT", {"mariadb"}),
    leg("e2e_tx_cap.py",           "a Postgres transaction past the byte cap spills to disk and lands whole (after-commit and streamed, ch, ch tombstone, pg); changelog still refuses"),
    leg("e2e_half_open.py",        "a frozen source fails the drain in its silence budget; the next run recovers"),
    leg("e2e_two_destinations.py", "one source, two destinations: each resumes its own slot"),
    leg("e2e_cdc_progress.py",     "a Postgres drain reports rows while it runs"),
    leg("e2e_ch_insert_only.py",   "a Replacing destination takes the tombstone path, FINAL exact"),
    leg("e2e_ch_append_skip_index.py", "a ClickHouse append lands in a table with a skip index and a projection"),
    leg("e2e_ch_tombstone_sort_key.py", "a Replacing destination whose ORDER BY is not the key never takes the tombstone path"),
    leg("e2e_ch_tombstone_upgrade.py", "a table 0.62.x filled with versions reads back its newest one after the upgrade", {"wheel-0621"}),
    leg("e2e_text_source_order_by.py", "a CSV from GitHub lands in ClickHouse with order_by= on one of its columns"),
    leg("e2e_pg_ch_binary_types.py", "a PG→CH table binary pgoutput cannot render drains on text"),
    leg("e2e_read_pg_types.py",    "read() of PG types without a send decoder equals the server's ::text"),
    leg("e2e_pg_url_planes.py",    "read() and the walsender dial the server the URL resolves to"),
    leg("e2e_parallel_apply_barrier.py", "parallel apply treats truncate/masked windows as barriers"),
    leg("e2e_ch_residue_crash.py", "a CH residue op cut between DELETE and INSERT replays exact"),
    leg("e2e_group_member_ahead.py", "a group member already past a window does not apply it again"),
    leg("e2e_pg_deferred_key_swap.py", "a DEFERRABLE-key swap keeps both rows"),
    leg("e2e_ch_lb_504.py",        "an LB 504 after a forwarded EXCHANGE never republishes old data"),
    leg("e2e_ch_flipped_race.py",  "a CH first run that loses the race refuses; the peer keeps its table"),
    leg("e2e_ch_drop_after_publish.py", "a CH staging DROP refused after the publish never re-lands the delta"),
    leg("e2e_ch_replace_big_drop.py", "a ClickHouse replace publishes and cleans up past max_table_size_to_drop"),
    leg("e2e_refusal_leaves_nothing.py", "a run refused after its announcement leaves no staging behind"),
    leg("e2e_ice_unsigned_cursor.py", "an Iceberg append on a BIGINT UNSIGNED cursor resumes after run 1", {"iceberg"}),
    leg("e2e_ice_null_cursor_group.py", "an Iceberg append bootstraps its watermark past an all-NULL cursor row group", {"iceberg"}),
    leg("e2e_ice_required_null.py",  "a NULL never lands in a REQUIRED Iceberg field", {"iceberg"}),
    leg("e2e_ice_late_commit.py",  "a failure after an ambiguous Iceberg commit never sweeps what a late commit lands", {"iceberg"}),
    leg("e2e_ice_commit_redirect.py", "an Iceberg commit answered with a redirect never counts as committed", {"iceberg"}),
    leg("e2e_ice_idle_merge.py",   "an idle Iceberg merge moves 0 rows and commits nothing; boundary changes still land", {"iceberg"}),
    leg("e2e_ice_idle_state.py",   "an idle Iceberg append after a replace stores its bootstrapped watermark", {"iceberg"}),
    leg("e2e_ice_failed_first_run.py", "a first Iceberg run that fails before its commit leaves no table behind", {"iceberg"}),
    leg("e2e_ice_commit_orphans.py", "a refused or conflicted Iceberg commit attempt leaves no metadata objects behind", {"iceberg"}),
    leg("e2e_ice_int_encoding.py", "int_encoding=delta on an iceberg:// URL writes DELTA pages; the default never does", {"iceberg"}),
    leg("e2e_ice_cloud_catalogs.py", "AWS S3 Tables & Glue SigV4 + vended S3 creds, and GCP BigLake gs:// + RSA JWT OAuth2 + vended GCS tokens across replace/append/merge/log_based", {"iceberg"}),
    leg("e2e_ice_prod_cdc.py", "Production-grade Iceberg CDC: auto schema evolution, composite PK equality deletes, 1-commit batched multi-window drains, manifest column bounds, and smooth replace progress", {"iceberg"}),
    leg("e2e_pg_ctid_replace_concurrent.py", "a ctid-split replace and read() see one table state while rows are being inserted", {"iceberg"}),
    leg("e2e_s3_publish_faults.py", "an S3 publish fault leaves a readable table and no lock", {"iceberg"}),
    leg("e2e_s3_nested_sweep.py",    "an S3 publish sweeps only its own table directory, never one nested under it", {"iceberg"}),
    leg("e2e_parquet_pg_time.py",     "a Postgres time column never lands in parquet as raw binary", {"iceberg"}),
    leg("e2e_my_replace_fk.py",    "a MySQL replace into an FK-referenced table is refused before the load"),
    leg("e2e_my_lossy_replace.py",   "a replace into a MySQL table refuses to drop what only that table has"),
    leg("e2e_my_cdc_dests.py",     "MySQL CDC bytes and instants land as the source holds them, into Postgres", argv=["pg"]),
    leg("e2e_my_cdc_dests.py",     "MySQL CDC spells a DECIMAL as the bulk load does, into ClickHouse", argv=["ch"]),
    leg("e2e_my_cdc_dests.py",     "MySQL CDC bytes, instants, decimals, text PK and TRUNCATE land exact in Iceberg", {"iceberg"}, argv=["ice"]),
    leg("e2e_my_partial_dates.py", "a MySQL/MariaDB partial date is refused by the bulk load", {"mariadb"}),
    leg("e2e_ch_alter_type.py",    "a column that changes number class mid-CDC never lands as reinterpreted bits"),
    leg("e2e_my_sink_warnings.py",    "a MySQL destination never publishes rows LOAD DATA dropped or changed"),
    leg("e2e_my_year_zero.py",       "a mysql -> mysql copy keeps the zero YEAR as 0000"),
    leg("e2e_my_latin1_long_key.py", "a mysql -> mysql replace copies a long latin1 key the source indexes fine"),
    leg("e2e_my_slow_source.py",     "a MySQL load survives a source slower than net_read_timeout"),
    leg("e2e_my_wide_varchars.py",   "a pg -> mysql copy of wide varchars fits MySQL's row"),
    leg("e2e_pg_quiet_stream.py",    "a quiet replication stream is asked for a keepalive instead of being called dead"),
    leg("e2e_to_parquet_budget.py",  "to_parquet sizes its row groups from the engine's memory limit"),
    leg("e2e_to_polars_2gib_column.py", "to_polars() reads a text column larger than 2 GiB"),
    leg("e2e_pg_search_path.py",      "an unqualified Postgres destination stays in the schema it lives in"),
    leg("e2e_pg_parallel_snapshot.py", "a parallel Postgres read sees one table state"),
    leg("e2e_ch_body_cut.py",         "a ClickHouse 200 whose body never arrives fails the run"),
    leg("e2e_ch_replace_lossy.py",    "a ClickHouse replace without engine= never strips the table it replaces"),
    leg("e2e_ch_profile_limits.py",   "a ClickHouse profile that shortens answers cannot shorten a transfer"),
    leg("e2e_ch_source_u64.py",       "a parallel ClickHouse read on a UInt64 cursor past i64::MAX reads every row"),
    leg("e2e_my_binlog_format.py",    "MySQL CDC under binlog_checksum=NONE; a STATEMENT writer is refused"),
    leg("e2e_pg_mixed_case_pk.py",    "Postgres CDC of a mixed-case table keyed with INCLUDE columns"),
    leg("e2e_pg_state_schema.py",     "Postgres CDC state lives in the destination's schema"),
    leg("e2e_ice_toast_refetch.py",   "an Iceberg CDC drain refetches TOAST holes through the primary key", {"iceberg"}),
    leg("e2e_my_require_pk.py",       "a MySQL destination with sql_require_primary_key=ON takes every lane"),
    leg("e2e_my_del_reinsert.py",     "a key deleted and re-inserted in one window applies to a MySQL destination"),
    leg("e2e_my_ci_key_change.py",   "a key change that only changes case never wedges a MySQL -> MySQL lane"),
    leg("e2e_my_fk_cascade.py",      "MySQL CDC refuses a tracked table whose rows a foreign key cascade changes"),
    leg("e2e_pg_snapshot_idle.py",    "a parallel Postgres read survives idle_in_transaction_session_timeout"),
    leg("e2e_pg_cdc_snapshot_idle.py", "a Postgres CDC bootstrap survives idle_in_transaction_session_timeout"),
    leg("e2e_pg_char_key_residue.py", "a char(n) key on the Postgres CDC residue path matches its row"),
    leg("e2e_masked_then_delete.py",  "a masked update whose key the window deletes never wedges a Postgres destination", argv=["pg"]),
    leg("e2e_masked_then_delete.py",  "the same, into MySQL", argv=["my"]),
    leg("e2e_my_composite_cursor.py", "an append without cursor= never auto-picks part of a composite key"),
    leg("e2e_ch_tz_cursor.py",        "a ClickHouse-source DateTime cursor with its own time zone resumes exactly"),
    leg("e2e_ch_sort_key_cursor.py", "a ClickHouse append without cursor= never auto-picks a sorting-key column"),
    leg("e2e_ch_replace_sort_key.py", "a ch -> ch replace orders the new table by the source's sorting key"),
    leg("e2e_ch_order_by_per_table.py", "a multi-table run into ClickHouse orders each table by its own order_by entry"),
    leg("e2e_ch_changelog_mass_mask.py", "a ClickHouse changelog window with thousands of masked rows applies"),
    leg("e2e_ch_changelog_ext_key.py", "a changelog keeps the value an earlier update in the window set on an out-of-line key"),
    leg("e2e_ch_journal_window.py",  "a ClickHouse residue journal entry is only reused by its own op"),
    leg("e2e_ch_journal_upgrade.py",  "a residue journal row that 0.62.0 wrote still recovers its op", {"wheel-0620"}),
    leg("e2e_pg_other_slots.py",     "a run names the other inactive apitap slots holding WAL for its tables"),
    leg("e2e_my_auth_plugin.py",     "a MySQL user on an unspoken auth plugin is told how to fix it", {"mariadb"}),
    leg("e2e_my_local_infile_off.py", "a MySQL destination with local_infile=OFF fails fast and names the fix"),
    leg("e2e_my_load_killed.py",     "a MySQL load whose LOAD DATA is killed or loses its staging table ends with an error, no hang"),
    leg("e2e_my_lower_case_names.py", "MySQL CDC with lower_case_table_names=1 follows a mixed-case table"),
    leg("e2e_my_partition_ddl.py",   "MySQL CDC refuses a DDL that removes tracked rows without row events"),
    leg("e2e_my_ch_bootstrap_order.py", "a MySQL CDC bootstrap into ClickHouse orders the table by its key"),
    leg("e2e_my_table_id_reuse.py",  "MySQL CDC never applies an untracked table's rows to a tracked one after a restart"),
    leg("e2e_read_pushdown.py",      "read().lazy() pushdown returns exactly the rows polars keeps, Postgres", argv=["pg"]),
    leg("e2e_read_pushdown.py",      "read().lazy() pushdown returns exactly the rows polars keeps, MySQL", argv=["my"]),
    leg("e2e_my_time_fraction.py",   "MySQL CDC carries negative fractional TIME as the server holds it", argv=["my"]),
    leg("e2e_my_time_fraction.py",   "MariaDB CDC carries negative fractional TIME as the server holds it", {"mariadb"}, ["maria"]),
    leg("e2e_ch_schema_listing.py",  "schema= on a ClickHouse source moves every user table"),
    leg("e2e_pg_residue_typmod.py",  "a Postgres CDC residue write never truncates a value to fit the column"),
    leg("e2e_pg_nonowner_drain.py",  "a Postgres CDC drain runs as a role that does not own the publication"),
    leg("e2e_pg_recreated_table.py", "a Postgres CDC drain refuses a tracked table that was dropped and recreated"),
    leg("e2e_pg_replaced_hub.py",    "a CDC drain refuses a source table a replace swapped under it"),
    leg("e2e_pg_binary_historic.py", "a ClickHouse CDC lane survives an enum column altered to text mid-backlog"),
    leg("e2e_github_crawl_moves.py", "a github+api crawl survives an issue updated while it is being read"),
    leg("e2e_pg_generated_cdc.py",   "a STORED generated column never lands NULL or stale through CDC", {"pg18"}),
    leg("e2e_my_ch_odd_pk_names.py", "a MySQL -> ClickHouse CDC bootstrap orders by a key with any legal name"),
    leg("e2e_changelog_order_by_dict.py", "a changelog group takes a per-table order_by dict that names its meta columns"),
    leg("e2e_my_replace_twice.py",   "a MySQL replace refuses only what the user added, never what apitap or the server did"),
    leg("e2e_append_null_cursor.py", "an append onto rows whose cursor is NULL everywhere never lands them twice"),
    leg("e2e_ch_nullable_sort_col.py", "a ch -> ch copy keyed on a Nullable source column lands exact, or fails on a NULL"),
    leg("e2e_my_ddl_spellings.py",   "MySQL CDC refuses the row-removing DDL whatever way it is spelled", argv=["mysql"]),
    leg("e2e_my_ddl_spellings.py",   "MariaDB CDC refuses the row-removing DDL whatever way it is spelled", {"mariadb"}, ["maria"]),
    leg("e2e_pg_rename_away.py",     "a Postgres CDC drain never drops a tracked table's changes made under another name"),
    leg("e2e_ch_journal_legacy_window.py", "a 0.62.0 residue journal key is only reused by the window it was written for", {"wheel-0620"}),
    leg("e2e_read_huge_numeric.py",  "read() of a NUMERIC wider than 76 digits returns its values, never tiny floats"),
    leg("e2e_read_duckdb.py",       "DuckDB joins two apitap.read() streams (pg x my) with pyarrow unimportable, equal to the servers' answer"),
    leg("e2e_read_parallel_clamp.py", "an explicit read() parallel past the memory limit is clamped with a note, never OOM-killed"),
    leg("e2e_read_where.py",        "read(where=) filters on the server exactly on parallel spans, and refuses what is not one expression"),
    leg("e2e_sql_join.py",          "apitap.sql() joins Postgres x MySQL and aggregates exactly in Rust; v1 refuses what it does not run"),
    leg("e2e_sql_github.py",        "apitap.sql() joins github+api issues with Postgres, the GitHub WHERE evaluated in Rust"),
    leg("e2e_sql_live.py",          "apitap.sql(mode='log_based'): an aggregate view moved by the WAL's old+new images equals Postgres"),
    leg("e2e_sql_live_join.py",     "apitap.sql(mode='log_based') over a Postgres x MySQL join: both streams move the view, equal to a recompute"),
    leg("e2e_sql_snapshot.py",      "apitap.sql(): every pass of a multi-pass join reads one Postgres snapshot, exact under concurrent updates"),
    leg("e2e_sql_tpch.py",          "apitap.sql(): all 22 TPC-H queries across Postgres + MySQL equal DuckDB's answers"),
    leg("e2e_sql_bounded.py",       "apitap.sql() at 0.5 core / 256 MiB: TPC-H Q13 peaks <= 240 MiB, Q1's socket memory within its reserved receive buffers"),
    leg("e2e_sql_shapes.py",        "apitap.sql(): shapes TPC-H does not cover give the known answer or a named refusal"),
    # Round P (W1 production round): each a RED-first leg, against the servers.
    leg("e2e_sql_limit.py",         "apitap.sql(): a plain SELECT … LIMIT n stops reading at n rows; WHERE + LIMIT too"),
    leg("e2e_sql_topn.py",          "apitap.sql(): ORDER BY … LIMIT n keeps n rows (0.5 core / 256 MiB), too many refused up front"),
    leg("e2e_sql_collation.py",     "apitap.sql(): GROUP BY / DISTINCT fold as the column's collation does (citext, MySQL _ci)"),
    leg("e2e_sql_live_recreate.py", "an incremental view over a recreated table is refused by name, and an inet group key moves"),
    leg("e2e_cdc_type_spelling.py", "log_based: every type spells the same in bootstrap and stream, any role; typed keys hit their rows"),
    leg("e2e_sql_type_order.py",    "apitap.sql(): a type held as its text form is exact against the server or refused by name, every use"),
    leg("e2e_sql_probe_count.py",   "apitap.sql(): headroom asked once a statement; collations skipped only when no text column is reachable"),
    leg("e2e_sql_nulls.py",         "apitap.sql(): NULLs sort where their source sorts them; NULLS FIRST/LAST honoured"),
    leg("e2e_sql_order_locale.py",  "apitap.sql(): ORDER BY text under a locale equals the server or is refused, ASC and DESC"),
    leg("e2e_sql_pad_order.py",     "apitap.sql(): padded text (bpchar, MySQL PAD SPACE) compares as its own server does"),
    leg("e2e_sql_minmax_text.py",   "apitap.sql(): MIN/MAX of text under a byte collation, refused by name under any other"),
    leg("e2e_sql_minmax_dates.py",  "apitap.sql(): MIN/MAX of dates and timestamps equal the server's"),
    leg("e2e_sql_date_buckets.py",  "apitap.sql(): EXTRACT / date_trunc keys per source dialect; non-UTC timestamptz refused"),
    leg("e2e_sql_pool_wait.py",     "apitap.sql(): a statement waits for a busy server's connection, then answers"),
    leg("e2e_sql_pool_many.py",     "apitap.sql(): ten statements on a tight role: each exact or refused by name, none wrong"),
    leg("e2e_sql_pool_low.py",      "apitap.sql(): one or two free connections: exact, or the named one-connection refusal"),
    leg("e2e_sql_live_upgrade.py",  "an incremental view built by the previous wheel keeps its slot after the upgrade", {"old-pkg"}),
    leg("e2e_sql_live_drain.py",    "an incremental view drains 500K change images inside a 256 MiB cage (Postgres, MySQL)"),
    leg("e2e_txcap_cage.py",        "one big transaction at 256 MiB: a view and pg->ch CDC land exact or refuse by name, never exit 137"),
    leg("e2e_changelog_key_move.py", "key moves through changelog bodies (views, changelog=True to ClickHouse), masked and not, equal the server"),
    leg("e2e_env_knobs.py",         "every numeric APITAP_* knob set to junk is refused by name at every entry"),
    leg("e2e_ch_toast_burst.py",    "CDC into ClickHouse: unchanged-TOAST updates apply fast, progress counts them"),
    leg("e2e_pg_identity_nonkey.py", "a Postgres merge and CDC apply land in a table whose ALWAYS identity is not its key", {"pg18"}),
    leg("e2e_pg_bytea_escape.py",    "a Postgres CDC drain reads bytea as hex whatever bytea_output the server sets"),
    leg("e2e_my_cdc_hardening.py",   "MySQL 8.4 tagged-GTID transactions drain", argv=["tagged"]),
    leg("e2e_my_cdc_hardening.py",   "a commented MySQL TRUNCATE reaches the destination", argv=["truncate"]),
    leg("e2e_my_cdc_hardening.py",   "a MySQL transaction past APITAP_TX_BUF_BYTES spills to disk and lands whole; changelog still refuses", argv=["txcap"]),
    leg("e2e_my_cdc_hardening.py",   "MySQL state keys are case-sensitive", argv=["state"]),
    leg("e2e_my_cdc_hardening.py",   "MySQL CDC enum labels carry the source bytes", argv=["enum"]),
    leg("e2e_my_cdc_hardening.py",  "a MySQL table dropped after its writes names the recovery", argv=["dropped"]),
    leg("e2e_ch_hardening.py",       "a ClickHouse DateTime64(9) keeps its nanoseconds", argv=["dt64"]),
    leg("e2e_ch_hardening.py",       "a ClickHouse String cursor watermark is stored raw", argv=["cursor"]),
    leg("e2e_ch_hardening.py",  "a ClickHouse state write outranks a row stamped by a clock running ahead", argv=["clock"]),
    leg("e2e_pg_hardening.py",       "a Postgres replace keeps NOT NULL columns", argv=["notnull"]),
    leg("e2e_pg_hardening.py",       "a Postgres replace keeps FOR TABLE publication membership", argv=["pub"]),
    leg("e2e_pg_hardening.py",       "a parallel Postgres read copies NULL-cursor rows", argv=["nullcursor"]),
    leg("e2e_pg_restore_ddl.py",     "a Postgres replace restores every DDL statement it can, even when one fails"),
    leg("e2e_pg_identity_generated.py", "a Postgres append and merge land in a table with identity and generated columns"),
    leg("e2e_null_cursor_spans.py",  "a parallel MySQL read copies NULL-cursor rows"),
    leg("e2e_ch_null_cursor_parallel.py", "a parallel read into ClickHouse never drops NULL-cursor rows"),
    leg("e2e_pg_hardening.py",       "numeric with a negative or oversized scale lands in a Decimal that holds it", argv=["negscale"]),
    leg("e2e_pg_hardening.py",       "a Postgres destination name past 63 bytes is refused", argv=["longname"]),
    leg("e2e_pg_hardening.py",      "a Postgres replace into a referenced table is refused before the load", argv=["fkref"]),
    leg("e2e_pg_hardening.py",      "every Postgres pool socket carries TCP keepalive", argv=["keepalive"]),
    leg("e2e_pg_hardening.py",      "a failed mode group keeps the report of the groups that landed", argv=["multigroup"]),
    leg("e2e_my_tls_ca.py",         "the fast MySQL plane verifies against ssl-ca= (a private CA)"),
    leg("e2e_pg_cdc_hardening.py",  "Postgres CDC takes an unchanged out-of-line key from the old image", argv=["toastpk"]),
    leg("e2e_pg_cdc_hardening.py",  "an open streamed transaction does not hold a Postgres CDC one-shot", argv=["openstream"]),
    leg("e2e_pg_cdc_hardening.py",  "a TOAST refetch behind a lock gives up instead of waiting", argv=["lockwait"]),
    leg("e2e_pg_cdc_hardening.py",  "a masked update of a row missing at a Postgres destination is refused", argv=["missingpg"]),
    leg("e2e_pg_cdc_hardening.py",  "a masked update of a row missing at a MySQL destination is refused", argv=["missingmy"]),
    leg("e2e_pg_cdc_hardening.py",  "MySQL CDC keys differing only in case both land", argv=["twinkey"]),
    leg("e2e_s3_hardening.py",       "an S3 prefix holding & publishes and sweeps", argv=["amp"]),
    leg("e2e_s3_hardening.py",      "numeric(2,4) lands exact in S3 parquet", argv=["numeric"]),
    leg("e2e_ice_hardening.py",     "an Iceberg table of format-version 3 is refused", argv=["v3"]),
    leg("e2e_ice_hardening.py",     "numeric(2,4) lands exact in Iceberg", argv=["numeric"]),
    leg("e2e_ice_hardening.py",  "an Iceberg commit refuses a schema evolved during the load", argv=["schema"]),
    leg("e2e_ice_hardening.py",  "an Iceberg table with a void-only partition spec takes appends", argv=["void"]),
    leg("e2e_my_deadline_untracked_tx.py", "a one-shot MySQL drain gets past a large untracked transaction"),
    leg("e2e_ch_legacy_dup_readback.py", "a masked readback on a 0.62.x-shaped table takes the newest live version"),
    leg("e2e_slots_retry_budget.py", "a slots=N retry's bootstrap plans its share of the cage beside the draining siblings"),
    leg("e2e_ch_legacy_tuple_engine.py", "a drain refuses a collapsing engine left ORDER BY tuple() by a 0.62.x bootstrap"),
]


def label_of(l):
    # A row that differs from another only by its env (e2e_toast_rekey.py and
    # its DESTS=bq row) is another leg, and the run's status is keyed by label.
    env = " ".join(f"{k}={v}" for k, v in sorted(l.env.items()))
    return " ".join(x for x in (l.script, " ".join(l.argv), env) if x)


# Uppercase FAILED is only ever a verdict in these legs — checked across all 34
# at the time of writing, the sole other occurrence is inside a module docstring
# (e2e_long_names.py), which is never printed. Lowercase "failed" IS ordinary
# prose ("✓ failed as the topology dictates") so the match is case-sensitive and
# word-bounded.
_VERDICT_FAILED = re.compile(r"\bFAILED\b")


def leg_verdict(returncode, stdout):
    """PASS/FAIL for one leg, and WHY — the whole rule, in one testable place.

    Returncode alone was the rule until 0.55.1, and four changelog legs printed
    their verdict without ever exiting on it: `ok` was computed, FAILED was
    printed, the process exited 0, and the gate recorded PASS. Those four now
    exit properly, but a leg written tomorrow can forget again, so the gate no
    longer trusts the exit code by itself. A leg that SAYS it failed has failed,
    whatever it returns.

    Returns (ok: bool, why: str) — `why` is empty when the two agree.
    """
    said_failed = bool(_VERDICT_FAILED.search(stdout or ""))
    if returncode != 0:
        return False, ""
    if said_failed:
        return False, ("exited 0 but its output says FAILED — the leg is not "
                       "turning its verdict into an exit code")
    return True, ""


def wheel_status(py, want):
    """(ok, why) for an interpreter that must hold apitap==`want` — and must NOT
    be the gate's own install. An upgrade leg run with OLD == NEW compares a
    wheel with itself and passes whatever the code does, so the second check is
    the one that matters."""
    r = subprocess.run([py, "-c", "import apitap,os;print(apitap.__version__);"
                        "print(os.path.dirname(os.path.realpath(apitap.__file__)))"],
                       capture_output=True, text=True)
    got, where = (r.stdout.split() + ["", ""])[:2]
    import apitap as mine
    if r.returncode or got != want:
        return False, f"has apitap {got or '(none)'}, want {want}"
    if where == os.path.dirname(os.path.realpath(mine.__file__)):
        return False, (f"resolves to the gate's own apitap at {where} — an upgrade leg "
                       "would compare a wheel with itself")
    return True, ""


def cgroup_cores():
    """The CPU this process may actually use: the cgroup quota when one is set."""
    q = open("/sys/fs/cgroup/cpu.max").read().split() \
        if os.path.exists("/sys/fs/cgroup/cpu.max") else ["max"]
    return os.cpu_count() if q[0] == "max" else int(q[0]) / int(q[1])


def capabilities():
    """What this box can actually exercise. Reported, never silently assumed."""
    have, why = set(), {}
    running = subprocess.run(["docker", "ps", "--format", "{{.Names}}"],
                             capture_output=True, text=True).stdout.split()
    def need(cap, container, hint):
        if container in running:
            have.add(cap)
        else:
            why[cap] = f"container {container} is not running — {hint}"
    need("mysql84",    "apitap-bench-my84",    "benchmarks/run-server.sh brings it up")
    need("mariadb",    "apitap-bench-mariadb", "benchmarks/run-server.sh brings it up")
    need("ch-cluster", "apitap-bench-ch-a",    "the 2-node ClickHouse + keeper set")
    need("ch-proxy",   "apitap-bench-chproxy", "the body-cap proxy")
    need("tls-pg",     "apitap-tls-pg",        "the TLS-only Postgres")
    need("tls-my",     "apitap-tls-my",        "the TLS-only MySQL")
    need("iceberg",    "apitap-bench-icecat",  "the Iceberg REST catalog + MinIO")
    need("pg18",       "apitap-bench-pg18",
         "docker run -d --name apitap-bench-pg18 -p 127.0.0.1:5547:5432 -e POSTGRES_PASSWORD=bench "
         "-e POSTGRES_DB=apitap_bench_src postgres:18-alpine -c wal_level=logical")
    old_pkg = os.environ.get("APITAP_OLD_PKG")
    if old_pkg and os.path.isdir(os.path.join(old_pkg, "apitap")):
        have.add("old-pkg")
    else:
        why["old-pkg"] = "APITAP_OLD_PKG is unset — point it at a dir holding the previous release's apitap/"
    if os.environ.get("BQ_SA"):
        have.add("bq")
    else:
        why["bq"] = "BQ_SA is unset — export it to the service-account JSON path"

    # The previous releases, for the upgrade and rollback legs. The gate never
    # installs anything: ~/gate-0551-venv and ~/gate-0560-venv are prepared
    # once from PyPI (benchmarks/README.md, "The release gate").
    def need_wheel(cap, env, want):
        py = os.environ.get(env)
        if not py:
            why[cap] = f"{env} is unset — point it at a venv python holding apitap=={want}"
            return
        ok, reason = wheel_status(py, want)
        if ok:
            have.add(cap)
        else:
            why[cap] = f"{env} {reason}"
    need_wheel("wheel-0551", "APITAP_PY_0551", "0.55.1")
    need_wheel("wheel-0560", "APITAP_PY_0560", "0.56.0")
    need_wheel("wheel-0620", "APITAP_PY_0620", "0.62.0")
    need_wheel("wheel-0621", "APITAP_PY_0621", "0.62.1")

    cpu = cgroup_cores()
    if cpu > 0.6:
        have.add("cpu>0.6")
    else:
        why["cpu>0.6"] = f"cgroup quota {cpu:.2f} core"
    if (os.cpu_count() or 1) >= 4:
        have.add("cores>=4")
    else:
        why["cores>=4"] = f"{os.cpu_count()} cores"
    if os.environ.get("APITAP_MY_GTID_URL"):
        have.add("my-gtid")
    else:
        why["my-gtid"] = ("APITAP_MY_GTID_URL unset — a GTID-enforced MySQL "
                          "(apitap-bench-my-gtid, benchmarks/run-server.sh)")
    return have, why


# ── the claims matrix ────────────────────────────────────────────────────

GAP = "GAP"
MARKER = re.compile(r"<!-- claim: (\S+) -->")


def claim_docs():
    """Where claim markers may live. docs/review/ is excluded on purpose: the
    reviews QUOTE the markers they ask for, and a quote is not a claim."""
    out = [os.path.join(REPO, "README.md"), os.path.join(REPO, "py-apitap", "README.md"),
           os.path.join(REPO, "benchmarks", "README.md")]
    out += sorted(glob.glob(os.path.join(REPO, "docs", "*.md")))
    out += sorted(glob.glob(os.path.join(REPO, "docs", "design", "*.md")))
    return [p for p in out if os.path.exists(p)]


def cells(legs, claims):
    """{(claim, engine): [leg labels] | Waiver | GAP} for every cell of `claims`."""
    out = {}
    for cid, c in claims.items():
        for eng in c.engines:
            provers = [label_of(l) for l in legs if eng in l.proves.get(cid, ())]
            out[(cid, eng)] = provers or _claims.WAIVED.get((cid, eng), GAP)
    return out


def paragraphs(paths):
    """{claim id: [(path, paragraph)]}: the text from each marker to the next
    blank line or the next marker."""
    out = collections.defaultdict(list)
    for p in paths:
        lines = open(p, encoding="utf-8").read().split("\n")
        text = "\n".join(lines)
        for m in MARKER.finditer(text):
            rest = text[m.end():]
            nxt = MARKER.search(rest)
            end = min([i for i in (rest.find("\n\n"), nxt.start() if nxt else -1) if i >= 0],
                      default=len(rest))
            out[m.group(1)].append((os.path.relpath(p, REPO), rest[:end]))
    return out


def matrix_problems(legs, claims, docs):
    """Everything that makes the matrix fail, as sentences. Empty = sound."""
    bad = []
    for l in legs:
        if not l.proves:
            bad.append(f"{label_of(l)}: proves nothing")
        for cid, engs in l.proves.items():
            if cid not in claims:
                bad.append(f"{label_of(l)}: proves unknown claim {cid}")
                continue
            for e in engs:
                if e not in claims[cid].engines:
                    bad.append(f"{label_of(l)}: proves {cid} on {e}, which the claim does not name")
    for (cid, eng), v in sorted(cells(legs, claims).items()):
        if v == GAP:
            bad.append(f"GAP: {cid} on {eng} — no leg proves it and no waiver says why")
    paras = paragraphs(docs)
    for cid in sorted(paras):
        if cid not in claims:
            where = ", ".join(sorted({p for p, _ in paras[cid]}))
            bad.append(f"unknown claim {cid} in {where} — the docs claim something the gate does not know")
    for cid, c in sorted(claims.items()):
        found = paras.get(cid, [])
        if not found:
            bad.append(f"dead claim {cid}: no <!-- claim: {cid} --> marker in the docs ({c.doc})")
            continue
        for path, para in found:
            for phrase in c.must_say:
                if phrase not in para:
                    bad.append(f"{cid} in {path}: the paragraph no longer says {phrase!r}")
        for (wid, eng), w in _claims.WAIVED.items():
            if wid == cid and not any(w.caveat in para for _, para in found):
                bad.append(f"{cid} on {eng} is WAIVED but no paragraph publishes the caveat "
                           f"{w.caveat!r}")
    return bad


def print_matrix(table, status=None):
    """One line per cell. `status` (after a run) maps a leg label to PASS, FAIL
    or SKIP, and the cell shows the verdict of the legs that prove it."""
    for (cid, eng), v in sorted(table.items()):
        if isinstance(v, _claims.Waiver):
            print(f"  WAIVED {cid:<40} {eng:<11} {v.caveat}")
        elif v == GAP:
            print(f"  GAP    {cid:<40} {eng:<11}")
        elif status is None:
            print(f"  ok     {cid:<40} {eng:<11} {', '.join(v)}")
        else:
            got = [status[x] for x in v if x in status]
            cell = "FAIL" if "FAIL" in got else "SKIP" if got and all(g == "SKIP" for g in got) \
                else "PASS"
            print(f"  {cell:<6} {cid:<40} {eng:<11} {', '.join(v)}")


def run_matrix(legs, docs=None):
    """`--matrix`: print every cell, then the problems. Exit 3 on any."""
    claims = _claims.with_leg_claims(legs)
    print_matrix(cells(legs, claims))
    bad = matrix_problems(legs, claims, claim_docs() if docs is None else docs)
    gaps = sum(1 for b in bad if b.startswith("GAP"))
    print(f"\nmatrix: {len(cells(legs, claims))} cells, {gaps} GAP, "
          f"{len(bad) - gaps} other problem(s)")
    for b in bad:
        print(f"  !! {b}")
    return 3 if bad else 0


def self_test():
    """Prove the gate can record a FAIL. Run it after touching leg_verdict().

    A gate is a claim about other code, and this file spent a release unable to
    fail four of its legs. The unit cases pin the rule; the end-to-end case
    spawns a real leg that prints FAILED and exits 0 — the exact shape that
    slipped through — and asserts the gate calls it FAIL.
    """
    import tempfile
    bad = 0

    def case(label, got, want):
        nonlocal bad
        if got != want:
            bad += 1
            print(f"  XX {label}: got {got!r}, want {want!r}")
        else:
            print(f"  OK {label}")

    print("gate self-test: the rule")
    case("clean exit, clean output -> pass",
         leg_verdict(0, "CH CHANGELOG E2E: ALL GREEN")[0], True)
    case("non-zero exit -> fail",
         leg_verdict(1, "CH CHANGELOG E2E: ALL GREEN")[0], False)
    case("exit 0 but printed FAILED -> fail",
         leg_verdict(0, "MYSQL CHANGELOG E2E: FAILED")[0], False)
    case("...and says why",
         "not turning its verdict into an exit code" in leg_verdict(0, "X: FAILED")[1], True)
    # The two shapes that must NOT trip it, or the gate cries wolf and gets
    # ignored — which is how a real failure hides.
    case("lowercase prose is not a verdict",
         leg_verdict(0, "   OK failed as the topology dictates")[0], True)
    case("FAILURE-MODE ... ALL GREEN is not a verdict",
         leg_verdict(0, "FAILURE-MODE E2E: ALL GREEN")[0], True)

    print("gate self-test: end to end")
    with tempfile.TemporaryDirectory() as d:
        leg = os.path.join(d, "e2e_selftest_liar.py")
        with open(leg, "w") as fh:
            fh.write('print("LIAR E2E: FAILED")\n')          # prints failure, exits 0
        r = subprocess.run([sys.executable, leg], capture_output=True, text=True)
        case("a leg that prints FAILED and exits 0 is recorded FAIL",
             leg_verdict(r.returncode, r.stdout)[0], False)
        case("(rig) that leg really did exit 0", r.returncode, 0)

    print("gate self-test: the legs and the claims")
    missing = [l.script for l in LEGS if not os.path.exists(os.path.join(REPO, "benchmarks", l.script))]
    case("every leg's script exists", missing, [])
    claims = _claims.with_leg_claims(LEGS)
    wiring = [b for b in matrix_problems(LEGS, claims, [])
              if not b.startswith(("GAP", "dead claim"))]
    case("every proves key is a claim, every engine one the claim names", wiring, [])

    # The matrix's own RED control. The cell is the one 0.56.0 shipped without
    # a proof: a killed BigQuery drain's lock clearing itself. The probe leg
    # stands in for e2e_cdc_lease_bq.py until that leg exists, so the control
    # tests the matrix, not the state of the tree.
    cell = ("lease.killed-drain-self-heals", "bq")
    probe = Leg("e2e_cdc_lease_bq.py", "a killed BigQuery drain clears itself", {},
                frozenset({"bq"}), [], {cell[0]: (cell[1],)})
    with_probe = LEGS if any(l.script == probe.script for l in LEGS) else LEGS + [probe]
    without = [l for l in with_probe if l.script != probe.script]
    case("matrix: without e2e_cdc_lease_bq.py, (self-heals, bq) is a GAP",
         cells(without, claims)[cell], GAP)
    case("matrix: with it, the cell is proven", cells(with_probe, claims)[cell] != GAP, True)
    gap_line = f"GAP: {cell[0]} on {cell[1]}"
    case("matrix: that GAP is a problem, so --matrix exits 3",
         any(b.startswith(gap_line) for b in matrix_problems(without, claims, [])), True)

    with tempfile.TemporaryDirectory() as d:
        def doc(name, text):
            path = os.path.join(d, name)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(text)
            return path
        bogus = doc("bogus.md", "<!-- claim: bogus --> The docs promise something.\n")
        case("a marker the gate does not know fails",
             any(b.startswith("unknown claim bogus") for b in matrix_problems(LEGS, claims, [bogus])),
             True)
        lost = doc("lost.md", "<!-- claim: guard.bulk-vs-bulk --> The second run waits.\n\n"
                              "It is refused, but in the NEXT paragraph, which does not count.\n")
        case("a paragraph that lost a must_say phrase fails",
             any(b.startswith("guard.bulk-vs-bulk in") and "'refused'" in b
                 for b in matrix_problems(LEGS, claims, [lost])), True)
        kept = doc("kept.md", "<!-- claim: guard.bulk-vs-bulk --> The second run is refused. "
                              + _claims.WAIVED[("guard.bulk-vs-bulk", "gcs")].caveat + "\n")
        case("...and the same paragraph WITH the phrase and the caveat passes",
             [b for b in matrix_problems(LEGS, claims, [kept]) if b.startswith("guard.bulk-vs-bulk")],
             [])
        bare = doc("bare.md", "<!-- claim: guard.bulk-vs-bulk --> The second run is refused.\n")
        case("a waived cell whose caveat is not published fails",
             any(b.startswith("guard.bulk-vs-bulk on gcs is WAIVED")
                 for b in matrix_problems(LEGS, claims, [bare])), True)

    print("gate self-test: the old-release interpreters")
    try:
        import apitap
        ok, why = wheel_status(sys.executable, apitap.__version__)
        case("need_wheel refuses the gate's own install", ok, False)
        case("...and says it would compare a wheel with itself",
             "compare a wheel with itself" in why, True)
    except ImportError as e:
        case("apitap imports in the gate's interpreter", str(e), "")

    print(f"\ngate self-test: {'PASSED' if not bad else str(bad) + ' CASES WRONG'}")
    return 0 if not bad else 1


def main():
    # Line-buffered, because this runs redirected to a log for tens of minutes
    # and a silent log is indistinguishable from a hung one.
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except AttributeError:                                    # pragma: no cover
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", help="substring filter on the leg's script name")
    ap.add_argument("--labels", help="file of leg labels, one a line, as the gate prints them (e.g. a run's SKIP list): "
                    "run exactly those legs")
    ap.add_argument("--list", action="store_true", help="show the plan, run nothing")
    ap.add_argument("--timeout", type=int, default=3600, help="per-leg seconds")
    ap.add_argument("--self-test", action="store_true",
                    help="prove the gate can fail a leg, then exit")
    ap.add_argument("--matrix", action="store_true",
                    help="check every claim has a leg and a doc paragraph, run nothing; "
                         "the release pre-flight (exit 3 on any GAP or doc problem)")
    args = ap.parse_args()

    if args.self_test:
        return self_test()
    if args.matrix:
        return run_matrix(LEGS)

    have, why = capabilities()
    legs = [l for l in LEGS if not args.only or args.only in l.script]
    if args.labels:
        want = {x.strip() for x in open(args.labels) if x.strip()}
        legs = [l for l in legs if label_of(l) in want]
        unknown = want - {label_of(l) for l in legs}
        if unknown:
            print(f"gate: --labels names {len(unknown)} leg(s) the gate does not have: {sorted(unknown)}")
            return 2

    print(f"gate: {len(legs)} legs, python {sys.executable}")
    try:
        import apitap
        print(f"      apitap {apitap.__version__} from {os.path.dirname(apitap.__file__)}")
    except Exception as e:                                    # noqa: BLE001
        print(f"      !! apitap does not import: {e}")
        return 2
    for cap, reason in sorted(why.items()):
        print(f"      no {cap}: {reason}")
    print()

    if args.list:
        for l in legs:
            mark = "run " if l.requires <= have else "SKIP"
            print(f"  {mark}  {label_of(l):<38} {l.what}")
        return 0

    passed, failed, skipped, started = [], [], [], time.time()
    status = {}
    for i, l in enumerate(legs, 1):
        label = label_of(l)
        if not l.requires <= have:
            lacking = ", ".join(sorted(l.requires - have))
            skipped.append((label, lacking))
            status[label] = "SKIP"
            print(f"[{i:2}/{len(legs)}] SKIP {label:<38} needs {lacking}")
            continue
        env = {**os.environ, **l.env}
        t0 = time.time()
        r = subprocess.run([sys.executable, os.path.join("benchmarks", l.script), *l.argv],
                           cwd=REPO, env=env, capture_output=True, text=True,
                           timeout=args.timeout)
        dt = time.time() - t0
        tail = (r.stdout.strip().splitlines() or [""])[-1][:90]
        good, why_bad = leg_verdict(r.returncode, r.stdout)
        if good:
            passed.append(label)
            status[label] = "PASS"
            print(f"[{i:2}/{len(legs)}] PASS {label:<38} {dt:6.1f}s  {tail}")
        else:
            failed.append((label, r, why_bad))
            status[label] = "FAIL"
            print(f"[{i:2}/{len(legs)}] FAIL {label:<38} {dt:6.1f}s  {tail}")
            if why_bad:
                print(f"{'':9} ^^ {why_bad}")

    print(f"\n{'='*70}")
    print(f"gate: {len(passed)} passed, {len(failed)} failed, {len(skipped)} skipped "
          f"in {time.time()-started:.0f}s")
    for label, lacking in skipped:
        print(f"  SKIPPED {label} (needs {lacking}) — this gate is PARTIAL")
    for label, r, why_bad in failed:
        print(f"\n--- {label} ---")
        if why_bad:
            print(f"    !! {why_bad}")
        for line in (r.stdout or "").strip().splitlines()[-15:]:
            print(f"    {line}")
        for line in (r.stderr or "").strip().splitlines()[-8:]:
            print(f"  ! {line}")

    # The claims this run touched, cell by cell. A cell every prover of which
    # was skipped is a claim this gate did NOT check, whatever the leg count
    # says. GAP cells are `--matrix`'s business and do not change the exit.
    claims = _claims.with_leg_claims(LEGS)
    touched = {k: v for k, v in cells(legs, claims).items()
               if isinstance(v, list) and any(x in status for x in v)}
    print(f"\nclaims touched by this run ({len(touched)} cells):")
    print_matrix(touched, status)
    gaps = sum(1 for v in cells(LEGS, claims).values() if v == GAP)
    print(f"  ({gaps} GAP cell(s) in the whole matrix — `gate.py --matrix` lists them)")
    skip_cells = [k for k, v in touched.items() if all(status.get(x) == "SKIP" for x in v if x in status)]

    # A partial gate is not a green gate: exit non-zero so a release script
    # cannot read "no failures" as "everything ran".
    return 1 if failed else (3 if skipped or skip_cells else 0)


if __name__ == "__main__":
    sys.exit(main())
