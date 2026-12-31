//! The SOURCE side of a transfer: probe a table, list a catalog, split reads
//! into spans, and run the workers that stream bytes into the sink's loaders.
//!
//! Adding a source = one file here implementing [`Source`], plus its URL scheme
//! in [`crate::pipeline::dispatch`]. Database-specific SQL vocabulary shared
//! with the same database's sink lives in [`crate::dialect`].

use crate::error::Result;
use crate::plan::{Delta, Lane, TablePlan, WireFormat};
use crate::sink::Loader;
use std::future::Future;

pub(crate) mod clickhouse;
pub(crate) mod csvfile;
pub(crate) mod github;
pub(crate) mod github_api;
pub(crate) mod gsheets;
pub(crate) mod mysql;
pub(crate) mod postgres;
pub(crate) mod sqlresult;

/// How long apitap.sql()'s key-range probe waits for connections to a server
/// it has already reached: one that refuses new connections for now (`too
/// many clients`, which sqlx retries for its 30 s without saying so) or a
/// process too busy to open them. 30 s failed a statement among twelve at
/// once (W1 round P, L4). The pool keeps its 30 s for the first connect, so
/// a server that is down still fails then.
pub(crate) const ACQUIRE_WAIT: std::time::Duration = std::time::Duration::from_secs(300);

pub(crate) trait Source: Sized + Send + Sync {
    /// Probe the table: columns, native types, PK facts. Must work on empty tables.
    fn probe(&self, table: &str) -> impl Future<Output = Result<TablePlan>> + Send;
    /// One catalog query for a multi-table run: `(name, estimated rows)` for either
    /// an explicit `tables` list (names echoed back exactly as given, every name
    /// verified to exist — loud-fail, never a silent skip) or a whole `schema`
    /// (apitap's own `__apitap_staging`/`_apitap_state` artifacts excluded).
    /// Estimates come from the planner's statistics (`reltuples`, `TABLE_ROWS`) —
    /// they only order/size the work, never gate correctness; `-1` = unknown
    /// (treated as large).
    fn catalog(
        &self,
        schema: Option<&str>,
        tables: Option<&[String]>,
    ) -> impl Future<Output = Result<Vec<(String, i64)>>> + Send;
    /// Cursor-type vocabulary of THIS source's database: is `udt` usable as an
    /// incremental cursor, and does its literal need quoting? (Delegates to the
    /// dialect — the per-DB lists live in `crate::dialect`.)
    fn cursor_quoted(&self, udt: &str) -> Result<bool>;
    /// Render a watermark as a quoted literal for THIS source's parser.
    ///
    /// The value is destination DATA — it was written by an earlier run, but
    /// what it contains is whatever the cursor column held, and it is about to
    /// be embedded in a WHERE clause sent to the source. Doubling `'` is the
    /// whole story only for a parser that treats backslash as an ordinary
    /// character (Postgres with `standard_conforming_strings=on`, its default
    /// since 9.1). MySQL and ClickHouse read `\` as an escape, so a value
    /// ending in a backslash escapes the closing quote there and the rest of
    /// the clause becomes SQL.
    ///
    /// The default is the standard-conforming rule; the two dialects that need
    /// more override it.
    fn cursor_literal(&self, raw: &str) -> String {
        format!("'{}'", raw.replace('\'', "''"))
    }
    /// B351: Probe `M = MAX(cursor)` on the source for `Mode::Append` at full
    /// dialect precision (`lower_literal` is `Some(wm_lit)` for watermarked
    /// runs, filtering `cursor > wm_lit`, or `None` for first/unwatermarked
    /// runs). Defaults to `AppendMaxProbe::Unsupported` (fallback to unbounded).
    fn probe_append_max_cursor(
        &self,
        _table: &str,
        _cursor_col: &crate::plan::ColumnPlan,
        _lower_literal: Option<&str>,
    ) -> impl Future<Output = Result<crate::plan::AppendMaxProbe>> + Send {
        async { Ok(crate::plan::AppendMaxProbe::Unsupported) }
    }
    /// Can this source produce `format` for this plan? (e.g. Postgres → RowBinary only
    /// when every column has a binary transcoding.)
    fn can_produce(&self, plan: &TablePlan, format: WireFormat) -> bool;
    /// The columns that keep `can_produce(format)` false, with source type and
    /// lane limit — the negotiation error names them all so the user knows
    /// exactly what to cast. Default empty (sources whose refusals aren't
    /// per-column).
    fn uncovered_cols(
        &self,
        _plan: &TablePlan,
        _format: WireFormat,
    ) -> Vec<crate::plan::RejectedCol> {
        Vec::new()
    }
    /// Per-column delivery + SELECT expressions for a producible format.
    fn plan_lane(&self, plan: &TablePlan, format: WireFormat) -> Lane;
    /// Read statements covering the table: cursor ranges, then any source-specific
    /// PK-less fallback, then a single full statement. `want` is the target span count.
    /// `delta` (incremental modes) must be pushed into EVERY statement, including the
    /// min/max probe and the fallbacks — a span that forgets it re-reads the world.
    fn span_stmts(
        &self,
        table: &str,
        plan: &TablePlan,
        lane: &Lane,
        want: usize,
        delta: Option<&Delta>,
    ) -> impl Future<Output = Result<Vec<String>>> + Send;
    /// Like [`Self::span_stmts`], with an optional known `(col, lo, hi)` bound
    /// hint so sources that range-split on an integer key can split `[lo..hi]`
    /// directly without an extra unfiltered `MIN/MAX` query.
    fn span_stmts_hint(
        &self,
        table: &str,
        plan: &TablePlan,
        lane: &Lane,
        want: usize,
        delta: Option<&Delta>,
        _hint: Option<&(String, i64, i64)>,
    ) -> impl Future<Output = Result<Vec<String>>> + Send {
        self.span_stmts(table, plan, lane, want, delta)
    }
    /// Consume `pipes` with `pipe::Pipes::run` (parallel) or
    /// `pipe::Pipes::run_inline` (one stream); nothing else can. The queue is
    /// `pipe::Spans`, whose `next` refuses as soon as the set's latch is set,
    /// so a cancelled sibling issues no further statement. Implementations
    /// own the hot loop: pull span → read → encode → coalesce → `pipe.send`.
    fn run_workers<L: Loader>(
        &self,
        plan: &TablePlan,
        lane: &Lane,
        stmts: Vec<String>,
        pipes: crate::pipe::Pipes<L>,
        chunk: usize,
    ) -> impl Future<Output = Result<u64>> + Send;
}

/// Split `[lo, hi]` into at most `n` contiguous, non-overlapping, covering spans.
///
/// The arithmetic runs in i128: `hi - lo + 1` overflows i64 for the id ranges
/// hash csids and UUID-derived keys produce (`i64::MIN ..= i64::MAX`), and the
/// wrap made spans inverted — an empty "successful" run — or a zero step that
/// read every row `n` times (review round 2 P1-6, both reproduced).
pub(crate) fn spans(lo: i64, hi: i64, n: usize) -> Vec<(i64, i64)> {
    let n = n.max(1) as i128;
    let (lo, hi) = (lo as i128, hi as i128);
    let step = (hi - lo + 1 + n - 1) / n; // ceil, exact in i128
    let mut out = Vec::new();
    for k in 0..n {
        let rlo = lo + k * step;
        if rlo > hi {
            break;
        }
        let rhi = std::cmp::min(lo + (k + 1) * step - 1, hi);
        // rlo/rhi are inside [lo, hi] by construction.
        out.push((rlo as i64, rhi as i64));
    }
    out
}

/// The WHERE of one integer-cursor span. The edge spans stay open (the
/// min/max probe runs before the read: on Postgres before the workers'
/// snapshot, on MySQL and ClickHouse before each span's own statement), and
/// NULL cursors, which no range matches, ride the last span (P2; deep review
/// D30 for MySQL and ClickHouse, whose closed spans dropped them). That `OR col IS NULL` only for
/// a column that can hold one: on a NOT NULL key (every primary key) it kept
/// the planner off the index, and the last span seq-scanned the WHOLE table
/// to return its share: a 4-way split read 1.96x the rows.
pub(crate) fn span_range(
    qcol: &str,
    first: bool,
    last: bool,
    lo: i64,
    hi: i64,
    nullable: bool,
) -> String {
    match (first, last) {
        (true, true) => "true".to_string(),
        (true, false) => format!("{qcol} <= {hi}"),
        (false, true) if nullable => format!("({qcol} >= {lo} OR {qcol} IS NULL)"),
        (false, true) => format!("{qcol} >= {lo}"),
        (false, false) => format!("{qcol} >= {lo} AND {qcol} <= {hi}"),
    }
}

#[cfg(test)]
mod span_range_tests {
    use super::span_range;

    /// A NOT NULL cursor's last span is a plain range the index can serve;
    /// only a nullable one carries the NULL rows.
    #[test]
    fn the_null_clause_rides_only_a_nullable_cursor() {
        assert_eq!(
            span_range("\"id\"", false, true, 7, 9, false),
            "\"id\" >= 7"
        );
        assert_eq!(
            span_range("\"id\"", false, true, 7, 9, true),
            "(\"id\" >= 7 OR \"id\" IS NULL)"
        );
        assert_eq!(
            span_range("\"id\"", true, false, 1, 3, false),
            "\"id\" <= 3"
        );
        assert_eq!(span_range("\"id\"", true, true, 1, 3, true), "true");
        assert_eq!(
            span_range("\"id\"", false, false, 4, 6, true),
            "\"id\" >= 4 AND \"id\" <= 6"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Review round 2 P1-6: the full-width ranges. i64 arithmetic wrapped —
    /// `(-1, MAX)` inverted every span (0 rows, "success") and `(MIN, MAX)`
    /// produced a zero step (every row read 4x).
    #[test]
    fn spans_survive_full_width_ranges() {
        let s = spans(i64::MIN, i64::MAX, 4);
        assert_eq!(s.len(), 4);
        assert_eq!(s.first().unwrap().0, i64::MIN);
        assert_eq!(s.last().unwrap().1, i64::MAX);
        for w in s.windows(2) {
            assert_eq!(w[0].1 + 1, w[1].0);
        }
        for (lo, hi) in [(-1, i64::MAX), (0, i64::MAX), (i64::MIN, -1)] {
            let s = spans(lo, hi, 4);
            assert_eq!(s.len(), 4, "({lo}, {hi})");
            assert!(s.iter().all(|(a, b)| a <= b), "({lo}, {hi}): {s:?}");
            assert_eq!(s.first().unwrap().0, lo);
            assert_eq!(s.last().unwrap().1, hi);
            for w in s.windows(2) {
                assert_eq!(w[0].1 + 1, w[1].0);
            }
        }
    }

    #[test]
    fn spans_cover_the_range_without_overlap() {
        let s = spans(1, 10, 4);
        assert_eq!(s, vec![(1, 3), (4, 6), (7, 9), (10, 10)]);
        // Full coverage, no gaps/overlap.
        assert_eq!(s.first().unwrap().0, 1);
        assert_eq!(s.last().unwrap().1, 10);
        for w in s.windows(2) {
            assert_eq!(w[0].1 + 1, w[1].0);
        }
        // More splits than values: never produces an empty/inverted span.
        let s = spans(5, 6, 8);
        assert_eq!(s, vec![(5, 5), (6, 6)]);
        // Single value.
        assert_eq!(spans(7, 7, 4), vec![(7, 7)]);
        // n=0 clamps to 1.
        assert_eq!(spans(1, 3, 0), vec![(1, 3)]);
    }
}
