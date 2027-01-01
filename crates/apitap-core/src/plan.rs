//! The neutral table model shared by every connector.
//!
//! Sources probe their catalog into a [`TablePlan`] (plus the source-native facts a
//! same-engine sink needs to mirror types exactly). Lane planning then turns the plan
//! into a [`Lane`]: the wire format that will cross the process and, per column, what
//! logical value the encoder DELIVERS in that format — which is all a sink needs to
//! declare its DDL. This is what keeps type mapping O(sources + sinks) instead of a
//! table per (source, sink) pair.

/// What actually crosses the wire for one column, after the lane's encoder ran.
/// Sinks map this — and only this — to their column DDL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Delivered {
    /// Fixed-width integer of `bytes` ∈ {1,2,4,8}.
    Int {
        bytes: u8,
        unsigned: bool,
    },
    Float32,
    Float64,
    /// Exact decimal scaled to `s`. `p == 0` means "unconstrained" (declare a bare
    /// `numeric`); sinks that cannot express that fall back to their widest form.
    Decimal {
        p: u16,
        s: u16,
    },
    Bool,
    /// Days since the Unix epoch.
    Date,
    /// Microsecond timestamp; `utc` = the value is an absolute instant.
    DateTime {
        utc: bool,
    },
    Uuid,
    Json,
    Text,
    Bytes,
}

/// One source column: neutral facts + the source-native facts (`native_ddl`, `udt`,
/// precision/scale) that per-source lane planners and same-engine sinks consult.
#[derive(Clone, Debug)]
pub(crate) struct ColumnPlan {
    pub name: String,
    pub nullable: bool,
    /// Member of a single-column integer primary key (cursor auto-detect).
    pub int_pk: bool,
    /// The source's own full type spelling (`format_type` on Postgres, COLUMN_TYPE on
    /// MySQL) — lets a same-engine sink mirror the type byte-exactly.
    pub native_ddl: Option<String>,
    /// Source type name the lane planners key on (udt_name / DATA_TYPE).
    pub udt: String,
    pub precision: Option<i32>,
    pub scale: Option<i32>,
    /// Postgres: the type the column's values are, past every domain, with
    /// its kind (`typtype`: 'e' enum, 'r' range, 'c' composite, …) and
    /// category ('A' array), and a numeric's precision/scale from the
    /// domain's own typmod (p20). Read paths (apitap.sql/read) decode a
    /// domain as this type; transfers keep `udt` as it is.
    pub base: Option<Box<BaseType>>,
}

/// [`ColumnPlan::base`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BaseType {
    pub udt: String,
    pub typtype: String,
    pub category: String,
    pub precision: Option<i32>,
    pub scale: Option<i32>,
    /// The base type's output function when its `::text` is a cast function
    /// of its own (`pg_cast.castmethod = 'f'`, e.g. inet): text renderings
    /// use it so a bootstrap spells a value as the stream does (p22).
    pub text_out: Option<String>,
}

/// A probed source table with the resolved range-split cursor.
#[derive(Clone, Debug)]
pub(crate) struct TablePlan {
    /// Source engine tag (`"postgres"`, `"mysql"`) — sinks use it to decide whether
    /// `native_ddl` can be mirrored.
    pub engine: &'static str,
    pub cols: Vec<ColumnPlan>,
    /// Range-split column (caller's choice or the auto-detected integer PK).
    pub cursor: Option<String>,
    /// The source's full primary-key column list (any types, composite included) —
    /// a merge-mode bootstrap recreates it on the destination so the NEXT run can
    /// upsert against it.
    pub pk_cols: Vec<String>,
    /// The cursor column, kept when a read() projection drops it from
    /// `cols`: span planning finds the cursor's type there, and a projection
    /// without it fell back to ONE statement on MySQL — `read(columns=..,
    /// parallel=8)` ran single-stream, silently (P2).
    pub cursor_col: Option<ColumnPlan>,
    /// Postgres: resolved `(schema, table)` from `pg_namespace`/`pg_class` so
    /// `PgSource::run_workers` can guard `relfilenode` across the copy snapshot.
    pub pg_rel: Option<(String, String)>,
}

/// Suggested user remedy for a rejected column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColRemedy {
    /// Column must be cast in a source view (or altered at source for CDC).
    CastInSource,
    /// Column name is invalid for the destination; rename it at the source.
    RenameInSource,
    /// Existing destination column type disagrees with this lane; suggest
    /// Resync (replace) or changing the destination column instead of casting.
    ResyncOrAlterDest,
}

/// A column rejected by a destination or wire lane, with exact source type
/// and the destination/lane limit that ruled it out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RejectedCol {
    pub name: String,
    pub source_type: String,
    pub limit: String,
    pub remedy: ColRemedy,
}

impl RejectedCol {
    pub(crate) fn cast(
        name: impl Into<String>,
        source_type: impl Into<String>,
        limit: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            source_type: source_type.into(),
            limit: limit.into(),
            remedy: ColRemedy::CastInSource,
        }
    }

    pub(crate) fn rename(
        name: impl Into<String>,
        source_type: impl Into<String>,
        limit: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            source_type: source_type.into(),
            limit: limit.into(),
            remedy: ColRemedy::RenameInSource,
        }
    }

    pub(crate) fn dest_mismatch(
        name: impl Into<String>,
        source_type: impl Into<String>,
        limit: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            source_type: source_type.into(),
            limit: limit.into(),
            remedy: ColRemedy::ResyncOrAlterDest,
        }
    }
}

/// Human-readable source type string preserving precision/scale for decimals
/// and stripping MySQL charset/collation suffixes appended to `native_ddl`.
pub(crate) fn format_source_type(
    udt: &str,
    precision: Option<i32>,
    scale: Option<i32>,
    native_ddl: Option<&str>,
) -> String {
    let clean_native = native_ddl
        .map(|s| s.split(" CHARACTER SET ").next().unwrap_or(s).trim())
        .filter(|s| !s.is_empty());
    match udt {
        "numeric" | "decimal" => match (precision, scale) {
            (Some(p), Some(s)) => format!("{udt}({p},{s})"),
            (Some(p), None) => match clean_native {
                Some(n) if n.contains('(') => n.to_string(),
                _ => format!("{udt}({p})"),
            },
            (None, _) => format!("unconstrained {udt}"),
        },
        _ => clean_native.unwrap_or(udt).to_string(),
    }
}

/// Build a comma-separated list of `name (source_type)` entries fitting within
/// `list_budget` characters, appending ` and N more` only when truncated.
fn format_col_list_budgeted(entries: &[String], list_budget: usize) -> String {
    if entries.is_empty() {
        return String::new();
    }
    let mut out = entries[0].clone();
    let mut used = out.chars().count();
    for (i, entry) in entries.iter().enumerate().skip(1) {
        let entry_len = entry.chars().count();
        let rem_after = entries.len() - (i + 1);
        let tail_len = if rem_after > 0 {
            format!(" and {rem_after} more").chars().count()
        } else {
            0
        };
        if used + 2 + entry_len + tail_len <= list_budget {
            out.push_str(", ");
            out.push_str(entry);
            used += 2 + entry_len;
        } else {
            let omitted = entries.len() - i;
            out.push_str(&format!(" and {omitted} more"));
            break;
        }
    }
    out
}

/// Truncate `s` to at most `max_chars` Unicode scalar values, trimming back to
/// a word boundary when sensible and appending `"..."` if shortened.
fn truncate_chars_ellipsis(s: &str, max_chars: usize) -> String {
    let total = s.chars().count();
    if total <= max_chars {
        return s.to_string();
    }
    if max_chars <= 3 {
        return s.chars().take(max_chars).collect();
    }
    let target = max_chars - 3;
    let mut cut: String = s.chars().take(target).collect();
    if let Some(byte_idx) = cut.rfind(|c: char| c.is_whitespace()) {
        if cut[..byte_idx].chars().count() >= target / 2 {
            cut.truncate(byte_idx);
        }
    }
    let trimmed = cut.trim_end_matches(|c: char| c.is_whitespace() || c == ';' || c == ',');
    format!("{trimmed}...")
}

fn more_limits_tail(omitted: usize) -> String {
    if omitted == 1 {
        "; and 1 more limit".to_string()
    } else {
        format!("; and {omitted} more limits")
    }
}

/// Build a semicolon-separated list of distinct destination limits fitting
/// within `budget` characters, keeping at least the first limit (truncated
/// cleanly only if it alone exceeds budget) and appending `"; and M more limits"`
/// (or singular `"; and 1 more limit"`) whenever trailing limits are omitted.
fn format_limits_budgeted(limits: &[&str], budget: usize) -> String {
    if limits.is_empty() {
        return String::new();
    }
    if limits.len() == 1 {
        return truncate_chars_ellipsis(limits[0], budget);
    }
    let first_len = limits[0].chars().count();
    let first_tail = more_limits_tail(limits.len() - 1);
    let first_tail_len = first_tail.chars().count();
    if first_len + first_tail_len > budget {
        let head_budget = budget.saturating_sub(first_tail_len);
        if head_budget == 0 {
            return truncate_chars_ellipsis(limits[0], budget);
        }
        return format!(
            "{}{first_tail}",
            truncate_chars_ellipsis(limits[0], head_budget)
        );
    }
    let mut out = limits[0].to_string();
    let mut used = first_len;
    for (i, lim) in limits.iter().enumerate().skip(1) {
        let lim_len = lim.chars().count();
        let rem_after = limits.len() - (i + 1);
        let tail_len = if rem_after > 0 {
            more_limits_tail(rem_after).chars().count()
        } else {
            0
        };
        if used + 2 + lim_len + tail_len <= budget {
            out.push_str("; ");
            out.push_str(lim);
            used += 2 + lim_len;
        } else {
            out.push_str(&more_limits_tail(limits.len() - i));
            break;
        }
    }
    out
}

/// Format all rejected columns using Lead's canonical B321 template:
/// `Columns its wire format can't carry: name (source_type), ... [and N more] — cast them ... Limits: ...`
///
/// Deduplicates columns by name (counting each rejected column once while
/// preserving every distinct limit), keeps each entry strictly `name (source_type)`,
/// writes each shared destination limit once under `Limits:`, and guarantees
/// the ENTIRE message (including the column list, marker, full advice, and
/// `Limits: ...`) fits inside 2000 chars (`WIRE_REJECTION_MAX_CHARS = 2000`)
/// even with a ~175-char outer prefix (optional "slot group n/m (...) failed: "
/// + CDC bootstrap prefix + `Error::InvalidInput`'s 15-char `"invalid input: "`
/// Display prefix). When every rejection is an existing-destination mismatch,
/// suggests Resync / altering the destination column without mentioning "cast".
pub(crate) fn format_wire_rejection(
    cols: &[RejectedCol],
    own_prefix_chars: usize,
    extra_advice: &str,
) -> String {
    if cols.is_empty() {
        return String::new();
    }
    let mut seen_names: Vec<&str> = Vec::new();
    let mut entries: Vec<String> = Vec::new();
    let mut limits: Vec<&str> = Vec::new();
    let mut has_cast = false;
    let mut has_rename = false;
    let mut has_dest_mismatch = false;

    for c in cols {
        match c.remedy {
            ColRemedy::CastInSource => has_cast = true,
            ColRemedy::RenameInSource => has_rename = true,
            ColRemedy::ResyncOrAlterDest => has_dest_mismatch = true,
        }
        if !seen_names.iter().any(|n| *n == c.name.as_str()) {
            seen_names.push(c.name.as_str());
            entries.push(format!("{} ({})", c.name, c.source_type));
        }
        if !limits.iter().any(|l| *l == c.limit.as_str()) {
            limits.push(c.limit.as_str());
        }
    }

    let (lead, mark, advice) = if has_cast && !has_rename {
        let mut advice =
            " in a source view (for CDC, alter the column type at the source instead of a view)"
                .to_string();
        if has_dest_mismatch {
            advice.push_str(
                ", or run Resync (mode='replace') / change the destination column for existing-column mismatches",
            );
        }
        advice.push_str(extra_advice);
        ("Columns its wire format can't carry: ", " — cast them", advice)
    } else if has_cast {
        let mut advice =
            " in a source view (for CDC, alter or rename the column at the source instead of a view)"
                .to_string();
        if has_dest_mismatch {
            advice.push_str(
                ", or run Resync (mode='replace') / change the destination column for existing-column mismatches",
            );
        }
        advice.push_str(extra_advice);
        (
            "Columns its wire format can't carry: ",
            " — cast or rename them",
            advice,
        )
    } else if has_rename {
        let lead = if entries.len() == 1 {
            "Invalid column name: "
        } else {
            "Invalid column names: "
        };
        let mark = if entries.len() == 1 {
            " — rename it at the source"
        } else {
            " — rename them at the source"
        };
        let mut advice =
            " (sheet/CSV header) or alias in a source view (for CDC, rename the column at the source instead of a view)"
                .to_string();
        if has_dest_mismatch {
            advice.push_str(
                ", or run Resync (mode='replace') / change the destination column for existing-column mismatches",
            );
        }
        advice.push_str(extra_advice);
        (lead, mark, advice)
    } else {
        (
            "Destination column mismatch: ",
            " — run Resync",
            format!(
                " (mode='replace') or change the destination column type (or use parallel<=3 for the text lane){extra_advice}"
            ),
        )
    };

    const CDC_OUTER_RESERVE: usize = 175;
    const CAP: usize = 2000;
    const MIN_COL_BUDGET: usize = 60;
    // ". Limits: " (10 chars) + "." (1 char) = 11 chars.
    const LIMITS_OVERHEAD: usize = 11;

    let base_fixed = CDC_OUTER_RESERVE
        + own_prefix_chars
        + lead.chars().count()
        + mark.chars().count()
        + advice.chars().count()
        + LIMITS_OVERHEAD;
    let remaining = CAP.saturating_sub(base_fixed);

    // Reserve enough room for at least the first column entry (plus " and N more"
    // when truncated), up to the full column list length when there are few columns.
    let min_list_needed = if entries.len() <= 1 {
        entries[0].chars().count()
    } else {
        entries[0].chars().count() + format!(" and {} more", entries.len() - 1).chars().count()
    };
    let all_entries_len: usize = entries.iter().map(|e| e.chars().count()).sum::<usize>()
        + 2 * entries.len().saturating_sub(1);
    let reserved_for_cols = MIN_COL_BUDGET.max(min_list_needed).min(all_entries_len);

    let limits_budget = remaining.saturating_sub(reserved_for_cols);
    let limits_str = format_limits_budgeted(&limits, limits_budget);

    let list_budget = remaining.saturating_sub(limits_str.chars().count());
    let list = format_col_list_budgeted(&entries, list_budget);
    format!("{lead}{list}{mark}{advice}. Limits: {limits_str}.")
}

impl ColumnPlan {
    pub(crate) fn source_type_display(&self) -> String {
        format_source_type(
            &self.udt,
            self.precision,
            self.scale,
            self.native_ddl.as_deref(),
        )
    }
}

impl TablePlan {
    /// The cursor's column plan: in `cols`, or kept aside by a projection.
    pub(crate) fn cursor_plan(&self) -> Option<&ColumnPlan> {
        let c = self.cursor.as_deref()?;
        self.cols
            .iter()
            .find(|pc| pc.name == c)
            .or(self.cursor_col.as_ref().filter(|pc| pc.name == c))
    }

    /// Whether the SOURCE may hold a NULL in the cursor: the span planner's
    /// question. A sink may rewrite `cols[i].nullable` for its own DDL and
    /// encoder (ClickHouse orders by the cursor, so it forces it NOT NULL);
    /// the spans then left `OR c IS NULL` off and a parallel read dropped
    /// every NULL-cursor row from a green run (deep review 2, N6). The
    /// pipeline keeps the source's column in `cursor_col` before the sink
    /// sees the plan; unknown reads as nullable, the safe answer.
    pub(crate) fn source_cursor_nullable(&self) -> bool {
        let c = self.cursor.as_deref();
        self.cursor_col
            .as_ref()
            .filter(|pc| Some(pc.name.as_str()) == c)
            .or_else(|| self.cursor_plan())
            .is_none_or(|pc| pc.nullable)
    }

    /// The auto-detect rule: exactly one integer-PK column.
    pub(crate) fn single_int_pk(&self) -> Option<String> {
        let mut it = self.cols.iter().filter(|c| c.int_pk);
        match (it.next(), it.next()) {
            (Some(c), None) => Some(c.name.clone()),
            _ => None,
        }
    }

    /// The cursor an incremental run may pick by itself: the integer column
    /// of a SINGLE-column primary key. A composite key's integer part is not
    /// unique: MySQL marks every column of PRIMARY KEY (tenant_id INT, sku
    /// VARCHAR) as PRI, single_int_pk returned tenant_id, and run 2 read
    /// `tenant_id > max(tenant_id)` and never copied a new sku of an existing
    /// tenant (deep review D6). A source that does not report its key
    /// (pk_cols empty) keeps the int_pk rule; a replace may still split on
    /// single_int_pk, where any integer column covers the table.
    pub(crate) fn auto_cursor(&self) -> Option<String> {
        if self.pk_cols.len() > 1 {
            return None;
        }
        self.single_int_pk()
    }
}

/// Stream formats that can cross the process. Negotiation picks the FIRST format the
/// sink accepts (ranked best-first) that the source can produce for this plan.
///
/// Cost model for contributors: formats are the unit of reuse. The lifecycle (probe,
/// staging, spans, workers, swap) is O(sources + sinks), but a DATA-PLANE encoder is
/// per (source, format) — a new sink that introduces a format no source produces yet
/// costs one encoder per source that wants the pair. That trade is deliberate: there
/// is no neutral in-memory IR (Arrow etc.), because the fast lanes ARE the product.
/// Prefer reusing an existing format when the sink's parser can be configured to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WireFormat {
    /// Postgres binary-COPY framing (header + length-prefixed tuples + trailer).
    /// Byte-relay: buffers are NOT record-aligned.
    PgCopyBinary,
    /// ClickHouse RowBinary (fields back-to-back, little-endian). Row-oriented:
    /// buffers end on a record boundary.
    RowBinary,
    /// Postgres `text` COPY dialect: tab delimiter, `\N` NULLs, `\t\n\r\\` escapes
    /// (corner case: a literal vertical tab escapes as `\v`, which not every parser
    /// unescapes). ClickHouse TabSeparated parses it natively; other sinks can often
    /// be configured to (e.g. FIELD_DELIMITER='\t', NULL_IF=('\\N')). Row-oriented:
    /// buffers end on a record boundary.
    TabSeparated,
    /// MySQL `LOAD DATA ... FIELDS ESCAPED BY '\\'` dialect: tab delimiter, `\N`
    /// NULLs, `\t\n\r\\\0\Z` escapes ([`crate::wire::mytsv`]). SPLIT from
    /// [`WireFormat::TabSeparated`] on purpose: the two vocabularies differ in
    /// corner bytes, and one enum value for both let negotiation pair a MySQL
    /// producer with a Postgres-dialect consumer — silent corruption. Now the
    /// type system forbids it. Row-oriented: buffers end on a record boundary.
    MyTsv,
}

/// One column as the lane's encoder will deliver it.
#[derive(Clone, Debug)]
pub(crate) struct LaneCol {
    pub delivered: Delivered,
    /// Source-side SELECT expression (casts the lane needs, e.g. `bool::int` for text).
    pub select: String,
}

/// A negotiated (format, per-column delivery) pair.
#[derive(Clone, Debug)]
pub(crate) struct Lane {
    pub format: WireFormat,
    pub cols: Vec<LaneCol>,
    /// PgCopyBinary only: deliver span payloads verbatim (each span keeps its
    /// own COPY header/trailer) instead of stripping to one synthetic stream.
    /// The Arrow read path sets this — its builder walks spans natively, so
    /// the strip-and-recopy stage would be a pure memcpy tax.
    pub raw_frames: bool,
    /// Pushed-down query predicate, ANDed into every span statement
    /// (including min/max probes — it only narrows the ranges). Set by the
    /// read path from [`crate::ReadOptions::push_where`]; transfers leave it
    /// `None`.
    pub push_where: Option<String>,
}

/// Incremental delta filter, pushed into every source read statement (the min/max
/// probe, every range span, the PK-less fallbacks, and the single-stream statement).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Delta {
    /// Cursor column name (source-side).
    pub col: String,
    /// `>` for append (rows at the watermark are already loaded), `>=` for merge
    /// (the upsert dedupes, so re-reading the boundary is safe and loses nothing).
    /// Empty (`""`) only on B351 first/unwatermarked Append when only
    /// `upper_literal` is pinned with an open lower bound + `OR col IS NULL`.
    pub op: &'static str,
    /// Watermark as a ready-to-embed SQL literal (quoted if the type needs it).
    /// Empty when `op.is_empty()` (first/unwatermarked Append with B351 upper bound).
    pub literal: String,
    /// B351: Optional data-derived upper bound `M` (`cursor <= M`) for `Mode::Append`.
    pub upper_literal: Option<String>,
}

impl Delta {
    /// `true` when this delta carries a lower-bound watermark (`col > wm` or `col >= wm`).
    pub(crate) fn has_lower(&self) -> bool {
        !self.op.is_empty() && !self.literal.is_empty()
    }

    /// Render the SQL `AND ...` predicate fragment for this delta using a
    /// dialect-quoted column identifier `qcol` and literal wrapper `wrap_lit`
    /// (identity on Postgres/MySQL; `toDateTime64(lit, 6, 'UTC')` for ClickHouse
    /// DateTime/DateTime64 columns).
    ///
    /// - Lower bound only: ` AND {qcol} {op} {lo}`
    /// - Lower + upper bound (watermarked B351 Append): ` AND {qcol} {op} {lo} AND {qcol} <= {hi}`
    /// - Open lower + upper bound (first/unwatermarked B351 Append): ` AND ({qcol} <= {hi} OR {qcol} IS NULL)`
    pub(crate) fn sql_and_predicate(
        &self,
        qcol: &str,
        mut wrap_lit: impl FnMut(&str) -> String,
    ) -> String {
        match (self.has_lower(), self.upper_literal.as_deref()) {
            (true, None) => format!(" AND {qcol} {} {}", self.op, wrap_lit(&self.literal)),
            (true, Some(hi)) => format!(
                " AND {qcol} {} {} AND {qcol} <= {}",
                self.op,
                wrap_lit(&self.literal),
                wrap_lit(hi),
            ),
            (false, Some(hi)) => format!(" AND ({qcol} <= {} OR {qcol} IS NULL)", wrap_lit(hi)),
            (false, None) => String::new(),
        }
    }
}

/// B351: Outcome of probing `M = MAX(cursor)` on the source for `Mode::Append`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AppendMaxProbe {
    /// Probed a valid, lossless SQL literal `M` ready to embed as `cursor <= M`.
    Bound(String),
    /// Probed successfully and `MAX(cursor)` is `NULL` (no matching non-NULL rows).
    Empty,
    /// This source or cursor value/type cannot be safely pinned as a lossless SQL
    /// literal (e.g. Postgres `infinity`/`-infinity`, MySQL zero-date, non-SQL
    /// source) — fall back cleanly to unbounded Append.
    Unsupported,
}

fn is_plain_decimal_literal(s: &str) -> bool {
    let body = s
        .strip_prefix('-')
        .or_else(|| s.strip_prefix('+'))
        .unwrap_or(s);
    let Some((int_part, frac_part)) = body.split_once('.') else {
        return false;
    };
    !int_part.is_empty()
        && !frac_part.is_empty()
        && int_part.bytes().all(|b| b.is_ascii_digit())
        && frac_part.bytes().all(|b| b.is_ascii_digit())
}

fn looks_like_iso_temporal(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 10 {
        return false;
    }
    if !(b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit))
    {
        return false;
    }
    if b.len() == 10 {
        return true;
    }
    if b.len() < 19 || !matches!(b[10], b' ' | b'T') {
        return false;
    }
    if !(b[11..13].iter().all(u8::is_ascii_digit)
        && b[13] == b':'
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[16] == b':'
        && b[17..19].iter().all(u8::is_ascii_digit))
    {
        return false;
    }
    let rest = &s[19..];
    if rest.is_empty() {
        return true;
    }
    let after_frac = if let Some(frac) = rest.strip_prefix('.') {
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return false;
        }
        &frac[digits..]
    } else {
        rest
    };
    if after_frac.is_empty() || after_frac == "Z" {
        return true;
    }
    let Some(tz) = after_frac
        .strip_prefix('+')
        .or_else(|| after_frac.strip_prefix('-'))
    else {
        return false;
    };
    let tb = tz.as_bytes();
    (tb.len() == 2 && tb.iter().all(u8::is_ascii_digit))
        || (tb.len() == 5
            && tb[0..2].iter().all(u8::is_ascii_digit)
            && tb[2] == b':'
            && tb[3..5].iter().all(u8::is_ascii_digit))
        || (tb.len() == 8
            && tb[0..2].iter().all(u8::is_ascii_digit)
            && tb[2] == b':'
            && tb[3..5].iter().all(u8::is_ascii_digit)
            && tb[5] == b':'
            && tb[6..8].iter().all(u8::is_ascii_digit))
}

/// B351: Format a probed `MAX(cursor)` text value into a lossless SQL literal
/// for `cursor <= M`, or return `AppendMaxProbe::Unsupported` so the caller
/// falls back cleanly to unbounded Append instead of truncating or corrupting.
pub(crate) fn format_append_upper_literal(
    engine: &str,
    udt: &str,
    quoted: bool,
    raw: &str,
    quote_literal: impl FnOnce(&str) -> String,
) -> AppendMaxProbe {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "infinity" | "-infinity" | "+infinity" | "inf" | "-inf" | "nan"
    ) {
        return AppendMaxProbe::Unsupported;
    }
    if !quoted {
        if trimmed.is_empty() {
            return AppendMaxProbe::Unsupported;
        }
        if trimmed.parse::<i128>().is_ok() || is_plain_decimal_literal(trimmed) {
            return AppendMaxProbe::Bound(trimmed.to_string());
        }
        return AppendMaxProbe::Unsupported;
    }
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return AppendMaxProbe::Unsupported;
    }
    match engine {
        "postgres" => {
            if trimmed.is_empty() || lower.ends_with(" bc") || !looks_like_iso_temporal(trimmed) {
                return AppendMaxProbe::Unsupported;
            }
            AppendMaxProbe::Bound(quote_literal(trimmed))
        }
        "mysql" => {
            if trimmed.is_empty()
                || trimmed.starts_with("0000-00-00")
                || !looks_like_iso_temporal(trimmed)
            {
                return AppendMaxProbe::Unsupported;
            }
            AppendMaxProbe::Bound(quote_literal(trimmed))
        }
        "clickhouse" => {
            let mut inner = udt.trim();
            loop {
                if let Some(s) = inner
                    .strip_prefix("Nullable(")
                    .and_then(|s| s.strip_suffix(')'))
                {
                    inner = s.trim();
                    continue;
                }
                if let Some(s) = inner
                    .strip_prefix("LowCardinality(")
                    .and_then(|s| s.strip_suffix(')'))
                {
                    inner = s.trim();
                    continue;
                }
                break;
            }
            let head = inner.split('(').next().unwrap_or(inner).trim();
            if head == "String" {
                AppendMaxProbe::Bound(quote_literal(raw))
            } else if !trimmed.is_empty() && looks_like_iso_temporal(trimmed) {
                AppendMaxProbe::Bound(quote_literal(trimmed))
            } else {
                AppendMaxProbe::Unsupported
            }
        }
        _ => AppendMaxProbe::Unsupported,
    }
}

fn parse_iso_utc_ts(s: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    let normalized = s.trim().replace(' ', "T");
    if normalized.len() < 20 || !normalized.as_bytes().get(10).is_some_and(|&b| b == b'T') {
        return None;
    }
    let tail = &normalized[19..];
    if !(tail.ends_with('Z') || tail.contains('+') || tail.contains('-')) {
        return None;
    }
    let rfc = if let Some(sign_pos) = normalized[19..].rfind(|c| c == '+' || c == '-') {
        let abs_pos = 19 + sign_pos;
        let off = &normalized[abs_pos + 1..];
        if off.len() == 2 && off.bytes().all(|b| b.is_ascii_digit()) {
            format!("{normalized}:00")
        } else {
            normalized
        }
    } else {
        normalized
    };
    chrono::DateTime::parse_from_rfc3339(&rfc)
        .ok()
        .map(|dt| dt.with_timezone(&chrono::Utc))
}

fn parse_iso_naive_ts(s: &str) -> Option<chrono::NaiveDateTime> {
    let trimmed = s.trim();
    if trimmed.len() < 19 {
        return None;
    }
    let tail = &trimmed[19..];
    if tail.ends_with('Z') || tail.contains('+') || tail.contains('-') {
        return None;
    }
    let norm = trimmed.replace('T', " ");
    chrono::NaiveDateTime::parse_from_str(&norm, "%Y-%m-%d %H:%M:%S%.f").ok()
}

fn parse_iso_date(s: &str) -> Option<chrono::NaiveDate> {
    let trimmed = s.trim();
    if trimmed.len() != 10 {
        return None;
    }
    chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").ok()
}

fn compare_plain_decimal(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    fn split_dec(s: &str) -> Option<(bool, &str, &str)> {
        let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
            (true, r)
        } else if let Some(r) = s.strip_prefix('+') {
            (false, r)
        } else {
            (false, s)
        };
        let (int_p, frac_p) = match rest.split_once('.') {
            Some((i, f)) => (i, f),
            None => (rest, ""),
        };
        if int_p.is_empty()
            || !int_p.bytes().all(|c| c.is_ascii_digit())
            || !frac_p.bytes().all(|c| c.is_ascii_digit())
        {
            return None;
        }
        let int_norm = int_p.trim_start_matches('0');
        let frac_norm = frac_p.trim_end_matches('0');
        let is_zero = int_norm.is_empty() && frac_norm.is_empty();
        Some((neg && !is_zero, int_norm, frac_norm))
    }
    let (aneg, ai, af) = split_dec(a.trim())?;
    let (bneg, bi, bf) = split_dec(b.trim())?;
    match (aneg, bneg) {
        (true, false) => Some(std::cmp::Ordering::Less),
        (false, true) => Some(std::cmp::Ordering::Greater),
        (neg, _) => {
            let mag = ai
                .len()
                .cmp(&bi.len())
                .then_with(|| ai.cmp(bi))
                .then_with(|| af.cmp(bf));
            Some(if neg { mag.reverse() } else { mag })
        }
    }
}

/// B351: Returns `Some(true)` when probed upper bound `upper_lit` is proven
/// `<= lower_lit` (no new rows above watermark), `Some(false)` when proven
/// `> lower_lit`, and `None` when comparison is ambiguous (caller conservatively
/// proceeds with settle + bounded query).
pub(crate) fn append_upper_le_watermark(
    upper_lit: &str,
    lower_lit: &str,
    quoted: bool,
) -> Option<bool> {
    if upper_lit == lower_lit {
        return Some(true);
    }
    if !quoted {
        if let (Ok(u), Ok(l)) = (
            upper_lit.trim().parse::<i128>(),
            lower_lit.trim().parse::<i128>(),
        ) {
            return Some(u <= l);
        }
        return compare_plain_decimal(upper_lit, lower_lit)
            .map(|ord| ord != std::cmp::Ordering::Greater);
    }
    let u = upper_lit.strip_prefix('\'')?.strip_suffix('\'')?;
    let l = lower_lit.strip_prefix('\'')?.strip_suffix('\'')?;
    if u == l {
        return Some(true);
    }
    if let (Some(ut), Some(lt)) = (parse_iso_utc_ts(u), parse_iso_utc_ts(l)) {
        return Some(ut <= lt);
    }
    if let (Some(ut), Some(lt)) = (parse_iso_naive_ts(u), parse_iso_naive_ts(l)) {
        return Some(ut <= lt);
    }
    if let (Some(ud), Some(ld)) = (parse_iso_date(u), parse_iso_date(l)) {
        return Some(ud <= ld);
    }
    None
}

/// What the destination looks like before an incremental run.
#[derive(Clone, Debug)]
pub(crate) struct DestState {
    /// Does the final table exist? `false` → the run bootstraps as a full replace.
    pub exists: bool,
    /// `max(cursor)` in the destination as text; `None` when the table is empty.
    pub watermark: Option<String>,
}

/// Whether a cursor column's source type compares as a NUMBER: a positive
/// list, case-insensitive, over the Postgres, MySQL and ClickHouse spellings.
/// The sinks asked "not a date/timestamp?", so text/varchar/String and
/// ClickHouse DateTime64/Date32 cursors were treated as numeric, both
/// watermarks failed to parse, and the arbitration silently took the
/// destination's max — a regressed max re-landed rows (P2).
pub(crate) fn is_numeric_udt(udt: &str) -> bool {
    let lower = udt.trim().to_ascii_lowercase();
    let inner = lower
        .strip_prefix("nullable(")
        .and_then(|s| s.strip_suffix(')'))
        .unwrap_or(&lower);
    let head = inner
        .split(|c: char| c == '(' || c == ' ')
        .next()
        .unwrap_or(inner);
    matches!(
        head,
        "int2"
            | "int4"
            | "int8"
            | "smallint"
            | "integer"
            | "bigint"
            | "tinyint"
            | "mediumint"
            | "int"
            | "numeric"
            | "decimal"
            | "float4"
            | "float8"
            | "real"
            | "double"
            | "float"
            | "int16"
            | "int32"
            | "int64"
            | "int128"
            | "int256"
            | "uint8"
            | "uint16"
            | "uint32"
            | "uint64"
            | "uint128"
            | "uint256"
            | "float32"
            | "float64"
            | "decimal32"
            | "decimal64"
            | "decimal128"
            | "decimal256"
            | "oid"
    )
}

/// A Postgres numeric(p, s) as a destination decimal can hold it. PG15+
/// accepts a negative scale (numeric(5,-2) holds 9999900: p - s integer
/// digits) and a scale past the precision (numeric(2,5) holds 0.00012):
/// declared as-is they became Decimal(5,0), which stores 9999900 out of its
/// precision, and Decimal(2,5), which ClickHouse refuses (P2).
pub(crate) fn decimal_shape(p: i32, s: i32) -> (i32, i32) {
    if s < 0 {
        (p - s, 0)
    } else {
        (p.max(s), s)
    }
}

/// Compare two numeric watermark texts exactly: integers, decimals
/// (`-12.50`), and — through f64 — exponent forms. `None` when either is not
/// a number. Integers alone used to parse, so two DECIMAL cursors fell back
/// to string order and "9.75" beat "12.5": the watermark stalled on the
/// smaller value (P2, S7-16).
pub(crate) fn cmp_numeric_text(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    fn parts(s: &str) -> Option<(bool, &str, &str)> {
        let s = s.trim();
        let (neg, s) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        let (i, f) = s.split_once('.').unwrap_or((s, ""));
        if (i.is_empty() && f.is_empty())
            || !i.bytes().all(|c| c.is_ascii_digit())
            || !f.bytes().all(|c| c.is_ascii_digit())
        {
            return None;
        }
        Some((neg, i.trim_start_matches('0'), f.trim_end_matches('0')))
    }
    use std::cmp::Ordering;
    match (parts(a), parts(b)) {
        (Some((an, ai, af)), Some((bn, bi, bf))) => {
            let zero = |i: &str, f: &str| i.is_empty() && f.is_empty();
            let (an, bn) = (an && !zero(ai, af), bn && !zero(bi, bf));
            if an != bn {
                return Some(if an {
                    Ordering::Less
                } else {
                    Ordering::Greater
                });
            }
            let mag = ai
                .len()
                .cmp(&bi.len())
                .then_with(|| ai.cmp(bi))
                .then_with(|| af.cmp(bf));
            Some(if an { mag.reverse() } else { mag })
        }
        _ => {
            let (x, y) = (a.trim().parse::<f64>().ok()?, b.trim().parse::<f64>().ok()?);
            x.partial_cmp(&y)
        }
    }
}

/// The larger of two watermark texts — numeric cursors compare numerically,
/// text cursors (timestamps in the source's own rendering) lexicographically.
/// The order `wm_max` keeps, as an `Ordering` (`wm_max(Some(a), Some(b))`
/// is `b` exactly when `wm_cmp(b, a)` is `Greater`): numeric cursors compare
/// numerically, a parseable value beats an unparseable one, the rest
/// compare as text. Lets a caller tell "equal to the max" from "below it".
pub(crate) fn wm_cmp(x: &str, y: &str, numeric: bool) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if !numeric {
        return x.cmp(y);
    }
    match cmp_numeric_text(x, y) {
        Some(o) => o,
        None => match (cmp_numeric_text(x, x), cmp_numeric_text(y, y)) {
            (Some(_), None) => Ordering::Greater,
            (None, Some(_)) => Ordering::Less,
            _ => x.cmp(y),
        },
    }
}

pub(crate) fn wm_max(a: Option<String>, b: Option<String>, numeric: bool) -> Option<String> {
    match (a, b) {
        (Some(x), Some(y)) => {
            let x_wins = if numeric {
                match cmp_numeric_text(&x, &y) {
                    Some(o) => o != std::cmp::Ordering::Less,
                    None => match (cmp_numeric_text(&x, &x), cmp_numeric_text(&y, &y)) {
                        (Some(_), None) => true,
                        (None, Some(_)) => false,
                        _ => x >= y,
                    },
                }
            } else {
                x >= y
            };
            Some(if x_wins { x } else { y })
        }
        (a, None) => a,
        (None, b) => b,
    }
}

/// Pick the fresher of a STATE watermark and a DATA watermark. Numeric cursors
/// compare numerically; text (timestamps render sortably) lexicographically.
/// An unparseable state value loses to the data max — the safe direction: worst
/// case is a bounded re-read, never a skip. (One copy — the 0.3.0-reviewed
/// semantics; per-sink clones of this drifted once already.)
pub(crate) fn wm_pick(numeric: bool, state: String, data: String) -> String {
    if numeric {
        match cmp_numeric_text(&state, &data) {
            Some(o) if o != std::cmp::Ordering::Less => state,
            Some(_) => data,
            None if cmp_numeric_text(&state, &state).is_some() => state,
            None => data,
        }
    } else if state >= data {
        state
    } else {
        data
    }
}

/// How a sink arbitrates when BOTH a state row and a data max exist — this
/// differs BY DESIGN with the sink's atomicity, it is not drift:
pub(crate) enum WmArbitration {
    /// The state row is written in the SAME transaction as the land (Postgres):
    /// it is authoritative alone, and the data max is deliberately distrusted —
    /// foreign writes to the destination would poison it.
    StateAuthoritative,
    /// The state write lands AFTER the swap (ClickHouse ATTACH, MySQL RENAME,
    /// BigQuery copy job): a crash between them leaves state one run behind, so
    /// the effective watermark is the fresher of the two.
    ///
    /// This is a real safety net and it covers the common direction: when the
    /// replace moved the cursor FORWARD, the data max is higher than the stale
    /// state row, the data max wins, and the next append does not re-land rows
    /// the replace already holds.
    ///
    /// It does NOT cover the other direction, and the comment here used to say
    /// "never a skip", which was wrong. If the replace moved the cursor
    /// BACKWARD — the source shrank, a partition was dropped, a purge ran —
    /// the stale state row is the HIGHER value and wins, so the next append
    /// starts above the data that is actually there and skips whatever lands
    /// in between. `Greatest` cannot tell that case from an ordinary foreign
    /// delete against the destination, where trusting the state row is exactly
    /// right. Telling them apart needs to know whether the last replace
    /// finished its bookkeeping, which is what the `pending` column in 0.56.0
    /// records. Until then this is a partial guard, and saying so is the point
    /// of this paragraph.
    Greatest { numeric: bool },
}

/// The incremental-watermark DECISION shared by every sink (the fetches stay
/// per-sink — each database reads its own state its own way, as lazily as it
/// likes). Invariants, from the 0.3.0 review, in one place instead of four:
///
/// - a missing own-state row with SIBLING rows present fails loudly (fan-in:
///   the shared data max belongs to the most advanced source — falling back
///   would silently skip THIS source's backlog),
/// - no state anywhere → the data max is the only truth,
/// - both present → per-sink [`WmArbitration`].
pub(crate) fn resolve_watermark(
    own_state: Option<String>,
    data_max: Option<String>,
    sibling_state_rows: bool,
    arb: WmArbitration,
    dest: &str,
    source_id: &str,
) -> crate::error::Result<Option<String>> {
    match own_state {
        Some(s) => Ok(Some(match arb {
            WmArbitration::StateAuthoritative => s,
            // Sibling state rows mean FAN-IN, and the data max covers the
            // other sources' rows too: source B at 40 reading max(40, 100)
            // resumes at 100 and its 41..100 are never loaded — green
            // (MASTER M-5). With siblings present the state row alone is the
            // truth; the data max only arbitrates a single-source table.
            WmArbitration::Greatest { .. } if sibling_state_rows => s,
            WmArbitration::Greatest { numeric } => match data_max {
                Some(d) => wm_pick(numeric, s, d),
                None => s,
            },
        })),
        None if sibling_state_rows => Err(crate::error::Error::InvalidInput(format!(
            "destination {dest} has state rows from other sources but none for \
             '{source_id}' — a data-derived watermark would be wrong here. \
             Run mode='replace' to rebuild, or seed a state row manually"
        ))),
        None => Ok(data_max),
    }
}

#[cfg(test)]
mod wm_tests {
    /// P2: a projection that drops the cursor keeps it for span planning.
    #[test]
    fn a_projection_without_the_cursor_still_knows_it() {
        let col = |n: &str, udt: &str| super::ColumnPlan {
            name: n.into(),
            nullable: false,
            int_pk: n == "id",
            native_ddl: None,
            udt: udt.into(),
            precision: None,
            scale: None,
            base: None,
        };
        let mut plan = super::TablePlan {
            engine: "mysql",
            cols: vec![col("id", "int"), col("name", "varchar")],
            cursor: Some("id".into()),
            pk_cols: vec!["id".into()],
            cursor_col: None,
            pg_rel: None,
        };
        // As read_impl narrows a projection to ["name"].
        plan.cursor_col = plan.cursor_plan().cloned();
        plan.cols.retain(|c| c.name == "name");
        assert_eq!(plan.cursor_plan().map(|c| c.udt.as_str()), Some("int"));
        plan.cursor = Some("other".into());
        assert!(
            plan.cursor_plan().is_none(),
            "a different cursor is not the kept one"
        );
    }

    /// N6: the spans ask the SOURCE whether the cursor can be NULL, not the
    /// flag a sink rewrote for its own DDL.
    #[test]
    fn the_spans_see_the_source_cursor_nullability() {
        let mut plan = super::TablePlan {
            engine: "postgres",
            cols: vec![super::ColumnPlan {
                name: "c".into(),
                nullable: true,
                int_pk: false,
                native_ddl: None,
                udt: "int4".into(),
                precision: None,
                scale: None,
                base: None,
            }],
            cursor: Some("c".into()),
            pk_cols: vec![],
            cursor_col: None,
            pg_rel: None,
        };
        // As the pipeline keeps it, then as the ClickHouse sink adjusts it.
        plan.cursor_col = plan.cursor_plan().cloned();
        plan.cols[0].nullable = false;
        assert!(plan.source_cursor_nullable());
        // No kept column: the plan's own flag, and no cursor at all is the
        // safe answer, nullable.
        plan.cursor_col = None;
        assert!(!plan.source_cursor_nullable());
        plan.cursor = Some("gone".into());
        assert!(plan.source_cursor_nullable());
    }

    /// P2: numeric(5,-2) needs 7 integer digits; numeric(2,5) needs p >= s.
    #[test]
    fn decimal_shape_widens_negative_and_oversized_scales() {
        assert_eq!(super::decimal_shape(5, -2), (7, 0));
        assert_eq!(super::decimal_shape(2, 5), (5, 5));
        assert_eq!(super::decimal_shape(10, 2), (10, 2));
    }

    /// P2: only number types arbitrate numerically.
    #[test]
    fn numeric_cursor_types_are_a_positive_list() {
        for t in [
            "int8",
            "INT",
            "bigint",
            "numeric",
            "decimal(10,2)",
            "UInt64",
            "Nullable(Int32)",
            "Float64",
            "double",
        ] {
            assert!(super::is_numeric_udt(t), "{t}");
        }
        for t in [
            "text",
            "varchar",
            "String",
            "DateTime64(3)",
            "Date32",
            "timestamptz",
            "date",
            "uuid",
            "bool",
        ] {
            assert!(!super::is_numeric_udt(t), "{t}");
        }
    }

    /// P2 (S7-16): DECIMAL watermarks compare as numbers, not text.
    #[test]
    fn decimal_watermarks_compare_numerically() {
        use std::cmp::Ordering::*;
        assert_eq!(super::cmp_numeric_text("12.5", "9.75"), Some(Greater));
        assert_eq!(super::cmp_numeric_text("-12.5", "-9.75"), Some(Less));
        assert_eq!(super::cmp_numeric_text("1.50", "1.5"), Some(Equal));
        assert_eq!(super::cmp_numeric_text("-0.0", "0"), Some(Equal));
        assert_eq!(super::cmp_numeric_text("100", "99.999"), Some(Greater));
        assert_eq!(super::cmp_numeric_text("1e3", "999.5"), Some(Greater));
        assert_eq!(super::cmp_numeric_text("abc", "1"), None);
        assert_eq!(
            super::wm_max(Some("9.75".into()), Some("12.5".into()), true).as_deref(),
            Some("12.5")
        );
        assert_eq!(super::wm_pick(true, "9.75".into(), "12.5".into()), "12.5");
        assert_eq!(super::wm_pick(true, "12.5".into(), "9.75".into()), "12.5");
        assert_eq!(super::wm_pick(true, "junk".into(), "9.75".into()), "9.75");
    }

    use super::*;

    #[test]
    fn resolve_watermark_holds_the_three_invariants() {
        use WmArbitration::*;
        let r = |o: Option<&str>, d: Option<&str>, sib, arb| {
            resolve_watermark(
                o.map(String::from),
                d.map(String::from),
                sib,
                arb,
                "t",
                "src",
            )
        };
        // state-authoritative: data max is ignored when a state row exists
        assert_eq!(
            r(Some("5"), Some("9"), false, StateAuthoritative).unwrap(),
            Some("5".into())
        );
        // greatest: fresher of the two, garbage state loses
        assert_eq!(
            r(Some("5"), Some("9"), false, Greatest { numeric: true }).unwrap(),
            Some("9".into())
        );
        // MASTER M-5: with sibling state rows the state row is authoritative
        // — max(own, data) would adopt a more advanced sibling's cursor and
        // skip this source's backlog.
        assert_eq!(
            r(Some("40"), Some("100"), true, Greatest { numeric: true }).unwrap(),
            Some("40".into())
        );
        assert_eq!(
            r(Some("40"), Some("100"), true, StateAuthoritative).unwrap(),
            Some("40".into())
        );
        assert_eq!(
            r(
                Some("garbage"),
                Some("9"),
                false,
                Greatest { numeric: true }
            )
            .unwrap(),
            Some("9".into())
        );
        // fan-in: no own row + siblings = loud error
        assert!(r(None, Some("9"), true, Greatest { numeric: true }).is_err());
        assert!(r(None, None, true, StateAuthoritative).is_err());
        // no state anywhere: data is the only truth
        assert_eq!(
            r(None, Some("9"), false, StateAuthoritative).unwrap(),
            Some("9".into())
        );
        assert_eq!(
            r(None, None, false, Greatest { numeric: false }).unwrap(),
            None
        );
    }

    /// What `Greatest` does and does not protect, both pinned.
    ///
    /// The audit filed the swap-before-state ordering on ClickHouse, MySQL and
    /// BigQuery as unguarded. Half of that was already wrong: `Greatest` is the
    /// guard, and it has been there the whole time. This test says which half.
    #[test]
    fn greatest_covers_a_stale_state_row_forward_but_not_backward() {
        use WmArbitration::*;
        let r = |o: &str, d: &str| {
            resolve_watermark(
                Some(o.into()),
                Some(d.into()),
                false,
                Greatest { numeric: true },
                "t",
                "src",
            )
            .unwrap()
            .unwrap()
        };
        // COVERED. A replace moved the cursor forward and then failed before
        // clearing state. The stale row says 100, the table actually holds
        // 5000. Taking 5000 means the next append does not re-land 100..5000 —
        // which on a keyless destination would be 4900 duplicate rows under a
        // green run.
        assert_eq!(r("100", "5000"), "5000");
        // NOT COVERED, and this assertion exists to keep that visible. The
        // replace moved the cursor BACKWARD (the source shrank) and then failed
        // the same way. The stale row says 5000, the table holds 3000, and 5000
        // wins — so rows landing in 3000..5000 later are skipped. `Greatest`
        // cannot distinguish this from a foreign delete against the
        // destination, where trusting 5000 is correct. 0.56.0's `pending`
        // column is what tells the two apart; until then this is the gap.
        assert_eq!(r("5000", "3000"), "5000");
    }
}

#[cfg(test)]
mod auto_cursor_tests {
    fn col(n: &str, int_pk: bool) -> super::ColumnPlan {
        super::ColumnPlan {
            name: n.into(),
            nullable: false,
            int_pk,
            native_ddl: None,
            udt: if int_pk { "int" } else { "varchar" }.into(),
            precision: None,
            scale: None,
            base: None,
        }
    }

    /// D6: the integer part of a composite key is never an incremental cursor.
    #[test]
    fn a_composite_keys_integer_part_is_not_an_incremental_cursor() {
        let composite = super::TablePlan {
            engine: "mysql",
            cols: vec![col("tenant_id", true), col("sku", false)],
            cursor: None,
            pk_cols: vec!["tenant_id".into(), "sku".into()],
            cursor_col: None,
            pg_rel: None,
        };
        assert_eq!(composite.auto_cursor(), None);
        assert_eq!(composite.single_int_pk().as_deref(), Some("tenant_id"));
        let single = super::TablePlan {
            pk_cols: vec!["tenant_id".into()],
            cols: vec![col("tenant_id", true), col("sku", false)],
            ..composite
        };
        assert_eq!(single.auto_cursor().as_deref(), Some("tenant_id"));
    }

    #[test]
    fn format_source_type_and_rejected_cols_preserve_precision_and_scale() {
        assert_eq!(
            super::format_source_type("decimal", Some(40), Some(2), Some("decimal(40,2)")),
            "decimal(40,2)"
        );
        assert_eq!(
            super::format_source_type("numeric", Some(50), None, Some("numeric(50,10)")),
            "numeric(50,10)"
        );
        assert_eq!(
            super::format_source_type("numeric", Some(50), None, None),
            "numeric(50)"
        );
        assert_eq!(
            super::format_source_type("numeric", None, None, None),
            "unconstrained numeric"
        );
        assert_eq!(
            super::format_source_type(
                "varchar",
                None,
                None,
                Some("varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
            ),
            "varchar(255)"
        );
        assert_eq!(
            super::format_source_type("geometry", None, None, None),
            "geometry"
        );
        let msg = super::format_wire_rejection(
            &[
                super::RejectedCol::cast("amt", "decimal(40,2)", "DECIMAL up to 38 digits"),
                super::RejectedCol::cast("rate", "decimal(65,30)", "DECIMAL up to 38 digits"),
                super::RejectedCol::cast("amt", "decimal(40,2)", "column name invalid"),
                super::RejectedCol::cast("shape", "geometry", "geometry is not supported"),
            ],
            0,
            "",
        );
        assert_eq!(
            msg,
            "Columns its wire format can't carry: amt (decimal(40,2)), rate (decimal(65,30)), shape (geometry) — cast them in a source view (for CDC, alter the column type at the source instead of a view). Limits: DECIMAL up to 38 digits; column name invalid; geometry is not supported."
        );
        assert_eq!(msg.matches("amt (decimal(40,2))").count(), 1);
        let mismatch = super::format_wire_rejection(
            &[super::RejectedCol::dest_mismatch(
                "flag",
                "bool",
                "existing BigQuery column is INT64 while Parquet/binary lane writes BOOL",
            )],
            "BigQuery: ".chars().count(),
            "",
        );
        assert!(mismatch.contains("run Resync (mode='replace')"), "{mismatch}");
        assert!(!mismatch.contains("cast"), "{mismatch}");

        let rename_one = super::format_wire_rejection(
            &[super::RejectedCol::rename(
                "order-id",
                "bigint",
                "BigQuery column names must match [A-Za-z_][A-Za-z0-9_]* and be <= 300 characters",
            )],
            "BigQuery: ".chars().count(),
            "",
        );
        assert!(rename_one.contains("Invalid column name: order-id (bigint) — rename it at the source"), "{rename_one}");
        assert!(!rename_one.contains("cast"), "{rename_one}");

        let rename_two = super::format_wire_rejection(
            &[
                super::RejectedCol::rename("order-id", "bigint", "bad name"),
                super::RejectedCol::rename("1st_col", "text", "bad name"),
            ],
            "BigQuery: ".chars().count(),
            "",
        );
        assert!(rename_two.contains("Invalid column names: order-id (bigint), 1st_col (text) — rename them at the source"), "{rename_two}");
        assert!(!rename_two.contains("cast"), "{rename_two}");

        let mixed = super::format_wire_rejection(
            &[
                super::RejectedCol::rename("order-id", "bigint", "bad name"),
                super::RejectedCol::cast("amt", "decimal(40,2)", "DECIMAL up to 38 digits"),
            ],
            "BigQuery: ".chars().count(),
            "",
        );
        assert!(mixed.contains("Columns its wire format can't carry: order-id (bigint), amt (decimal(40,2)) — cast or rename them"), "{mixed}");

        // 10 realistic columns with 175-char outer CDC prefix fit completely (advice + Limits:) inside 2000 chars.
        let ten: Vec<super::RejectedCol> = [
            ("total_amount_usd", "decimal(40,2)"),
            ("net_tax_rate", "decimal(50,6)"),
            ("gross_revenue_amt", "decimal(45,4)"),
            ("unit_cost_price", "decimal(39,2)"),
            ("discount_amount", "decimal(42,3)"),
            ("freight_charge", "decimal(48,2)"),
            ("handling_fee_usd", "decimal(44,4)"),
            ("invoice_balance", "decimal(55,8)"),
            ("credit_limit_amt", "decimal(60,2)"),
            ("settlement_total", "decimal(65,10)"),
        ]
        .into_iter()
        .map(|(n, t)| super::RejectedCol::cast(n, t, "BigQuery DECIMAL/NUMERIC precision is up to 38 digits"))
        .collect();
        let cdc_prefix = "slot group 1/2 (public.orders_1) failed: invalid input: log_based: bootstrap of 'public.financial_transactions' failed (no state written; retry re-bootstraps): ";
        assert_eq!(cdc_prefix.chars().count(), 160);
        let msg10 = super::format_wire_rejection(&ten, "BigQuery: ".chars().count(), "");
        assert!(175 + "BigQuery: ".chars().count() + msg10.chars().count() <= 2000, "{msg10}");
        let full10 = format!("{cdc_prefix}BigQuery: {msg10}");
        assert!(full10.chars().count() <= 2000, "{full10}");
        assert!(!msg10.contains(" more — cast them"), "{msg10}");
        assert!(full10.contains(" — cast them in a source view (for CDC, alter the column type at the source instead of a view)."), "{full10}");
        assert!(full10.contains("Limits: BigQuery DECIMAL/NUMERIC precision is up to 38 digits."), "{full10}");
        for c in &ten {
            assert!(full10.contains(&c.name), "missing {}: {full10}", c.name);
        }

        // 120 columns truncate before ` — cast them`, keeping ENTIRE message strictly within 2000 chars.
        let many: Vec<super::RejectedCol> = (0..120)
            .map(|i| super::RejectedCol::cast(format!("very_long_column_name_{i:03}"), "decimal(45,2)", "DECIMAL up to 38 digits"))
            .collect();
        let msg120 = super::format_wire_rejection(&many, "BigQuery: ".chars().count(), "");
        assert!(175 + "BigQuery: ".chars().count() + msg120.chars().count() <= 2000, "{msg120}");
        assert!(msg120.contains(" more — cast them"), "{msg120}");
        assert!(msg120.contains("in a source view (for CDC, alter the column type at the source instead of a view)."), "{msg120}");
        assert!(msg120.contains("Limits: DECIMAL up to 38 digits."), "{msg120}");
    }

    #[test]
    fn b327_40_bq_cols_one_type_fits_entire_message_in_2000() {
        let cols: Vec<super::RejectedCol> = (0..40)
            .map(|i| {
                super::RejectedCol::cast(
                    format!("col_{i:02}_amount"),
                    "decimal(40,2)",
                    "BigQuery DECIMAL/NUMERIC precision is up to 38 digits",
                )
            })
            .collect();
        let pfx = "BigQuery: ";
        let msg = super::format_wire_rejection(&cols, pfx.chars().count(), "");
        let total = 175 + pfx.chars().count() + msg.chars().count();
        assert!(total <= 2000, "total={total}: {msg}");
        assert!(!msg.contains(" more — cast them"), "{msg}");
        assert!(msg.contains(" — cast them in a source view (for CDC, alter the column type at the source instead of a view)."), "{msg}");
        assert!(msg.contains("Limits: BigQuery DECIMAL/NUMERIC precision is up to 38 digits."), "{msg}");
        for c in &cols {
            assert!(msg.contains(&c.name), "missing {}: {msg}", c.name);
        }
    }

    #[test]
    fn b327_40_iceberg_cols_four_types_fits_entire_message_in_2000() {
        let types = [
            ("decimal(40,2)", "Iceberg DECIMAL precision is up to 38 digits"),
            ("geometry", "geometry is not supported on Iceberg Parquet"),
            ("inet", "inet is not supported on Iceberg Parquet"),
            ("interval", "interval is not supported on Iceberg Parquet"),
        ];
        let cols: Vec<super::RejectedCol> = (0..40)
            .map(|i| {
                let (ty, lim) = types[i % 4];
                super::RejectedCol::cast(format!("col_{i:02}"), ty, lim)
            })
            .collect();
        for pfx in ["Iceberg: ", "table public.financial_transactions: "] {
            let msg = super::format_wire_rejection(&cols, pfx.chars().count(), "");
            let total = 175 + pfx.chars().count() + msg.chars().count();
            assert!(total <= 2000, "pfx={pfx:?} total={total}: {msg}");
            assert!(!msg.contains(" more — cast them"), "{pfx:?}: {msg}");
            assert!(msg.contains(" — cast them in a source view (for CDC, alter the column type at the source instead of a view)."), "{pfx:?}: {msg}");
            assert!(msg.contains("Limits: Iceberg DECIMAL precision is up to 38 digits; geometry is not supported on Iceberg Parquet; inet is not supported on Iceberg Parquet; interval is not supported on Iceberg Parquet."), "{pfx:?}: {msg}");
            for c in &cols {
                assert!(msg.contains(&c.name), "{pfx:?} missing {}: {msg}", c.name);
            }
        }
    }

    #[test]
    fn b327_huge_cols_and_limits_cap_cleanly_within_2000() {
        let cols: Vec<super::RejectedCol> = (0..120)
            .map(|i| {
                super::RejectedCol::cast(
                    format!("very_long_column_name_{i:03}"),
                    "decimal(45,2)",
                    format!(
                        "Destination limit {:02}: column type variant_{:02} exceeds supported precision and wire constraints",
                        i % 30,
                        i % 30
                    ),
                )
            })
            .collect();
        let pfx = "BigQuery: ";
        let msg = super::format_wire_rejection(&cols, pfx.chars().count(), "");
        let total = 175 + pfx.chars().count() + msg.chars().count();
        assert!(total <= 2000, "total={total}: {msg}");
        assert!(msg.contains(" more — cast them"), "{msg}");
        assert!(msg.contains("in a source view (for CDC, alter the column type at the source instead of a view)."), "{msg}");
        assert!(msg.contains("Limits: Destination limit 00:"), "{msg}");
        assert!(msg.contains("; and ") && msg.contains(" more limits."), "{msg}");

        // Singular remainder wording when exactly 1 limit is omitted.
        let two_lim_cols = vec![
            super::RejectedCol::cast(
                "col_00_amount",
                "decimal(40,2)",
                format!("First long destination limit: {}", "precision ".repeat(80)),
            ),
            super::RejectedCol::cast(
                "col_01_shape",
                "geometry",
                format!("Second long destination limit: {}", "spatial ".repeat(100)),
            ),
        ];
        let msg_two = super::format_wire_rejection(&two_lim_cols, pfx.chars().count(), "");
        let total_two = 175 + pfx.chars().count() + msg_two.chars().count();
        assert!(total_two <= 2000, "total_two={total_two}: {msg_two}");
        assert!(msg_two.contains("; and 1 more limit."), "{msg_two}");
    }

    #[test]
    fn b327_all_four_branches_fit_entire_message_in_2000() {
        let pfx = "BigQuery: ";
        let cast_cols: Vec<super::RejectedCol> = (0..120)
            .map(|i| super::RejectedCol::cast(format!("very_long_column_name_{i:03}"), "decimal(45,2)", "BigQuery DECIMAL/NUMERIC precision is up to 38 digits"))
            .collect();
        let rename_cols: Vec<super::RejectedCol> = (0..120)
            .map(|i| super::RejectedCol::rename(format!("very-long-bad-name-{i:03}"), "text", "BigQuery column names must match [A-Za-z_][A-Za-z0-9_]* and be <= 300 characters"))
            .collect();
        let mut mixed_cols = Vec::new();
        for i in 0..120 {
            if i % 2 == 0 {
                mixed_cols.push(super::RejectedCol::rename(format!("very-long-bad-name-{i:03}"), "decimal(45,2)", "BigQuery column names must match [A-Za-z_][A-Za-z0-9_]* and be <= 300 characters"));
            } else {
                mixed_cols.push(super::RejectedCol::cast(format!("very-long-bad-name-{i:03}"), "decimal(45,2)", "BigQuery DECIMAL/NUMERIC precision is up to 38 digits"));
            }
        }
        let dest_cols: Vec<super::RejectedCol> = (0..120)
            .map(|i| super::RejectedCol::dest_mismatch(format!("very_long_column_name_{i:03}"), "bool", "existing BigQuery column is INT64 (legacy text lane) while Parquet/binary lane writes BOOL"))
            .collect();

        for (label, cols, expected_mark, expected_advice) in [
            (
                "cast",
                &cast_cols,
                " — cast them",
                "in a source view (for CDC, alter the column type at the source instead of a view).",
            ),
            (
                "rename",
                &rename_cols,
                " — rename them at the source",
                "(sheet/CSV header) or alias in a source view (for CDC, rename the column at the source instead of a view).",
            ),
            (
                "mixed",
                &mixed_cols,
                " — cast or rename them",
                "in a source view (for CDC, alter or rename the column at the source instead of a view).",
            ),
            (
                "dest",
                &dest_cols,
                " — run Resync",
                "(mode='replace') or change the destination column type (or use parallel<=3 for the text lane).",
            ),
        ] {
            let msg = super::format_wire_rejection(cols, pfx.chars().count(), "");
            let total = 175 + pfx.chars().count() + msg.chars().count();
            assert!(total <= 2000, "{label} total={total}: {msg}");
            assert!(msg.contains(" more — "), "{label}: {msg}");
            assert!(msg.contains(expected_mark), "{label}: {msg}");
            assert!(msg.contains(expected_advice), "{label}: {msg}");
            assert!(msg.contains("Limits: "), "{label}: {msg}");
        }
    }

    #[test]
    fn b351_delta_predicate_and_dialect_upper_literal_formatting() {
        use super::{append_upper_le_watermark, format_append_upper_literal, AppendMaxProbe, Delta};

        let pg_q = |s: &str| format!("'{}'", s.replace('\'', "''"));
        let my_q = |s: &str| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"));

        // First copy (open lower + upper): includes OR col IS NULL.
        let first_d = Delta {
            col: "created_at".into(),
            op: "",
            literal: String::new(),
            upper_literal: Some("'2026-12-31 23:59:59.123456+00'".into()),
        };
        assert!(!first_d.has_lower());
        assert_eq!(
            first_d.sql_and_predicate("\"created_at\"", |s| s.to_string()),
            " AND (\"created_at\" <= '2026-12-31 23:59:59.123456+00' OR \"created_at\" IS NULL)"
        );

        // Watermarked Append (lower + upper): col > wm AND col <= M.
        let wm_d = Delta {
            col: "id".into(),
            op: ">",
            literal: "50".into(),
            upper_literal: Some("100".into()),
        };
        assert!(wm_d.has_lower());
        assert_eq!(
            wm_d.sql_and_predicate("\"id\"", |s| s.to_string()),
            " AND \"id\" > 50 AND \"id\" <= 100"
        );

        // ClickHouse DateTime64 wraps both bounds in toDateTime64(..., 6, 'UTC').
        let ch_d = Delta {
            col: "ts".into(),
            op: ">",
            literal: "'2026-12-31 10:00:00.000001'".into(),
            upper_literal: Some("'2026-12-31 10:05:00.987654'".into()),
        };
        assert_eq!(
            ch_d.sql_and_predicate("`ts`", |lit| format!("toDateTime64({lit}, 6, 'UTC')")),
            " AND `ts` > toDateTime64('2026-12-31 10:00:00.000001', 6, 'UTC') \
             AND `ts` <= toDateTime64('2026-12-31 10:05:00.987654', 6, 'UTC')"
        );

        // Postgres full-precision formatting + infinity/BC fallback.
        assert_eq!(
            format_append_upper_literal("postgres", "timestamptz", true, "2026-12-31 23:59:59.123456+00", pg_q),
            AppendMaxProbe::Bound("'2026-12-31 23:59:59.123456+00'".into())
        );
        assert_eq!(
            format_append_upper_literal("postgres", "timestamp", true, "2026-12-31 23:59:59.654321", pg_q),
            AppendMaxProbe::Bound("'2026-12-31 23:59:59.654321'".into())
        );
        assert_eq!(
            format_append_upper_literal("postgres", "date", true, "2026-12-31", pg_q),
            AppendMaxProbe::Bound("'2026-12-31'".into())
        );
        assert_eq!(
            format_append_upper_literal("postgres", "int8", false, "9223372036854775807", pg_q),
            AppendMaxProbe::Bound("9223372036854775807".into())
        );
        assert_eq!(
            format_append_upper_literal("postgres", "numeric", false, "12345.678900", pg_q),
            AppendMaxProbe::Bound("12345.678900".into())
        );
        assert_eq!(
            format_append_upper_literal("postgres", "timestamptz", true, "infinity", pg_q),
            AppendMaxProbe::Unsupported
        );
        assert_eq!(
            format_append_upper_literal("postgres", "timestamptz", true, "-infinity", pg_q),
            AppendMaxProbe::Unsupported
        );
        assert_eq!(
            format_append_upper_literal("postgres", "date", true, "4713-01-01 BC", pg_q),
            AppendMaxProbe::Unsupported
        );

        // MySQL full-precision formatting + zero-date fallback.
        assert_eq!(
            format_append_upper_literal("mysql", "datetime", true, "2026-12-31 23:59:59.123456", my_q),
            AppendMaxProbe::Bound("'2026-12-31 23:59:59.123456'".into())
        );
        assert_eq!(
            format_append_upper_literal("mysql", "bigint", false, "18446744073709551615", my_q),
            AppendMaxProbe::Bound("18446744073709551615".into())
        );
        assert_eq!(
            format_append_upper_literal("mysql", "datetime", true, "0000-00-00 00:00:00", my_q),
            AppendMaxProbe::Unsupported
        );

        // ClickHouse DateTime64 + Nullable wrapper + String + control-char fallback.
        assert_eq!(
            format_append_upper_literal("clickhouse", "Nullable(DateTime64(6, 'UTC'))", true, "2026-12-31 23:59:59.123456", my_q),
            AppendMaxProbe::Bound("'2026-12-31 23:59:59.123456'".into())
        );
        assert_eq!(
            format_append_upper_literal("clickhouse", "UInt64", false, "18446744073709551615", my_q),
            AppendMaxProbe::Bound("18446744073709551615".into())
        );
        assert_eq!(
            format_append_upper_literal("clickhouse", "String", true, "k\\1'a", my_q),
            AppendMaxProbe::Bound("'k\\\\1''a'".into())
        );
        assert_eq!(
            format_append_upper_literal("clickhouse", "String", true, "bad\nline", my_q),
            AppendMaxProbe::Unsupported
        );

        // B351: Typed watermark <= comparison across ints, decimals, timestamps, dates, strings.
        assert_eq!(append_upper_le_watermark("50", "50", false), Some(true));
        assert_eq!(append_upper_le_watermark("40", "50", false), Some(true));
        assert_eq!(append_upper_le_watermark("51", "50", false), Some(false));
        assert_eq!(append_upper_le_watermark("12.500", "12.5", false), Some(true));
        assert_eq!(append_upper_le_watermark("12.501", "12.5", false), Some(false));
        assert_eq!(
            append_upper_le_watermark(
                "'2026-12-31 23:59:59+00'",
                "'2026-12-31 23:59:59.000000+00'",
                true,
            ),
            Some(true)
        );
        assert_eq!(
            append_upper_le_watermark(
                "'2026-12-31 23:59:59.000001+00'",
                "'2026-12-31 23:59:59+00'",
                true,
            ),
            Some(false)
        );
        assert_eq!(
            append_upper_le_watermark(
                "'2026-12-31 23:59:59'",
                "'2026-12-31 23:59:59.000000'",
                true,
            ),
            Some(true)
        );
        assert_eq!(
            append_upper_le_watermark("'2026-12-31'", "'2026-12-31'", true),
            Some(true)
        );
        assert_eq!(
            append_upper_le_watermark("'2026-12-30'", "'2026-12-31'", true),
            Some(true)
        );
        assert_eq!(
            append_upper_le_watermark("'2027-01-01'", "'2026-12-31'", true),
            Some(false)
        );
        assert_eq!(append_upper_le_watermark("'abc'", "'abc'", true), Some(true));
        // Arbitrary non-temporal strings stay conservative when not equal (DB collation).
        assert_eq!(append_upper_le_watermark("'a'", "'b'", true), None);
    }
}
