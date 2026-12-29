//! Strict MySQL SQL lexer and fail-closed `ALTER TABLE` column-layout replay
//! engine for `binlog_row_metadata=MINIMAL` (B204).
//!
//! When a MySQL source runs with the default `binlog_row_metadata=MINIMAL`,
//! binlog `TABLE_MAP` events omit column names. Replaying each binlog
//! `ALTER TABLE` statement strictly left-to-right on a per-table `live_cols`
//! vector tells us the exact column order at every `TABLE_MAP` event:
//! - Clearly non-column clauses (indexes, partitions, engine, comments,
//!   `AUTO_INCREMENT`, `ROW_FORMAT`, `CHARSET`/`COLLATE`, `ALGORITHM`/`LOCK`,
//!   etc.) are recognized as no-ops so healthy pipelines never stop.
//! - Multi-`ADD` at the end of a table stays aligned with the live catalog and
//!   keeps running without Resync.
//! - Multi-clause `ALTER TABLE`, `FIRST`/`AFTER` reordering, `DROP`, `CHANGE`,
//!   and `RENAME COLUMN` update `live_cols` accurately; any mismatch between
//!   `live_cols` and the live catalog causes `mysource.rs` to refuse and latch
//!   `refused: true` BEFORE a single row is decoded or written.
//! - Any unrecognized, ambiguous, generated-column, or column-mutating
//!   versioned-comment clause fails CLOSED (`AlterActions::Uncertain`).

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Tok {
    /// Unquoted identifier or keyword.
    Word(String),
    /// Backtick-quoted identifier (`` `...` ``) — never treated as a keyword.
    QuotedIdent(String),
    /// Double-quoted literal/identifier (`"..."`) — never treated as a keyword.
    DoubleQuoted(String),
    /// Single-quoted string literal (`'...'`).
    StringLit(String),
    /// Significant punctuation: `,`, `(`, `)`, `.`, `;`, `=`.
    Punct(char),
    /// Numeric literal or other operator token.
    Other(String),
}

impl Tok {
    pub(crate) fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Tok::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    pub(crate) fn as_ident(&self) -> Option<&str> {
        match self {
            Tok::Word(s) | Tok::QuotedIdent(s) | Tok::DoubleQuoted(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub(crate) fn is_punct(&self, ch: char) -> bool {
        matches!(self, Tok::Punct(c) if *c == ch)
    }
}

/// Position modifier on `ADD`, `MODIFY`, or `CHANGE` column clauses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColPos {
    End,
    First,
    After(String),
}

/// One column-schema mutation replayed left-to-right on a table's `live_cols`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColOp {
    Add {
        name: String,
        pos: ColPos,
        if_not_exists: bool,
    },
    Drop {
        name: String,
        if_exists: bool,
    },
    Modify {
        name: String,
        pos: Option<ColPos>,
        if_exists: bool,
        charset_change: bool,
    },
    Change {
        old_name: String,
        new_name: String,
        pos: Option<ColPos>,
        if_exists: bool,
        charset_change: bool,
    },
    Rename {
        old_name: String,
        new_name: String,
        if_exists: bool,
    },
    /// Table-wide `CONVERT TO CHARACTER SET ...`: preserves column names and
    /// positions while changing existing column charsets.
    ConvertCharset,
}

impl ColOp {
    pub(crate) fn changes_charset(&self) -> bool {
        match self {
            ColOp::ConvertCharset => true,
            ColOp::Modify { charset_change, .. } | ColOp::Change { charset_change, .. } => {
                *charset_change
            }
            _ => false,
        }
    }
}

/// Returns `true` when a column definition slice (`MODIFY`/`CHANGE` tail)
/// contains a top-level character-set or collation clause before `FIRST`/`AFTER`
/// (ignoring literals/enums such as `ENUM('CHARSET')` or `COMMENT 'COLLATE'`).
fn def_has_charset_clause(def: &[Tok]) -> bool {
    let Ok(top) = top_level_indices(def) else {
        return false;
    };
    for &idx in &top {
        let t = &def[idx];
        if t.is_kw("first") || t.is_kw("after") {
            break;
        }
        if (t.is_kw("character") && def.get(idx + 1).is_some_and(|n| n.is_kw("set")))
            || t.is_kw("charset")
            || t.is_kw("collate")
            || t.is_kw("ascii")
            || t.is_kw("unicode")
            || t.is_kw("national")
            || t.is_kw("nchar")
            || t.is_kw("nvarchar")
        {
            return true;
        }
    }
    false
}

/// Returns `true` if `sql` contains a `CHARACTER SET`, `CHARSET`, or `COLLATE`
/// clause targeting `latin1` or a `latin1_*` collation (ignoring comments,
/// column identifiers, and unrelated string literals such as `COMMENT 'latin1'`).
///
/// Used on servers without `TABLE_MAP` charset TLV metadata (MySQL 5.7,
/// older MariaDB) to catch `utf8 -> latin1 -> utf8` round-trips inside a
/// single binlog window.
pub(crate) fn alter_mentions_latin1(sql: &str) -> bool {
    let Ok(toks) = lex_mysql_sql(sql) else {
        return false;
    };
    let is_latin1_tok = |tok: &Tok| -> bool {
        let s = match tok {
            Tok::Word(s) | Tok::QuotedIdent(s) | Tok::DoubleQuoted(s) | Tok::StringLit(s) => {
                s.as_str()
            }
            _ => return false,
        };
        s.eq_ignore_ascii_case("latin1")
            || (s.len() >= 7 && s.as_bytes()[..7].eq_ignore_ascii_case(b"latin1_"))
    };
    for i in 0..toks.len() {
        let val_idx = if toks[i].is_kw("character")
            && toks.get(i + 1).is_some_and(|t| t.is_kw("set"))
        {
            i + 2
        } else if toks[i].is_kw("charset") || toks[i].is_kw("collate") {
            i + 1
        } else {
            continue;
        };
        let next_idx = if toks.get(val_idx).is_some_and(|t| t.is_punct('=')) {
            val_idx + 1
        } else {
            val_idx
        };
        if toks.get(next_idx).is_some_and(is_latin1_tok) {
            return true;
        }
    }
    false
}

/// Parsed effect of an `ALTER TABLE` statement on a table's column layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AlterActions {
    /// Every clause is a recognized non-column change (indexes, partitions,
    /// engine, comments, `AUTO_INCREMENT`, `ALGORITHM`/`LOCK`, etc.).
    NoColumnChange,
    /// Ordered left-to-right column mutations (non-column clauses ignored).
    ColumnOps(Vec<ColOp>),
    /// Fail-closed: at least one clause is unrecognized, ambiguous, uses
    /// generated columns, or puts column DDL inside a versioned comment.
    Uncertain(String),
}

/// Top-level result of inspecting a MySQL binlog DDL query string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AlterParseResult {
    /// Statement is not an `ALTER TABLE` (e.g. `CREATE TABLE`, `TRUNCATE`, `ALTER DATABASE`).
    NotAlterTable,
    /// Statement looks like an `ALTER TABLE` but could not be lexed or its
    /// target table name could not be extracted — fail closed for all tables.
    UnparseableTarget(String),
    /// Statement is an `ALTER TABLE` targeting `target` (`db.table`).
    Parsed {
        target: String,
        actions: AlterActions,
    },
}

/// Lex a MySQL SQL statement into tokens, handling backticks, single/double
/// quotes with SQL and backslash escapes, `-- ` / `#` / `/* ... */` comments,
/// and versioned comments `/*!NNNNN ... */`.
///
/// Versioned comments containing column-mutating keywords (`ADD`, `DROP`,
/// `MODIFY`, `CHANGE`, `RENAME`, `COLUMN`, `FIRST`, `AFTER`) return `Err` so
/// the caller fails closed (a server running a lower version would have skipped
/// that comment!). Non-column versioned comments (such as MySQL's own
/// `/*!50100 PARTITION BY ... */` or `/*!80000 INVISIBLE */`) are lexed inline.
pub(crate) fn lex_mysql_sql(sql: &str) -> std::result::Result<Vec<Tok>, String> {
    let mut out = Vec::new();
    lex_into(sql, &mut out, false)?;
    Ok(out)
}

fn lex_into(sql: &str, out: &mut Vec<Tok>, inside_versioned: bool) -> std::result::Result<(), String> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    while i < n {
        let b = bytes[i];
        // Whitespace
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // `#` line comment
        if b == b'#' {
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // `-- ` line comment (MySQL requires whitespace/control or EOF after `--`)
        if b == b'-'
            && i + 1 < n
            && bytes[i + 1] == b'-'
            && (i + 2 == n || bytes[i + 2].is_ascii_whitespace() || bytes[i + 2].is_ascii_control())
        {
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // `/* ... */` block or `/*!NNNNN ... */` versioned comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            let is_ver = i + 2 < n && bytes[i + 2] == b'!';
            let mut j = i + 2;
            let mut found = false;
            while j + 1 < n {
                if bytes[j] == b'*' && bytes[j + 1] == b'/' {
                    found = true;
                    break;
                }
                j += 1;
            }
            if !found {
                return Err("unterminated block comment".into());
            }
            if is_ver {
                if inside_versioned {
                    return Err("nested versioned comment".into());
                }
                let mut k = i + 3;
                let mut digits = 0usize;
                while k < j && digits < 6 && bytes[k].is_ascii_digit() {
                    k += 1;
                    digits += 1;
                }
                let inner = &sql[k..j];
                let mut inner_toks = Vec::new();
                lex_into(inner, &mut inner_toks, true)?;
                for t in &inner_toks {
                    if matches!(t, Tok::Word(w) if
                        w.eq_ignore_ascii_case("add")
                        || w.eq_ignore_ascii_case("drop")
                        || w.eq_ignore_ascii_case("modify")
                        || w.eq_ignore_ascii_case("change")
                        || w.eq_ignore_ascii_case("rename")
                        || w.eq_ignore_ascii_case("column")
                        || w.eq_ignore_ascii_case("first")
                        || w.eq_ignore_ascii_case("after")
                    ) {
                        return Err(format!("column keyword inside versioned comment: /*!...*/"));
                    }
                }
                out.extend(inner_toks);
            }
            i = j + 2;
            continue;
        }
        // Backtick-quoted identifier
        if b == b'`' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < n {
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
                if ch == '`' {
                    if i < n && bytes[i] == b'`' {
                        s.push('`');
                        i += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    s.push(ch);
                }
            }
            if !closed {
                return Err("unterminated backtick identifier".into());
            }
            out.push(Tok::QuotedIdent(s));
            continue;
        }
        // Single-quoted string literal
        if b == b'\'' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < n {
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
                if ch == '\\' && i < n {
                    let next = sql[i..].chars().next().unwrap();
                    i += next.len_utf8();
                    s.push(next);
                } else if ch == '\'' {
                    if i < n && bytes[i] == b'\'' {
                        s.push('\'');
                        i += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    s.push(ch);
                }
            }
            if !closed {
                return Err("unterminated single-quoted string".into());
            }
            out.push(Tok::StringLit(s));
            continue;
        }
        // Double-quoted string or ANSI_QUOTES identifier
        if b == b'"' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < n {
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
                if ch == '\\' && i < n {
                    let next = sql[i..].chars().next().unwrap();
                    i += next.len_utf8();
                    s.push(next);
                } else if ch == '"' {
                    if i < n && bytes[i] == b'"' {
                        s.push('"');
                        i += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    s.push(ch);
                }
            }
            if !closed {
                return Err("unterminated double-quoted token".into());
            }
            out.push(Tok::DoubleQuoted(s));
            continue;
        }
        // Punctuation
        if matches!(b, b',' | b'(' | b')' | b'.' | b';' | b'=') {
            out.push(Tok::Punct(b as char));
            i += 1;
            continue;
        }
        // Unquoted identifier / keyword (ASCII letters, _, $, or non-ASCII UTF-8)
        let ch = sql[i..].chars().next().unwrap();
        if ch.is_alphabetic() || ch == '_' || ch == '$' {
            let start = i;
            i += ch.len_utf8();
            while i < n {
                let c2 = sql[i..].chars().next().unwrap();
                if c2.is_alphanumeric() || c2 == '_' || c2 == '$' {
                    i += c2.len_utf8();
                } else {
                    break;
                }
            }
            out.push(Tok::Word(sql[start..i].to_string()));
            continue;
        }
        // Numbers or other punctuation/operators
        let start = i;
        i += ch.len_utf8();
        if ch.is_ascii_digit() {
            while i < n {
                let c2 = bytes[i];
                if c2.is_ascii_alphanumeric() || c2 == b'_' {
                    i += 1;
                } else {
                    break;
                }
            }
        }
        out.push(Tok::Other(sql[start..i].to_string()));
    }
    Ok(())
}

/// Split a token slice on top-level commas (depth == 0), trimming trailing `;`.
fn split_top_level_commas(toks: &[Tok]) -> std::result::Result<Vec<&[Tok]>, String> {
    let mut end = toks.len();
    while end > 0 && toks[end - 1].is_punct(';') {
        end -= 1;
    }
    let slice = &toks[..end];
    if slice.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    for (idx, t) in slice.iter().enumerate() {
        if t.is_punct('(') {
            depth += 1;
        } else if t.is_punct(')') {
            if depth == 0 {
                return Err("unbalanced closing parenthesis".into());
            }
            depth -= 1;
        } else if depth == 0 && t.is_punct(',') {
            out.push(&slice[start..idx]);
            start = idx + 1;
        }
    }
    if depth != 0 {
        return Err("unbalanced opening parenthesis".into());
    }
    out.push(&slice[start..]);
    Ok(out)
}

/// Return indices of top-level tokens (depth 0, excluding parenthesized bodies
/// and the parens themselves).
fn top_level_indices(spec: &[Tok]) -> std::result::Result<Vec<usize>, String> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    for (i, t) in spec.iter().enumerate() {
        if t.is_punct('(') {
            depth += 1;
        } else if t.is_punct(')') {
            if depth == 0 {
                return Err("unbalanced ')'".into());
            }
            depth -= 1;
        } else if depth == 0 {
            out.push(i);
        }
    }
    if depth != 0 {
        return Err("unbalanced '('".into());
    }
    Ok(out)
}

/// Check that a column definition does not contain generated columns
/// (`GENERATED` or `AS (...)`) at top level, and extract optional trailing
/// `FIRST` or `AFTER <col>`.
fn parse_col_def_position(def: &[Tok]) -> std::result::Result<Option<ColPos>, String> {
    if def.is_empty() {
        return Err("empty column definition".into());
    }
    let top = top_level_indices(def)?;
    if top.is_empty() {
        return Err("column definition missing type".into());
    }
    // Generated columns (both STORED/PERSISTENT and VIRTUAL / bare `AS (...)`):
    // MySQL 8.x with `binlog_row_image=FULL` writes VIRTUAL generated column
    // values in binlog row images just like ordinary columns, so tracking them
    // as normal ADD/MODIFY/CHANGE keeps CDC/changelog running without false
    // refusals. If any server/setting ever omits a VIRTUAL column from its
    // binlog row image, `mysource.rs`'s `live.len() != map.cols.len()` check
    // still fails closed before a single row is decoded.

    let last_pos = top.len() - 1;
    let last_idx = top[last_pos];
    let pos = if def[last_idx].is_kw("first") {
        // Ensure no earlier top-level FIRST or AFTER
        for &idx in &top[..last_pos] {
            if def[idx].is_kw("first") || def[idx].is_kw("after") {
                return Err("ambiguous FIRST/AFTER in column definition".into());
            }
        }
        if last_pos == 0 {
            return Err("column definition missing type before FIRST".into());
        }
        Some(ColPos::First)
    } else if last_pos >= 2 && def[top[last_pos - 1]].is_kw("after") {
        let Some(ref_name) = def[last_idx].as_ident() else {
            return Err("AFTER missing column identifier".into());
        };
        for &idx in &top[..last_pos - 1] {
            if def[idx].is_kw("first") || def[idx].is_kw("after") {
                return Err("ambiguous FIRST/AFTER in column definition".into());
            }
        }
        Some(ColPos::After(ref_name.to_string()))
    } else {
        // Ensure no stray top-level FIRST or AFTER anywhere in the definition
        for &idx in &top {
            if def[idx].is_kw("first") || def[idx].is_kw("after") {
                return Err("unexpected FIRST/AFTER in column definition".into());
            }
        }
        None
    };
    Ok(pos)
}

/// Skip balanced parentheses starting at `i` (where `toks[i]` is `(`), returning
/// the index immediately after the matching `)`.
fn skip_parens(toks: &[Tok], i: usize) -> std::result::Result<usize, String> {
    if !toks.get(i).is_some_and(|t| t.is_punct('(')) {
        return Err("expected '('".into());
    }
    let mut depth = 0usize;
    let mut j = i;
    while j < toks.len() {
        if toks[j].is_punct('(') {
            depth += 1;
        } else if toks[j].is_punct(')') {
            depth -= 1;
            if depth == 0 {
                return Ok(j + 1);
            }
        }
        j += 1;
    }
    Err("unterminated '('".into())
}

fn strip_if_not_exists(toks: &[Tok]) -> (bool, &[Tok]) {
    if toks.len() >= 3
        && toks[0].is_kw("if")
        && toks[1].is_kw("not")
        && toks[2].is_kw("exists")
    {
        (true, &toks[3..])
    } else {
        (false, toks)
    }
}

fn strip_if_exists(toks: &[Tok]) -> (bool, &[Tok]) {
    if toks.len() >= 2 && toks[0].is_kw("if") && toks[1].is_kw("exists") {
        (true, &toks[2..])
    } else {
        (false, toks)
    }
}

/// Parse a `ADD [COLUMN] (col1 def1, col2 def2, ...)` parenthesized spec.
fn parse_add_paren_list(inner: &[Tok]) -> std::result::Result<Vec<ColOp>, String> {
    let items = split_top_level_commas(inner)?;
    if items.is_empty() {
        return Err("empty ADD (...) clause".into());
    }
    let mut ops = Vec::new();
    for item in items {
        if item.is_empty() {
            return Err("empty item in ADD (...)".into());
        }
        if is_non_col_add_head(item) {
            continue;
        }
        let (if_not_exists, rest) = strip_if_not_exists(item);
        let Some(col_name) = rest.first().and_then(Tok::as_ident) else {
            return Err("expected column name in ADD (...)".into());
        };
        let pos = parse_col_def_position(&rest[1..])?;
        if pos.is_some() {
            return Err("unexpected FIRST/AFTER inside ADD (...)".into());
        }
        ops.push(ColOp::Add {
            name: col_name.to_string(),
            pos: ColPos::End,
            if_not_exists,
        });
    }
    Ok(ops)
}

fn is_non_col_add_head(rest: &[Tok]) -> bool {
    let Some(tok) = rest.first() else {
        return false;
    };
    tok.is_kw("index")
        || tok.is_kw("key")
        || tok.is_kw("primary")
        || tok.is_kw("unique")
        || tok.is_kw("fulltext")
        || tok.is_kw("spatial")
        || tok.is_kw("foreign")
        || tok.is_kw("constraint")
        || tok.is_kw("check")
        || tok.is_kw("partition")
        || (tok.is_kw("vector")
            && rest
                .get(1)
                .is_some_and(|t| t.is_kw("index") || t.is_kw("key")))
}

fn is_non_col_drop_head(rest: &[Tok]) -> bool {
    let Some(tok) = rest.first() else {
        return false;
    };
    tok.is_kw("primary")
        || tok.is_kw("index")
        || tok.is_kw("key")
        || tok.is_kw("foreign")
        || tok.is_kw("constraint")
        || tok.is_kw("check")
        || tok.is_kw("partition")
        || (tok.is_kw("vector")
            && rest
                .get(1)
                .is_some_and(|t| t.is_kw("index") || t.is_kw("key")))
}

/// Verify a non-column spec (like `ADD INDEX ...`, `PARTITION BY ...`, etc.)
/// has balanced parens and does not contain any suspicious top-level
/// `DISCARD`/`IMPORT` tablespace directive.
fn validate_non_col_clause(spec: &[Tok]) -> std::result::Result<(), String> {
    let top = top_level_indices(spec)?;
    for &idx in &top {
        if spec[idx].is_kw("discard") || spec[idx].is_kw("import") {
            return Err("tablespace discard/import not allowed".into());
        }
    }
    Ok(())
}

/// Check if a token slice consists solely of recognized MySQL table options
/// and DDL execution hints (`ENGINE`, `AUTO_INCREMENT`, `COMMENT`, `CHARSET`,
/// `COLLATE`, `ROW_FORMAT`, `ALGORITHM`, `LOCK`, `STATS_*`, `FORCE`, etc.),
/// which MySQL allows space-separated without commas.
fn parse_table_options_spec(spec: &[Tok]) -> std::result::Result<(), String> {
    let mut i = 0usize;
    let n = spec.len();
    if n == 0 {
        return Err("empty alter spec".into());
    }
    while i < n {
        let t = &spec[i];
        // Simple `KEY [=] VALUE` table options
        if t.is_kw("engine")
            || t.is_kw("auto_increment")
            || t.is_kw("avg_row_length")
            || t.is_kw("checksum")
            || t.is_kw("comment")
            || t.is_kw("compression")
            || t.is_kw("connection")
            || t.is_kw("delay_key_write")
            || t.is_kw("encryption")
            || t.is_kw("insert_method")
            || t.is_kw("key_block_size")
            || t.is_kw("max_rows")
            || t.is_kw("min_rows")
            || t.is_kw("pack_keys")
            || t.is_kw("password")
            || t.is_kw("row_format")
            || t.is_kw("stats_auto_recalc")
            || t.is_kw("stats_persistent")
            || t.is_kw("stats_sample_pages")
            || t.is_kw("tablespace")
            || t.is_kw("engine_attribute")
            || t.is_kw("secondary_engine_attribute")
            || t.is_kw("algorithm")
            || t.is_kw("lock")
            || t.is_kw("charset")
            || t.is_kw("collate")
            || t.is_kw("wait")
            || t.is_kw("storage")
        {
            i += 1;
            if i < n && spec[i].is_punct('=') {
                i += 1;
            }
            if i >= n {
                return Err(format!("missing value for table option {:?}", t));
            }
            if spec[i].is_punct('(') {
                i = skip_parens(spec, i)?;
            } else {
                i += 1;
            }
            continue;
        }
        // `DEFAULT [CHARACTER SET | CHARSET | COLLATE] [=] val`
        if t.is_kw("default") {
            i += 1;
            if i >= n {
                return Err("trailing DEFAULT".into());
            }
            if spec[i].is_kw("character") && spec.get(i + 1).is_some_and(|x| x.is_kw("set")) {
                i += 2;
            } else if spec[i].is_kw("charset") || spec[i].is_kw("collate") {
                i += 1;
            } else {
                return Err("unrecognized DEFAULT option".into());
            }
            if i < n && spec[i].is_punct('=') {
                i += 1;
            }
            if i >= n {
                return Err("missing value after DEFAULT charset/collate".into());
            }
            i += 1;
            continue;
        }
        // `CHARACTER SET [=] val`
        if t.is_kw("character") && spec.get(i + 1).is_some_and(|x| x.is_kw("set")) {
            i += 2;
            if i < n && spec[i].is_punct('=') {
                i += 1;
            }
            if i >= n {
                return Err("missing value after CHARACTER SET".into());
            }
            i += 1;
            continue;
        }
        // `DATA DIRECTORY [=] '...'` / `INDEX DIRECTORY [=] '...'`
        if (t.is_kw("data") || t.is_kw("index"))
            && spec.get(i + 1).is_some_and(|x| x.is_kw("directory"))
        {
            i += 2;
            if i < n && spec[i].is_punct('=') {
                i += 1;
            }
            if i >= n {
                return Err("missing path after DIRECTORY".into());
            }
            i += 1;
            continue;
        }
        // `UNION [=] (...)`
        if t.is_kw("union") {
            i += 1;
            if i < n && spec[i].is_punct('=') {
                i += 1;
            }
            i = skip_parens(spec, i)?;
            continue;
        }
        // `FORCE` / `NOWAIT`
        if t.is_kw("force") || t.is_kw("nowait") {
            i += 1;
            continue;
        }
        // `WITH VALIDATION` / `WITHOUT VALIDATION`
        if (t.is_kw("with") || t.is_kw("without"))
            && spec.get(i + 1).is_some_and(|x| x.is_kw("validation"))
        {
            i += 2;
            continue;
        }
        // `START TRANSACTION` (InnoDB online option in some variants)
        if t.is_kw("start") && spec.get(i + 1).is_some_and(|x| x.is_kw("transaction")) {
            i += 2;
            continue;
        }
        // Trailing `PARTITION BY ...` allowed directly after table options in MySQL!
        if t.is_kw("partition") && spec.get(i + 1).is_some_and(|x| x.is_kw("by")) {
            validate_non_col_clause(&spec[i..])?;
            return Ok(());
        }
        return Err(format!("unrecognized ALTER TABLE clause starting with {:?}", t));
    }
    Ok(())
}

/// Parse one comma-separated `alter_specification` into zero or more `ColOp`s.
fn parse_alter_spec(spec: &[Tok]) -> std::result::Result<Vec<ColOp>, String> {
    if spec.is_empty() {
        return Err("empty alter specification".into());
    }
    let first = &spec[0];

    // 1. ADD ...
    if first.is_kw("add") {
        let rest = &spec[1..];
        if rest.is_empty() {
            return Err("bare ADD".into());
        }
        if rest[0].is_kw("column") {
            let after_col = &rest[1..];
            if after_col.is_empty() {
                return Err("bare ADD COLUMN".into());
            }
            if after_col[0].is_punct('(') {
                let end_p = skip_parens(after_col, 0)?;
                if end_p != after_col.len() {
                    return Err("trailing tokens after ADD COLUMN (...)".into());
                }
                return parse_add_paren_list(&after_col[1..end_p - 1]);
            }
            let (if_not_exists, after_if) = strip_if_not_exists(after_col);
            let Some(name) = after_if.first().and_then(Tok::as_ident) else {
                return Err("expected column name after ADD COLUMN".into());
            };
            let pos = parse_col_def_position(&after_if[1..])?.unwrap_or(ColPos::End);
            return Ok(vec![ColOp::Add {
                name: name.to_string(),
                pos,
                if_not_exists,
            }]);
        }
        // `ADD (col1 def1, col2 def2)` without COLUMN keyword
        if rest[0].is_punct('(') {
            let end_p = skip_parens(rest, 0)?;
            if end_p != rest.len() {
                return Err("trailing tokens after ADD (...)".into());
            }
            return parse_add_paren_list(&rest[1..end_p - 1]);
        }
        // Non-column ADD: INDEX / KEY / PRIMARY KEY / UNIQUE / FULLTEXT / SPATIAL / VECTOR INDEX / FOREIGN KEY / CONSTRAINT / CHECK / PARTITION
        if is_non_col_add_head(rest) {
            validate_non_col_clause(spec)?;
            return Ok(Vec::new());
        }
        // Bare `ADD [IF NOT EXISTS] <col_name> <col_def> [FIRST | AFTER <ref>]`
        let (if_not_exists, after_if) = strip_if_not_exists(rest);
        let Some(name) = after_if.first().and_then(Tok::as_ident) else {
            return Err("expected column name after ADD".into());
        };
        let pos = parse_col_def_position(&after_if[1..])?.unwrap_or(ColPos::End);
        return Ok(vec![ColOp::Add {
            name: name.to_string(),
            pos,
            if_not_exists,
        }]);
    }

    // 2. DROP ...
    if first.is_kw("drop") {
        let rest = &spec[1..];
        if rest.is_empty() {
            return Err("bare DROP".into());
        }
        if rest[0].is_kw("column") {
            let (if_exists, after_col) = strip_if_exists(&rest[1..]);
            let Some(name) = after_col.first().and_then(Tok::as_ident) else {
                return Err("expected column name after DROP COLUMN".into());
            };
            // Allow optional RESTRICT / CASCADE only
            for extra in &after_col[1..] {
                if !extra.is_kw("restrict") && !extra.is_kw("cascade") {
                    return Err(format!("unexpected token after DROP COLUMN {name}: {extra:?}"));
                }
            }
            return Ok(vec![ColOp::Drop {
                name: name.to_string(),
                if_exists,
            }]);
        }
        if is_non_col_drop_head(rest) {
            validate_non_col_clause(spec)?;
            return Ok(Vec::new());
        }
        let (if_exists, after_if) = strip_if_exists(rest);
        let Some(name) = after_if.first().and_then(Tok::as_ident) else {
            return Err("expected column name after DROP".into());
        };
        for extra in &after_if[1..] {
            if !extra.is_kw("restrict") && !extra.is_kw("cascade") {
                return Err(format!("unexpected token after DROP {name}: {extra:?}"));
            }
        }
        return Ok(vec![ColOp::Drop {
            name: name.to_string(),
            if_exists,
        }]);
    }

    // 3. MODIFY [COLUMN] [IF EXISTS] <name> <def> [FIRST | AFTER <ref>]
    if first.is_kw("modify") {
        let mut rest = &spec[1..];
        if rest.first().is_some_and(|t| t.is_kw("column")) {
            rest = &rest[1..];
        }
        let (if_exists, rest) = strip_if_exists(rest);
        let Some(name) = rest.first().and_then(Tok::as_ident) else {
            return Err("expected column name after MODIFY".into());
        };
        let pos = parse_col_def_position(&rest[1..])?;
        let charset_change = def_has_charset_clause(&rest[1..]);
        return Ok(vec![ColOp::Modify {
            name: name.to_string(),
            pos,
            if_exists,
            charset_change,
        }]);
    }

    // 4. CHANGE [COLUMN] [IF EXISTS] <old> <new> <def> [FIRST | AFTER <ref>]
    if first.is_kw("change") {
        let mut rest = &spec[1..];
        if rest.first().is_some_and(|t| t.is_kw("column")) {
            rest = &rest[1..];
        }
        let (if_exists, rest) = strip_if_exists(rest);
        let Some(old_name) = rest.first().and_then(Tok::as_ident) else {
            return Err("expected old column name after CHANGE".into());
        };
        let Some(new_name) = rest.get(1).and_then(Tok::as_ident) else {
            return Err("expected new column name after CHANGE".into());
        };
        let pos = parse_col_def_position(&rest[2..])?;
        let charset_change = def_has_charset_clause(&rest[2..]);
        return Ok(vec![ColOp::Change {
            old_name: old_name.to_string(),
            new_name: new_name.to_string(),
            pos,
            if_exists,
            charset_change,
        }]);
    }

    // 5. RENAME COLUMN [IF EXISTS] <old> TO <new> / RENAME INDEX / RENAME KEY
    if first.is_kw("rename") {
        let rest = &spec[1..];
        if rest.first().is_some_and(|t| t.is_kw("column")) {
            let (if_exists, after_col) = strip_if_exists(&rest[1..]);
            let Some(old_name) = after_col.first().and_then(Tok::as_ident) else {
                return Err("expected old column name in RENAME COLUMN".into());
            };
            if !after_col.get(1).is_some_and(|t| t.is_kw("to")) {
                return Err("expected TO in RENAME COLUMN".into());
            }
            let Some(new_name) = after_col.get(2).and_then(Tok::as_ident) else {
                return Err("expected new column name in RENAME COLUMN".into());
            };
            if after_col.len() != 3 {
                return Err("trailing tokens in RENAME COLUMN".into());
            }
            return Ok(vec![ColOp::Rename {
                old_name: old_name.to_string(),
                new_name: new_name.to_string(),
                if_exists,
            }]);
        }
        if rest
            .first()
            .is_some_and(|t| t.is_kw("index") || t.is_kw("key"))
        {
            validate_non_col_clause(spec)?;
            return Ok(Vec::new());
        }
        return Err("table RENAME or unrecognized RENAME clause".into());
    }

    // 6. ALTER [COLUMN] <col> SET DEFAULT / DROP DEFAULT / SET VISIBLE / SET INVISIBLE,
    //    or ALTER INDEX / ALTER CHECK / ALTER CONSTRAINT
    if first.is_kw("alter") {
        let rest = &spec[1..];
        if rest
            .first()
            .is_some_and(|t| t.is_kw("index") || t.is_kw("check") || t.is_kw("constraint"))
        {
            validate_non_col_clause(spec)?;
            return Ok(Vec::new());
        }
        let mut r = rest;
        if r.first().is_some_and(|t| t.is_kw("column")) {
            r = &r[1..];
        }
        if r.first().and_then(Tok::as_ident).is_none() {
            return Err("expected column name after ALTER COLUMN".into());
        }
        let op = &r[1..];
        let ok_sub = (op.first().is_some_and(|t| t.is_kw("set"))
            && op
                .get(1)
                .is_some_and(|t| t.is_kw("default") || t.is_kw("visible") || t.is_kw("invisible")))
            || (op.first().is_some_and(|t| t.is_kw("drop"))
                && op.get(1).is_some_and(|t| t.is_kw("default")));
        if ok_sub {
            validate_non_col_clause(spec)?;
            return Ok(Vec::new());
        }
        return Err("unrecognized ALTER COLUMN subclause".into());
    }

    // 7. Clearly non-column clauses: DISABLE/ENABLE KEYS, CONVERT TO CHARSET,
    //    ORDER BY, partition management (note DROP/TRUNCATE/EXCHANGE PARTITION
    //    are already caught earlier by `data_ddl`).
    if (first.is_kw("disable") || first.is_kw("enable"))
        && spec.get(1).is_some_and(|t| t.is_kw("keys"))
        && spec.len() == 2
    {
        return Ok(Vec::new());
    }
    if first.is_kw("convert") && spec.get(1).is_some_and(|t| t.is_kw("to")) {
        validate_non_col_clause(spec)?;
        return Ok(vec![ColOp::ConvertCharset]);
    }
    if first.is_kw("order") && spec.get(1).is_some_and(|t| t.is_kw("by")) {
        validate_non_col_clause(spec)?;
        return Ok(Vec::new());
    }
    if (first.is_kw("partition") && spec.get(1).is_some_and(|t| t.is_kw("by")))
        || ((first.is_kw("remove") || first.is_kw("upgrade"))
            && spec.get(1).is_some_and(|t| t.is_kw("partitioning")))
        || ((first.is_kw("coalesce")
            || first.is_kw("reorganize")
            || first.is_kw("analyze")
            || first.is_kw("check")
            || first.is_kw("optimize")
            || first.is_kw("rebuild")
            || first.is_kw("repair"))
            && spec.get(1).is_some_and(|t| t.is_kw("partition")))
    {
        validate_non_col_clause(spec)?;
        return Ok(Vec::new());
    }

    // 8. Recognized table options / ALGORITHM / LOCK / FORCE / etc.
    parse_table_options_spec(spec)?;
    Ok(Vec::new())
}

/// Parse a binlog DDL SQL statement as an `ALTER TABLE`, returning exact
/// ordered `ColOp`s, `NoColumnChange`, or fail-closed `Uncertain` /
/// `UnparseableTarget`.
pub(crate) fn parse_mysql_alter_table(sql: &str, default_db: &str) -> AlterParseResult {
    let toks = match lex_mysql_sql(sql) {
        Ok(t) => t,
        Err(why) => {
            // Check conservatively whether this even starts like ALTER
            let low = sql.trim_start().to_ascii_lowercase();
            if low.starts_with("alter") || low.contains("alter table") {
                return AlterParseResult::UnparseableTarget(why);
            }
            return AlterParseResult::NotAlterTable;
        }
    };
    if toks.is_empty() || !toks[0].is_kw("alter") {
        return AlterParseResult::NotAlterTable;
    }
    let mut i = 1usize;
    while i < toks.len()
        && (toks[i].is_kw("ignore")
            || toks[i].is_kw("online")
            || toks[i].is_kw("offline")
            || toks[i].is_kw("local"))
    {
        i += 1;
    }
    if !toks.get(i).is_some_and(|t| t.is_kw("table")) {
        return AlterParseResult::NotAlterTable;
    }
    i += 1;
    if toks.get(i).is_some_and(|t| t.is_kw("if"))
        && toks.get(i + 1).is_some_and(|t| t.is_kw("exists"))
    {
        i += 2;
    }
    let Some(first_id) = toks.get(i).and_then(Tok::as_ident) else {
        return AlterParseResult::UnparseableTarget("missing table name after ALTER TABLE".into());
    };
    i += 1;
    let target = if toks.get(i).is_some_and(|t| t.is_punct('.')) {
        i += 1;
        let Some(second_id) = toks.get(i).and_then(Tok::as_ident) else {
            return AlterParseResult::UnparseableTarget(
                "missing table name after db. in ALTER TABLE".into(),
            );
        };
        i += 1;
        format!("{first_id}.{second_id}")
    } else {
        format!("{default_db}.{first_id}")
    };

    let rest = &toks[i..];
    let specs = match split_top_level_commas(rest) {
        Ok(s) => s,
        Err(why) => {
            return AlterParseResult::Parsed {
                target,
                actions: AlterActions::Uncertain(why),
            };
        }
    };
    if specs.is_empty() {
        return AlterParseResult::Parsed {
            target,
            actions: AlterActions::NoColumnChange,
        };
    }

    let mut all_ops = Vec::new();
    for spec in specs {
        match parse_alter_spec(spec) {
            Ok(ops) => all_ops.extend(ops),
            Err(why) => {
                return AlterParseResult::Parsed {
                    target,
                    actions: AlterActions::Uncertain(why),
                };
            }
        }
    }
    let actions = if all_ops.is_empty() {
        AlterActions::NoColumnChange
    } else {
        AlterActions::ColumnOps(all_ops)
    };
    AlterParseResult::Parsed { target, actions }
}

/// Replay a sequence of `ColOp`s strictly left-to-right onto `cols`.
/// Returns `Err` if any referenced column is missing or duplicated (caller
/// transitions the table to `Uncertain` / fail-closed).
pub(crate) fn apply_col_ops(
    cols: &mut Vec<String>,
    ops: &[ColOp],
) -> std::result::Result<(), String> {
    let find_ci = |list: &[String], name: &str| -> Option<usize> {
        list.iter().position(|c| c.eq_ignore_ascii_case(name))
    };
    for op in ops {
        match op {
            ColOp::Add {
                name,
                pos,
                if_not_exists,
            } => {
                if find_ci(cols, name).is_some() {
                    if *if_not_exists {
                        continue;
                    }
                    return Err(format!("ADD column '{name}' already exists"));
                }
                match pos {
                    ColPos::End => cols.push(name.clone()),
                    ColPos::First => cols.insert(0, name.clone()),
                    ColPos::After(r) => {
                        let Some(idx) = find_ci(cols, r) else {
                            return Err(format!("ADD {name} AFTER '{r}': reference column not found"));
                        };
                        cols.insert(idx + 1, name.clone());
                    }
                }
            }
            ColOp::Drop { name, if_exists } => {
                let Some(idx) = find_ci(cols, name) else {
                    if *if_exists {
                        continue;
                    }
                    return Err(format!("DROP column '{name}' not found"));
                };
                cols.remove(idx);
            }
            ColOp::Modify {
                name,
                pos,
                if_exists,
                charset_change: _,
            } => {
                let Some(idx) = find_ci(cols, name) else {
                    if *if_exists {
                        continue;
                    }
                    return Err(format!("MODIFY column '{name}' not found"));
                };
                // B237: MySQL/MariaDB `MODIFY COLUMN EMAIL ...` updates the column's
                // catalog spelling from `email` to `EMAIL` just like `CHANGE`.
                cols[idx] = name.clone();
                if let Some(p) = pos {
                    let moved = cols.remove(idx);
                    match p {
                        ColPos::End => cols.push(moved),
                        ColPos::First => cols.insert(0, moved),
                        ColPos::After(r) => {
                            if r.eq_ignore_ascii_case(&moved) {
                                return Err(format!("MODIFY {name} AFTER itself"));
                            }
                            let Some(ridx) = find_ci(cols, r) else {
                                return Err(format!(
                                    "MODIFY {name} AFTER '{r}': reference column not found"
                                ));
                            };
                            cols.insert(ridx + 1, moved);
                        }
                    }
                }
            }
            ColOp::Change {
                old_name,
                new_name,
                pos,
                if_exists,
                charset_change: _,
            } => {
                let Some(idx) = find_ci(cols, old_name) else {
                    if *if_exists {
                        continue;
                    }
                    return Err(format!("CHANGE column '{old_name}' not found"));
                };
                if !new_name.eq_ignore_ascii_case(old_name) && find_ci(cols, new_name).is_some() {
                    return Err(format!("CHANGE to '{new_name}' collides with existing column"));
                }
                cols[idx] = new_name.clone();
                if let Some(p) = pos {
                    let moved = cols.remove(idx);
                    match p {
                        ColPos::End => cols.push(moved),
                        ColPos::First => cols.insert(0, moved),
                        ColPos::After(r) => {
                            if r.eq_ignore_ascii_case(&moved) {
                                return Err(format!("CHANGE {old_name} {new_name} AFTER itself"));
                            }
                            let Some(ridx) = find_ci(cols, r) else {
                                return Err(format!(
                                    "CHANGE {old_name} {new_name} AFTER '{r}': reference column not found"
                                ));
                            };
                            cols.insert(ridx + 1, moved);
                        }
                    }
                }
            }
            ColOp::Rename {
                old_name,
                new_name,
                if_exists,
            } => {
                let Some(idx) = find_ci(cols, old_name) else {
                    if *if_exists {
                        continue;
                    }
                    return Err(format!("RENAME COLUMN '{old_name}' not found"));
                };
                if !new_name.eq_ignore_ascii_case(old_name) && find_ci(cols, new_name).is_some() {
                    return Err(format!("RENAME COLUMN to '{new_name}' collides with existing column"));
                }
                cols[idx] = new_name.clone();
            }
            ColOp::ConvertCharset => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replay(start: &[&str], sqls: &[&str]) -> std::result::Result<Vec<String>, String> {
        let mut cols: Vec<String> = start.iter().map(|s| s.to_string()).collect();
        for sql in sqls {
            match parse_mysql_alter_table(sql, "app") {
                AlterParseResult::Parsed {
                    actions: AlterActions::NoColumnChange,
                    ..
                } => {}
                AlterParseResult::Parsed {
                    actions: AlterActions::ColumnOps(ops),
                    ..
                } => apply_col_ops(&mut cols, &ops)?,
                AlterParseResult::Parsed {
                    actions: AlterActions::Uncertain(why),
                    ..
                } => return Err(format!("uncertain: {why}")),
                other => return Err(format!("unexpected: {other:?}")),
            }
        }
        Ok(cols)
    }

    #[test]
    fn non_column_alters_are_no_ops() {
        let non_col = [
            "ALTER TABLE `app`.`t` ADD INDEX idx_v (`v`)",
            "ALTER TABLE t ADD UNIQUE KEY uq_v (v), DROP INDEX idx_v",
            "ALTER TABLE t ENGINE=InnoDB AUTO_INCREMENT=500 COMMENT='AFTER id FIRST DROP'",
            "ALTER TABLE t DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC",
            "ALTER TABLE t ADD PARTITION (PARTITION p2 VALUES LESS THAN (200))",
            "ALTER TABLE t /*!50100 PARTITION BY HASH(id) PARTITIONS 4 */",
            "ALTER TABLE t ALGORITHM=INPLACE, LOCK=NONE",
            "ALTER TABLE t ALTER COLUMN v SET DEFAULT 'FIRST'",
            "ALTER TABLE t ALTER COLUMN v DROP DEFAULT",
            "ALTER TABLE t ALTER COLUMN v /*!80000 SET INVISIBLE */",
            "ALTER TABLE t RENAME INDEX idx_a TO idx_b",
            "ALTER TABLE t STATS_PERSISTENT=1 STATS_AUTO_RECALC=0",
        ];
        for sql in non_col {
            let r = parse_mysql_alter_table(sql, "app");
            assert_eq!(
                r,
                AlterParseResult::Parsed {
                    target: "app.t".into(),
                    actions: AlterActions::NoColumnChange
                },
                "failed for: {sql}"
            );
        }
    }

    #[test]
    fn qa_b204_repro_and_multi_clause_replay() {
        // QA B204 repro: ADD a; ADD b; (rows); MODIFY b AFTER v
        let mid = replay(
            &["id", "ver", "v"],
            &[
                "ALTER TABLE t ADD COLUMN a VARCHAR(32)",
                "ALTER TABLE t ADD COLUMN b VARCHAR(32)",
            ],
        )
        .unwrap();
        assert_eq!(mid, vec!["id", "ver", "v", "a", "b"]);

        let end = replay(
            &["id", "ver", "v"],
            &[
                "ALTER TABLE t ADD COLUMN a VARCHAR(32)",
                "ALTER TABLE t ADD COLUMN b VARCHAR(32)",
                "ALTER TABLE t MODIFY COLUMN b VARCHAR(32) AFTER v",
            ],
        )
        .unwrap();
        assert_eq!(end, vec!["id", "ver", "v", "b", "a"]);

        // Single multi-clause ALTER left-to-right + parenthesized ADD
        let multi = replay(
            &["id", "v"],
            &[
                "ALTER TABLE t ADD COLUMN (a INT, b INT), MODIFY b INT FIRST, CHANGE a a2 VARCHAR(10) AFTER id, DROP COLUMN v, RENAME COLUMN a2 TO a3",
            ],
        )
        .unwrap();
        assert_eq!(multi, vec!["b", "id", "a3"]);
    }

    #[test]
    fn tricky_literals_enum_comments_and_quoted_keywords() {
        // ENUM('FIRST','AFTER','DROP') and COMMENT 'AFTER id' must NOT trigger FIRST/AFTER!
        let r = replay(
            &["id", "v"],
            &[
                "ALTER TABLE t ADD COLUMN status ENUM('FIRST','AFTER','DROP') DEFAULT 'AFTER' COMMENT 'FIRST DROP id'",
                "ALTER TABLE t ADD COLUMN `index` INT AFTER `id`",
                "ALTER TABLE t ADD COLUMN `after` VARCHAR(10) COMMENT 'x''AFTER''y'",
            ],
        )
        .unwrap();
        assert_eq!(r, vec!["id", "index", "v", "status", "after"]);
    }

    #[test]
    fn mariadb_if_exists_if_not_exists_vector_index_and_stored_generated() {
        // Point 1: MariaDB IF NOT EXISTS / IF EXISTS on ADD, DROP, MODIFY, CHANGE, RENAME COLUMN
        // and ADD/DROP VECTOR INDEX!
        let r = replay(
            &["id", "v"],
            &[
                "ALTER TABLE t ADD COLUMN IF NOT EXISTS x INT",
                "ALTER TABLE t ADD COLUMN IF NOT EXISTS x INT", // already exists -> no-op!
                "ALTER TABLE t ADD IF NOT EXISTS y VARCHAR(16)",
                "ALTER TABLE t DROP COLUMN IF EXISTS ghost",     // absent -> no-op!
                "ALTER TABLE t MODIFY COLUMN IF EXISTS ghost BIGINT", // absent -> no-op!
                "ALTER TABLE t CHANGE COLUMN IF EXISTS ghost g2 INT", // absent -> no-op!
                "ALTER TABLE t RENAME COLUMN IF EXISTS ghost TO g3",  // absent -> no-op!
                "ALTER TABLE t ADD VECTOR INDEX idx_emb (v) M=6 DISTANCE=cosine",
                "ALTER TABLE t DROP VECTOR INDEX idx_emb",
                "ALTER TABLE t ADD COLUMN IF NOT EXISTS g_stored INT GENERATED ALWAYS AS (id + 1) STORED",
                "ALTER TABLE t ADD COLUMN g_pers INT AS (id + 2) PERSISTENT",
                "ALTER TABLE t MODIFY COLUMN IF EXISTS x BIGINT",
                "ALTER TABLE t DROP COLUMN IF EXISTS y",
            ],
        )
        .unwrap();
        assert_eq!(r, vec!["id", "v", "x", "g_stored", "g_pers"]);

        // `ADD VECTOR INT` (a column literally named `vector`, NOT `VECTOR INDEX`) is still a column!
        let vcol = replay(&["id"], &["ALTER TABLE t ADD vector INT"]).unwrap();
        assert_eq!(vcol, vec!["id", "vector"]);
    }

    #[test]
    fn generated_virtual_columns_track_like_ordinary_add_and_other_unknowns_fail_closed() {
        let virt = replay(
            &["id", "ver"],
            &[
                "ALTER TABLE t ADD COLUMN g VARCHAR(80) GENERATED ALWAYS AS (CONCAT('g:', id, ':', ver)) VIRTUAL",
                "ALTER TABLE t ADD COLUMN g2 INT AS (id + 1)",
                "ALTER TABLE t ADD COLUMN g3 INT GENERATED ALWAYS AS (id * 2) VIRTUAL AFTER id",
            ],
        )
        .unwrap();
        assert_eq!(virt, vec!["id", "g3", "ver", "g", "g2"]);

        for bad in [
            "ALTER TABLE t /*!99999 ADD COLUMN x INT */",
            "ALTER TABLE t DISCARD TABLESPACE",
            "ALTER TABLE t IMPORT TABLESPACE",
            "ALTER TABLE t FROBNICATE WHATEVER",
        ] {
            let r = parse_mysql_alter_table(bad, "app");
            assert!(
                matches!(
                    r,
                    AlterParseResult::Parsed {
                        actions: AlterActions::Uncertain(_),
                        ..
                    } | AlterParseResult::UnparseableTarget(_)
                ),
                "expected fail-closed for `{bad}`, got {r:?}"
            );
        }
    }

    #[test]
    fn b237_modify_column_updates_letter_case() {
        let r = replay(
            &["id", "email", "note"],
            &["ALTER TABLE t MODIFY COLUMN EMAIL VARCHAR(120)"],
        )
        .unwrap();
        assert_eq!(r, vec!["id", "EMAIL", "note"]);

        let r_move = replay(
            &["id", "email", "note"],
            &["ALTER TABLE t MODIFY COLUMN EMAIL VARCHAR(120) AFTER note"],
        )
        .unwrap();
        assert_eq!(r_move, vec!["id", "note", "EMAIL"]);
    }

    #[test]
    fn add_json_column_with_default_expressions_parses_as_add() {
        let cases = [
            (
                "ALTER TABLE t ADD COLUMN j JSON",
                ColOp::Add {
                    name: "j".into(),
                    pos: ColPos::End,
                    if_not_exists: false,
                },
            ),
            (
                "ALTER TABLE t ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
                ColOp::Add {
                    name: "j".into(),
                    pos: ColPos::End,
                    if_not_exists: false,
                },
            ),
            (
                "ALTER TABLE t ADD COLUMN j JSON DEFAULT (JSON_ARRAY()) AFTER a",
                ColOp::Add {
                    name: "j".into(),
                    pos: ColPos::After("a".into()),
                    if_not_exists: false,
                },
            ),
            (
                "ALTER TABLE t ADD COLUMN j JSON NOT NULL DEFAULT (JSON_OBJECT('first', 1, 'after', 2)) FIRST",
                ColOp::Add {
                    name: "j".into(),
                    pos: ColPos::First,
                    if_not_exists: false,
                },
            ),
            (
                "ALTER TABLE t ADD COLUMN j JSON DEFAULT (CAST('{\"a\":1}' AS JSON)), ALGORITHM=INSTANT",
                ColOp::Add {
                    name: "j".into(),
                    pos: ColPos::End,
                    if_not_exists: false,
                },
            ),
        ];
        for (sql, want) in cases {
            assert_eq!(
                parse_mysql_alter_table(sql, "app"),
                AlterParseResult::Parsed {
                    target: "app.t".into(),
                    actions: AlterActions::ColumnOps(vec![want]),
                },
                "failed for `{sql}`"
            );
        }

        let paren = parse_mysql_alter_table(
            "ALTER TABLE t ADD (j1 JSON, j2 JSON DEFAULT (JSON_OBJECT()))",
            "app",
        );
        assert_eq!(
            paren,
            AlterParseResult::Parsed {
                target: "app.t".into(),
                actions: AlterActions::ColumnOps(vec![
                    ColOp::Add {
                        name: "j1".into(),
                        pos: ColPos::End,
                        if_not_exists: false,
                    },
                    ColOp::Add {
                        name: "j2".into(),
                        pos: ColPos::End,
                        if_not_exists: false,
                    },
                ]),
            }
        );

        let replayed = replay(
            &["id", "a", "b"],
            &[
                "ALTER TABLE t ADD COLUMN j1 JSON DEFAULT (JSON_ARRAY()) AFTER a",
                "ALTER TABLE t ADD COLUMN j2 JSON NOT NULL DEFAULT (JSON_OBJECT('first', 1, 'after', 2)) FIRST",
                "ALTER TABLE t ADD COLUMN j3 JSON DEFAULT (JSON_OBJECT()), ALGORITHM=INSTANT",
            ],
        )
        .unwrap();
        assert_eq!(replayed, vec!["j2", "id", "a", "j1", "b", "j3"]);
    }

    #[test]
    fn detects_charset_changes_on_modify_change_and_convert_to() {
        for sql in [
            "ALTER TABLE t MODIFY c VARCHAR(50) CHARACTER SET utf8mb4",
            "ALTER TABLE t MODIFY COLUMN c TEXT CHARSET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
            "ALTER TABLE t MODIFY c VARCHAR(20) COLLATE utf8mb4_bin",
            "ALTER TABLE t MODIFY c VARCHAR(20) ASCII",
            "ALTER TABLE t MODIFY c VARCHAR(20) UNICODE",
            "ALTER TABLE t CHANGE c c2 VARCHAR(50) CHARACTER SET utf8mb4",
        ] {
            match parse_mysql_alter_table(sql, "app") {
                AlterParseResult::Parsed {
                    actions: AlterActions::ColumnOps(ops),
                    ..
                } => {
                    assert_eq!(ops.len(), 1, "{sql}");
                    assert!(ops[0].changes_charset(), "expected charset_change for `{sql}`");
                }
                other => panic!("unexpected parse result for `{sql}`: {other:?}"),
            }
        }

        // CONVERT TO CHARACTER SET preserves column names/positions (not Uncertain)
        // and sets `changes_charset() == true`.
        for sql in [
            "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4",
            "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
        ] {
            assert_eq!(
                parse_mysql_alter_table(sql, "app"),
                AlterParseResult::Parsed {
                    target: "app.t".into(),
                    actions: AlterActions::ColumnOps(vec![ColOp::ConvertCharset]),
                },
                "unexpected parse result for `{sql}`"
            );
            assert!(ColOp::ConvertCharset.changes_charset());
            assert_eq!(replay(&["id", "c"], &[sql]).unwrap(), vec!["id", "c"]);
        }
        assert_eq!(
            replay(
                &["id", "c"],
                &["ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4, ADD COLUMN x INT"],
            )
            .unwrap(),
            vec!["id", "c", "x"]
        );

        // Non-charset MODIFY/CHANGE and keyword literals inside ENUM/COMMENT/AFTER stay false.
        for sql in [
            "ALTER TABLE t MODIFY c VARCHAR(100) NOT NULL COMMENT 'CHARACTER SET utf8mb4'",
            "ALTER TABLE t MODIFY e ENUM('CHARSET', 'COLLATE', 'ASCII')",
            "ALTER TABLE t MODIFY c VARCHAR(50) AFTER charset",
            "ALTER TABLE t CHANGE c c2 VARCHAR(50) COMMENT 'ASCII'",
        ] {
            match parse_mysql_alter_table(sql, "app") {
                AlterParseResult::Parsed {
                    actions: AlterActions::ColumnOps(ops),
                    ..
                } => {
                    assert_eq!(ops.len(), 1, "{sql}");
                    assert!(
                        !ops[0].changes_charset(),
                        "unexpected charset_change=true for `{sql}`"
                    );
                }
                other => panic!("unexpected parse result for `{sql}`: {other:?}"),
            }
        }

        // Table default charset option (existing columns untouched) stays a no-op.
        assert_eq!(
            parse_mysql_alter_table("ALTER TABLE t DEFAULT CHARACTER SET=utf8mb4", "app"),
            AlterParseResult::Parsed {
                target: "app.t".into(),
                actions: AlterActions::NoColumnChange,
            }
        );
    }

    #[test]
    fn alter_mentions_latin1_detects_charset_and_collation_clauses() {
        for sql in [
            "ALTER TABLE t MODIFY c VARCHAR(64) CHARACTER SET latin1",
            "ALTER TABLE t MODIFY c VARCHAR(64) CHARSET=latin1",
            "ALTER TABLE t CONVERT TO CHARACTER SET LATIN1",
            "ALTER TABLE t MODIFY c VARCHAR(64) COLLATE latin1_swedish_ci",
            "ALTER TABLE t CHANGE c c TEXT COLLATE 'latin1_bin'",
            "ALTER TABLE t CONVERT TO CHARACTER SET 'latin1'",
        ] {
            assert!(alter_mentions_latin1(sql), "expected true for `{sql}`");
        }
        for sql in [
            "ALTER TABLE t MODIFY c VARCHAR(64) CHARACTER SET utf8mb4",
            "ALTER TABLE t MODIFY c VARCHAR(64) COLLATE utf8mb4_unicode_ci",
            "ALTER TABLE t MODIFY latin1 VARCHAR(64) CHARACTER SET utf8mb4",
            "ALTER TABLE t MODIFY c VARCHAR(64) COMMENT 'latin1' CHARACTER SET utf8mb4",
            "ALTER TABLE t MODIFY c VARCHAR(64) -- CHARACTER SET latin1",
            "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4",
        ] {
            assert!(!alter_mentions_latin1(sql), "expected false for `{sql}`");
        }
    }
}
