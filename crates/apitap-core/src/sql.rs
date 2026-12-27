//! `apitap.sql()`: a join + aggregate across two databases, computed in Rust.
//!
//! v1 runs one shape and refuses everything else before any read:
//!
//! ```sql
//! SELECT g.., AGG(expr).. FROM a.t1 x [INNER] JOIN b.t2 y ON x.k = y.k
//! WHERE <conjuncts, each naming one side> GROUP BY g.. ORDER BY .. LIMIT n
//! ```
//!
//! or the same over one table without the join. The plan is the
//! small-memory one the 5 GB + 5 GB measurement asked for
//! (docs/design/2026-11-05-sql-engine-and-memory.md):
//!
//! - each side's conjuncts and projection are pushed into its own source;
//! - the join key's range is asked of both sources (unfiltered `MIN`/`MAX`,
//!   instant on a key) and the intersection is pushed into both scans;
//! - the side holding the GROUP BY columns is read first and reduced to one
//!   group id per key, in a direct-address array when the key range allows
//!   it, else a hash map;
//! - the other side streams past it, and every matching row's aggregate
//!   arguments fold straight into its group's accumulators, so no joined row
//!   ever exists.
//!
//! Decimals are exact (i128 with a tracked scale); `/` and AVG are f64.

use crate::error::{Error, Result};
use crate::read::{ArrowField, ReadHandle, ReadOptions};
use crate::wire::arrowcol::{ArrowBatch, ArrowKind, FinishedCol, KeyGate};
use std::sync::Arc;
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    JoinConstraint, JoinOperator, ObjectNamePart, OrderByKind, SelectItem, SetExpr, Statement,
    TableFactor, UnaryOperator, Value,
};
use std::collections::HashMap;

fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::InvalidInput(format!("sql: {what} is not supported (apitap.sql() v1)"))
}

fn bad(what: impl std::fmt::Display) -> Error {
    Error::InvalidInput(format!("sql: {what}"))
}

/// The answer: one Arrow batch.
pub struct SqlResult {
    pub schema: Vec<ArrowField>,
    pub batch: ArrowBatch,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Dialect {
    Pg,
    My,
    /// github://, github+api://, gsheets://: no server to filter, so the
    /// side's WHERE runs here (`Side::local`) and its key range is unknown.
    Other,
}

/// One table of the query.
#[derive(Clone)]
struct Side {
    /// The name the query refers to it by: its alias, else its table name.
    name: String,
    url: String,
    table: String,
    dialect: Dialect,
    schema: Vec<ArrowField>,
    /// Columns this side reads, in read order (indices into `schema`).
    read: Vec<usize>,
    /// WHERE conjuncts pushed to this side, rendered.
    conj: Vec<String>,
    /// The same conjuncts as parsed: an incremental view re-checks them on
    /// every change image (`view`).
    conj_src: Vec<Expr>,
    /// WHERE conjuncts evaluated here, per row (a side with no SQL server).
    local: Vec<PExpr>,
    /// Computed `int8` columns the source evaluates (`pushdown_args`).
    computed: Vec<(String, String)>,
    /// The source cannot project (github:// CSV, gsheets://): every column is
    /// read, in schema order, so a read position is the schema index.
    whole: bool,
    /// Its rows filtered by subqueries' keys (`EXISTS`, `IN (SELECT …)`).
    semis: Vec<semi::Semi>,
    /// Conditions of CASE arms over this (the build) table whose values come
    /// from the other: each row's results as a bit mask, carried in the group
    /// key (`VExpr::CaseB`).
    flags: Vec<PExpr>,
    /// Columns computed here, never asked of the server: (schema index of
    /// the virtual column, schema index of the column it is computed from,
    /// how).
    virt: Vec<(usize, usize, Virt)>,
    /// A star plan's fact table: dimensions' columns its aggregates read
    /// (TPC-H Q9's `ps_supplycost`), filled per probe row from their
    /// payloads — (schema index here, dimension's side, its column).
    lookups: Vec<(usize, usize, usize)>,
}

impl Side {
    fn col(&self, name: &str) -> Option<usize> {
        self.schema
            .iter()
            .position(|f| f.name == name)
            .or_else(|| self.schema.iter().position(|f| f.name.eq_ignore_ascii_case(name)))
    }

    /// The position of schema column `c` in this side's read list (added).
    fn want(&mut self, c: usize) -> usize {
        match self.read.iter().position(|&x| x == c) {
            Some(i) => i,
            None => {
                self.read.push(c);
                self.read.len() - 1
            }
        }
    }
}

/// How a virtual column is computed from its base column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Virt {
    /// `EXTRACT(YEAR FROM col)`.
    Year,
    /// `SUBSTRING(col FROM from FOR len)`: characters, 1-based.
    Substr(i64, Option<i64>),
    /// `EXTRACT(field FROM col)` but YEAR (round P p9, L13a), as Postgres
    /// defines the field.
    Part(DPart),
    /// `date_trunc('unit', col)`: the column's kind, cut to the unit.
    Trunc(DPart),
}

/// A field of a date or timestamp (`Virt::Part`) or the unit it is cut to
/// (`Virt::Trunc`: Year, Quarter, Month, Week, Day, Hour, Minute).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DPart {
    Year,
    Quarter,
    Month,
    /// ISO 8601 week of the year (weeks start Monday; week 1 holds 4 January).
    Week,
    /// MySQL's `EXTRACT(WEEK …)` = `WEEK(d, 0)`: weeks start Sunday, 0 … 53,
    /// week 1 begins on the year's first Sunday (a MySQL column's WEEK).
    MyWeek,
    Day,
    /// Day of the week, Sunday 0 … Saturday 6.
    Dow,
    /// Day of the week, Monday 1 … Sunday 7.
    Isodow,
    /// Day of the year, 1 …
    Doy,
    Hour,
    Minute,
}

impl DPart {
    fn of(name: &str) -> Option<DPart> {
        Some(match name.to_ascii_uppercase().as_str() {
            "YEAR" | "YEARS" => DPart::Year,
            "QUARTER" => DPart::Quarter,
            "MONTH" | "MONTHS" => DPart::Month,
            "WEEK" | "WEEKS" => DPart::Week,
            "DAY" | "DAYS" => DPart::Day,
            "DOW" | "DAYOFWEEK" => DPart::Dow,
            "ISODOW" => DPart::Isodow,
            "DOY" | "DAYOFYEAR" => DPart::Doy,
            "HOUR" | "HOURS" => DPart::Hour,
            "MINUTE" | "MINUTES" => DPart::Minute,
            _ => return None,
        })
    }

    fn time_of_day(self) -> bool {
        matches!(self, DPart::Hour | DPart::Minute)
    }
}

/// Days from 1970-01-01 of a civil date (Hinnant's days_from_civil).
fn days_of_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil (year, month, day) of a day count from 1970-01-01.
fn civil_of_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

const DAY_US: i64 = 86_400_000_000;

/// `EXTRACT(part FROM x)`: `days` from 1970-01-01, `us` microseconds into
/// that day.
fn date_part(part: DPart, days: i64, us: i64) -> i64 {
    let (y, m, d) = civil_of_days(days);
    let dow = (days + 4).rem_euclid(7);
    match part {
        DPart::Year => y,
        DPart::Quarter => (m - 1) / 3 + 1,
        DPart::Month => m,
        DPart::Day => d,
        DPart::Dow => dow,
        DPart::Isodow => if dow == 0 { 7 } else { dow },
        DPart::Doy => days - days_of_civil(y, 1, 1) + 1,
        DPart::Week => {
            // The week's Thursday decides its year.
            let iso = if dow == 0 { 7 } else { dow };
            let thu = days - (iso - 1) + 3;
            let (ty, _, _) = civil_of_days(thu);
            (thu - days_of_civil(ty, 1, 1)) / 7 + 1
        }
        DPart::MyWeek => {
            let jan1 = days_of_civil(y, 1, 1);
            let first_sun = jan1 + (7 - (jan1 + 4).rem_euclid(7)) % 7;
            if days < first_sun { 0 } else { (days - first_sun) / 7 + 1 }
        }
        DPart::Hour => us / 3_600_000_000,
        DPart::Minute => (us / 60_000_000) % 60,
    }
}

/// `date_trunc(unit, x)` as (days, microseconds into the day).
fn date_trunc_of(unit: DPart, days: i64, us: i64) -> (i64, i64) {
    let (y, m, _) = civil_of_days(days);
    match unit {
        DPart::Year => (days_of_civil(y, 1, 1), 0),
        DPart::Quarter => (days_of_civil(y, (m - 1) / 3 * 3 + 1, 1), 0),
        DPart::Month => (days_of_civil(y, m, 1), 0),
        DPart::Week => {
            let dow = (days + 4).rem_euclid(7);
            (days - (if dow == 0 { 6 } else { dow - 1 }), 0)
        }
        DPart::Hour => (days, us - us % 3_600_000_000),
        DPart::Minute => (days, us - us % 60_000_000),
        _ => (days, 0),
    }
}

/// A date (`ts` false: days) or timestamp (`ts`: microseconds) column's
/// EXTRACT (`trunc` false: Int32) or date_trunc (`trunc`: the same kind).
fn dpart_col(c: &FinishedCol, ts: bool, part: DPart, trunc: bool) -> FinishedCol {
    let split = |u: i64| (u.div_euclid(DAY_US), u.rem_euclid(DAY_US));
    match (c, ts, trunc) {
        (FinishedCol::I32 { validity, data }, false, false) => {
            FinishedCol::I32 { validity: validity.clone(), data: data.iter().map(|&d| date_part(part, i64::from(d), 0) as i32).collect() }
        }
        (FinishedCol::I32 { validity, data }, false, true) => {
            FinishedCol::I32 { validity: validity.clone(), data: data.iter().map(|&d| date_trunc_of(part, i64::from(d), 0).0 as i32).collect() }
        }
        (FinishedCol::I64 { validity, data }, true, false) => FinishedCol::I32 {
            validity: validity.clone(),
            data: data.iter().map(|&u| { let (d, t) = split(u); date_part(part, d, t) as i32 }).collect(),
        },
        (FinishedCol::I64 { validity, data }, true, true) => FinishedCol::I64 {
            validity: validity.clone(),
            data: data.iter().map(|&u| { let (d, t) = split(u); let (d2, t2) = date_trunc_of(part, d, t); d2 * DAY_US + t2 }).collect(),
        },
        (other, _, _) => {
            // Not a date or timestamp: every value NULL (the planner allows those only).
            let n = match other {
                FinishedCol::I32 { data, .. } => data.len(),
                FinishedCol::I64 { data, .. } => data.len(),
                _ => 0,
            };
            if trunc && ts {
                FinishedCol::I64 { validity: Some(vec![0; n.div_ceil(8)]), data: vec![0; n] }
            } else {
                FinishedCol::I32 { validity: Some(vec![0; n.div_ceil(8)]), data: vec![0; n] }
            }
        }
    }
}

/// A typed scalar expression over one side's read columns.
#[derive(Clone, Debug)]
enum VExpr {
    /// (position in the side's read list, kind).
    Col(usize, ArrowKind),
    Int(i64),
    Dec(i128, i8),
    Float(f64),
    Neg(Box<VExpr>),
    Bin(Box<VExpr>, char, Box<VExpr>),
    /// `CAST(x AS t)`: a text column (CSV, sheet) read as a number, or a
    /// number re-typed.
    Cast(Box<VExpr>, Ty),
    /// A decimal the source already scaled to an exact integer (an
    /// aggregate argument computed server-side, `pushdown_args`).
    Scaled(Box<VExpr>, i8),
    /// `CASE WHEN p THEN x .. [ELSE y] END` over one side: the first arm
    /// whose condition holds (a NULL condition does not), else the `ELSE`,
    /// else NULL; every branch brought to the CASE's one type. `tys` types
    /// the conditions' columns by read position.
    Case { arms: Vec<(PExpr, VExpr)>, els: Option<Box<VExpr>>, tys: Vec<Option<Ty>> },
    /// A CASE whose conditions are the build table's (its `flags`, by bit)
    /// and whose results are this table's: the arm is picked by the matched
    /// group's flag bits at the probe (TPC-H Q14's `p_type LIKE 'PROMO%'`
    /// over lineitem's revenue). Only an aggregate's whole argument.
    CaseB { arms: Vec<(u32, VExpr)>, els: Option<Box<VExpr>>, side: usize },
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Ty {
    Int,
    Dec(i8),
    Float,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum AggFn {
    Sum,
    Count,
    CountStar,
    Min,
    Max,
    Avg,
}

#[derive(Clone)]
struct Agg {
    f: AggFn,
    arg: Option<VExpr>,
    ty: Option<Ty>,
    /// MIN/MAX of a text column whose source orders by bytes (round P,
    /// p8): how its values compare ([`Pad`]). Its accumulator is [`Acc::T`].
    txt: Option<Pad>,
    /// MIN/MAX of a date or timestamp column (round P p11): folded as its
    /// integer (days, microseconds; `ty` Int) and answered as this kind.
    when: Option<ArrowKind>,
}

/// One output column, in SELECT order.
enum OutCol {
    /// A GROUP BY column: its index among the group columns.
    Group(usize),
    Agg(usize),
    /// Arithmetic over aggregates and numbers (TPC-H Q14's
    /// `100.00 * SUM(..) / SUM(..)`), a float as `/` is.
    Expr(OExpr),
}

/// An output expression over the aggregates.
#[derive(Clone, Debug)]
enum OExpr {
    Agg(usize),
    Lit(f64),
    Neg(Box<OExpr>),
    Bin(Box<OExpr>, char, Box<OExpr>),
}

/// Convert an integer/decimal-sum `Acc::AvgD(s, n)` to its `f64` average once
/// at finalize time, avoiding per-row `i128 -> f64` division during folding.
#[inline]
pub(crate) fn avgd_f64(s: i128, n: u64, ty: Option<Ty>) -> f64 {
    let sc = scale(ty.unwrap_or(Ty::Int));
    if sc == 0 {
        s as f64 / n as f64
    } else {
        (s as f64 / pow10f(sc)) / n as f64
    }
}

/// An aggregate's value as a float (`None`: NULL).
fn acc_f64(a: &Acc, ag: &Agg) -> Option<f64> {
    match *a {
        Acc::None if matches!(ag.f, AggFn::Count | AggFn::CountStar) => Some(0.0),
        Acc::None => None,
        Acc::I(x) => Some(x as f64),
        Acc::D(x) => Some(x as f64 / pow10f(scale(ag.ty.unwrap_or(Ty::Int)))),
        Acc::F(x) => Some(x),
        Acc::Avg(s, n) => Some(s / n as f64),
        Acc::AvgD(s, n) => Some(avgd_f64(s, n, ag.ty)),
        Acc::N(n) => Some(n as f64),
        // Refused in arithmetic at plan time (`oexpr`).
        Acc::T(_) => None,
    }
}

/// An output expression on one group's accumulators (`None`: NULL, a
/// division by zero included).
fn oeval(o: &OExpr, accs: &[Acc], aggs: &[Agg]) -> Option<f64> {
    match o {
        OExpr::Agg(i) => acc_f64(&accs[*i], &aggs[*i]),
        OExpr::Lit(x) => Some(*x),
        OExpr::Neg(x) => oeval(x, accs, aggs).map(|v| -v),
        OExpr::Bin(l, op, r) => {
            let (a, b) = (oeval(l, accs, aggs)?, oeval(r, accs, aggs)?);
            match op {
                '+' => Some(a + b),
                '-' => Some(a - b),
                '*' => Some(a * b),
                _ => (b != 0.0).then(|| a / b),
            }
        }
    }
}

/// A SELECT item as arithmetic over aggregates.
fn oexpr(sides: &mut [Side], e: &Expr, side: &mut Option<usize>, aggs: &mut Vec<Agg>) -> Result<OExpr> {
    Ok(match e {
        Expr::Nested(x) => oexpr(sides, x, side, aggs)?,
        Expr::Function(_) => {
            let a = aggregate(sides, e, side)?.ok_or_else(|| unsupported(format!("the SELECT expression {e}")))?;
            if a.txt.is_some() || a.when.is_some() {
                return Err(unsupported(format!("{e} in arithmetic (MIN/MAX of text, a date or a timestamp is not a number)")));
            }
            aggs.push(a);
            OExpr::Agg(aggs.len() - 1)
        }
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => OExpr::Lit(n.parse().map_err(|_| bad(format!("the number {n}")))?),
            _ => return Err(unsupported(format!("the SELECT expression {e}"))),
        },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => OExpr::Neg(Box::new(oexpr(sides, expr, side, aggs)?)),
        Expr::BinaryOp { left, op, right } => {
            let o = match op {
                BinaryOperator::Plus => '+',
                BinaryOperator::Minus => '-',
                BinaryOperator::Multiply => '*',
                BinaryOperator::Divide => '/',
                _ => return Err(unsupported(format!("the operator {op} over aggregates"))),
            };
            OExpr::Bin(Box::new(oexpr(sides, left, side, aggs)?), o, Box::new(oexpr(sides, right, side, aggs)?))
        }
        _ => return Err(unsupported(format!("the SELECT expression {e}"))),
    })
}

/// A scalar value of the numeric vocabulary.
#[derive(Clone, Copy, Debug)]
enum Num {
    Null,
    Int(i64),
    Dec(i128),
    Float(f64),
}

fn kind_ty(k: ArrowKind) -> Option<Ty> {
    match k {
        ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 => Some(Ty::Int),
        ArrowKind::Decimal { s, .. } => Some(Ty::Dec(s)),
        ArrowKind::Float32 | ArrowKind::Float64 => Some(Ty::Float),
        _ => None,
    }
}

fn type_of(e: &VExpr) -> Result<Ty> {
    Ok(match e {
        VExpr::Col(_, k) => kind_ty(*k).ok_or_else(|| {
            unsupported(format!("arithmetic on a {k:?} column (CAST it, e.g. CAST(x AS DECIMAL(18,2)))"))
        })?,
        VExpr::Cast(_, t) => *t,
        VExpr::Scaled(_, s) => Ty::Dec(*s),
        VExpr::Int(_) => Ty::Int,
        VExpr::Dec(_, s) => Ty::Dec(*s),
        VExpr::Float(_) => Ty::Float,
        VExpr::Neg(x) => type_of(x)?,
        VExpr::CaseB { arms, els, .. } => {
            let mut t: Option<Ty> = None;
            for x in arms.iter().map(|a| &a.1).chain(els.as_deref()) {
                let u = type_of(x)?;
                t = Some(match (t, u) {
                    (None, u) => u,
                    (Some(Ty::Float), _) | (_, Ty::Float) => Ty::Float,
                    (Some(Ty::Int), Ty::Int) => Ty::Int,
                    (Some(a), b) => Ty::Dec(scale(a).max(scale(b))),
                });
            }
            t.unwrap_or(Ty::Int)
        }
        VExpr::Case { arms, els, .. } => {
            let mut t: Option<Ty> = None;
            for x in arms.iter().map(|a| &a.1).chain(els.as_deref()) {
                let u = type_of(x)?;
                t = Some(match (t, u) {
                    (None, u) => u,
                    (Some(Ty::Float), _) | (_, Ty::Float) => Ty::Float,
                    (Some(Ty::Int), Ty::Int) => Ty::Int,
                    (Some(a), b) => Ty::Dec(scale(a).max(scale(b))),
                });
            }
            t.unwrap_or(Ty::Int)
        }
        VExpr::Bin(l, op, r) => {
            let (a, b) = (type_of(l)?, type_of(r)?);
            match (a, b, op) {
                (_, _, '/') | (Ty::Float, _, _) | (_, Ty::Float, _) => Ty::Float,
                (Ty::Int, Ty::Int, _) => Ty::Int,
                (x, y, '*') => Ty::Dec(scale(x) + scale(y)),
                (x, y, _) => Ty::Dec(scale(x).max(scale(y))),
            }
        }
    })
}

fn scale(t: Ty) -> i8 {
    match t {
        Ty::Dec(s) => s,
        _ => 0,
    }
}

const P10: [i128; 39] = {
    let mut a = [1i128; 39];
    let mut i = 1;
    while i < 39 {
        a[i] = a[i - 1] * 10;
        i += 1;
    }
    a
};

/// A value of type `from` as type `to` (a CASE branch brought to the CASE's
/// type: an integer or a narrower decimal widened exactly, or a float).
fn coerce(v: Num, from: Ty, to: Ty) -> Result<Num> {
    Ok(match (v, to) {
        (Num::Null, _) => Num::Null,
        (v, Ty::Float) => Num::Float(as_f64(v, from).unwrap_or(0.0)),
        (Num::Int(x), Ty::Int) => Num::Int(x),
        (Num::Int(x), Ty::Dec(s)) => Num::Dec(rescale(i128::from(x), 0, s)?),
        (Num::Dec(x), Ty::Dec(s)) => Num::Dec(rescale(x, scale(from), s)?),
        (v, t) => return Err(bad(format!("a CASE branch of {from:?} ({v:?}) as {t:?}"))),
    })
}

fn rescale(v: i128, from: i8, to: i8) -> Result<i128> {
    if to == from {
        return Ok(v);
    }
    let d = (to - from) as usize;
    v.checked_mul(*P10.get(d).ok_or_else(|| bad("decimal scale past 38"))?)
        .ok_or_else(|| bad("decimal overflow"))
}

/// 10^s as an f64, off a table for the scales a decimal has (a `powi` per
/// row and cell showed in TPC-H Q19's profile). Up to 10^22 every power is
/// exact, so the table and `powi` agree bit for bit; past it, `powi`.
#[inline]
fn pow10f(s: i8) -> f64 {
    const T: [f64; 23] = {
        let mut t = [1f64; 23];
        let mut i = 1;
        while i < 23 {
            t[i] = t[i - 1] * 10.0;
            i += 1;
        }
        t
    };
    usize::try_from(s).ok().and_then(|i| T.get(i).copied()).unwrap_or_else(|| 10f64.powi(i32::from(s)))
}

fn as_f64(n: Num, t: Ty) -> Option<f64> {
    match n {
        Num::Null => None,
        Num::Int(i) => Some(i as f64),
        Num::Dec(d) => Some(d as f64 / pow10f(scale(t))),
        Num::Float(f) => Some(f),
    }
}

/// Structural equality for exact arithmetic `VExpr` subtrees, enabling
/// per-batch Common Subexpression Elimination (e.g. `l_extendedprice * (1 - l_discount)`
/// computed once and reused across multiple aggregates in TPC-H Q1/Q7/Q8/Q9).
fn vexpr_eq(a: &VExpr, b: &VExpr) -> bool {
    match (a, b) {
        (VExpr::Col(i1, k1), VExpr::Col(i2, k2)) => i1 == i2 && k1 == k2,
        (VExpr::Int(x), VExpr::Int(y)) => x == y,
        (VExpr::Dec(v1, s1), VExpr::Dec(v2, s2)) => v1 == v2 && s1 == s2,
        (VExpr::Neg(x), VExpr::Neg(y)) => vexpr_eq(x, y),
        (VExpr::Scaled(x, s1), VExpr::Scaled(y, s2)) => s1 == s2 && vexpr_eq(x, y),
        (VExpr::Bin(l1, o1, r1), VExpr::Bin(l2, o2, r2)) => o1 == o2 && vexpr_eq(l1, l2) && vexpr_eq(r1, r2),
        _ => false,
    }
}

/// Per-batch zero-copy + CSE exact-arithmetic pool. Leaf `Dec128` columns
/// borrow straight from the `ArrowBatch` without cloning, non-null results
/// carry `None` validity (zero `Vec<bool>` allocation), and shared
/// subexpressions are evaluated once per batch.
pub(crate) struct ExactPool<'p, 'a> {
    exprs: Vec<&'p VExpr>,
    cols: Vec<(std::borrow::Cow<'a, [i128]>, Option<std::borrow::Cow<'a, [u8]>>)>,
}

impl<'p, 'a> ExactPool<'p, 'a> {
    pub(crate) fn new() -> Self {
        Self { exprs: Vec::new(), cols: Vec::new() }
    }

    fn and_valid(
        a: &Option<std::borrow::Cow<'a, [u8]>>,
        b: &Option<std::borrow::Cow<'a, [u8]>>,
    ) -> Option<std::borrow::Cow<'a, [u8]>> {
        match (a, b) {
            (None, None) => None,
            (Some(x), None) => Some(x.clone()),
            (None, Some(y)) => Some(y.clone()),
            (Some(x), Some(y)) => {
                let v: Vec<u8> = x.iter().zip(y.iter()).map(|(&p, &q)| p & q).collect();
                Some(std::borrow::Cow::Owned(v))
            }
        }
    }

    fn eval(&mut self, e: &'p VExpr, b: &'a ArrowBatch) -> Result<Option<usize>> {
        if let Some(pos) = self.exprs.iter().position(|x| vexpr_eq(x, e)) {
            return Ok(Some(pos));
        }
        let n = b.rows;
        let res: (std::borrow::Cow<'a, [i128]>, Option<std::borrow::Cow<'a, [u8]>>) = match e {
            VExpr::Col(i, k) => {
                let int = matches!(kind_ty(*k), Some(Ty::Int));
                match (&b.cols[*i], int) {
                    (FinishedCol::Dec128 { validity, data }, false) if matches!(kind_ty(*k), Some(Ty::Dec(_))) => {
                        (std::borrow::Cow::Borrowed(data.as_slice()), validity.as_deref().map(std::borrow::Cow::Borrowed))
                    }
                    (FinishedCol::I16 { validity, data }, true) => {
                        (std::borrow::Cow::Owned(data.iter().map(|&x| i128::from(x)).collect()), validity.as_deref().map(std::borrow::Cow::Borrowed))
                    }
                    (FinishedCol::I32 { validity, data }, true) => {
                        (std::borrow::Cow::Owned(data.iter().map(|&x| i128::from(x)).collect()), validity.as_deref().map(std::borrow::Cow::Borrowed))
                    }
                    (FinishedCol::I64 { validity, data }, true) => {
                        (std::borrow::Cow::Owned(data.iter().map(|&x| i128::from(x)).collect()), validity.as_deref().map(std::borrow::Cow::Borrowed))
                    }
                    _ => return Ok(None),
                }
            }
            VExpr::Int(v) => (std::borrow::Cow::Owned(vec![i128::from(*v); n]), None),
            VExpr::Dec(v, _) => (std::borrow::Cow::Owned(vec![*v; n]), None),
            VExpr::Scaled(x, _) => {
                if !matches!(type_of(x)?, Ty::Int) {
                    return Ok(None);
                }
                return self.eval(x, b);
            }
            VExpr::Neg(x) => {
                let int = matches!(type_of(x)?, Ty::Int);
                let Some(ix) = self.eval(x, b)? else { return Ok(None) };
                let (src, ok) = (&self.cols[ix].0, self.cols[ix].1.clone());
                let mut out = Vec::with_capacity(n);
                match &ok {
                    None => {
                        for &v in src.iter() {
                            if int && v == i128::from(i64::MIN) {
                                return Err(bad("integer overflow"));
                            }
                            out.push(-v);
                        }
                    }
                    Some(bm) => {
                        for (r, &v) in src.iter().enumerate() {
                            if bm[r >> 3] & (1 << (r & 7)) != 0 {
                                if int && v == i128::from(i64::MIN) {
                                    return Err(bad("integer overflow"));
                                }
                                out.push(-v);
                            } else {
                                out.push(0);
                            }
                        }
                    }
                }
                (std::borrow::Cow::Owned(out), ok)
            }
            VExpr::Bin(l, op, rt) => {
                let (tl, tr, tout) = (type_of(l)?, type_of(rt)?, type_of(e)?);
                if !matches!(op, '+' | '-' | '*') || matches!(tout, Ty::Float) {
                    return Ok(None);
                }
                let lit = |e: &VExpr| match e {
                    VExpr::Int(v) => Some(i128::from(*v)),
                    VExpr::Dec(v, _) => Some(*v),
                    _ => None,
                };
                if let (Ty::Dec(sc), Some(c)) = (tout, lit(l).or_else(|| lit(rt))) {
                    let left = lit(l).is_some();
                    let (other, so, sl) = if left { (rt.as_ref(), scale(tr), scale(tl)) } else { (l.as_ref(), scale(tl), scale(tr)) };
                    let Some(io) = self.eval(other, b)? else { return Ok(None) };
                    let src: &[i128] = &self.cols[io].0;
                    let ok = self.cols[io].1.clone();
                    let over = || bad("decimal overflow");
                    let mut out = Vec::with_capacity(n);
                    match (op, &ok) {
                        ('*', None) => {
                            for &v in src {
                                out.push(v.checked_mul(c).ok_or_else(over)?);
                            }
                        }
                        ('*', Some(bm)) => {
                            for (r, &v) in src.iter().enumerate() {
                                if bm[r >> 3] & (1 << (r & 7)) != 0 {
                                    out.push(v.checked_mul(c).ok_or_else(over)?);
                                } else {
                                    out.push(0);
                                }
                            }
                        }
                        (_, None) => {
                            let c = rescale(c, sl, sc)?;
                            let up = P10.get((sc - so) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                            match (op, left, so == sc) {
                                ('+', _, true) => {
                                    for &v in src {
                                        out.push(c.checked_add(v).ok_or_else(over)?);
                                    }
                                }
                                ('-', true, true) => {
                                    for &v in src {
                                        out.push(c.checked_sub(v).ok_or_else(over)?);
                                    }
                                }
                                ('-', false, true) => {
                                    for &v in src {
                                        out.push(v.checked_sub(c).ok_or_else(over)?);
                                    }
                                }
                                _ => {
                                    for &v in src {
                                        let x = v.checked_mul(up).ok_or_else(over)?;
                                        let r = match (op, left) {
                                            ('+', _) => c.checked_add(x),
                                            ('-', true) => c.checked_sub(x),
                                            _ => x.checked_sub(c),
                                        }
                                        .ok_or_else(over)?;
                                        out.push(r);
                                    }
                                }
                            }
                        }
                        (_, Some(bm)) => {
                            let c = rescale(c, sl, sc)?;
                            let up = P10.get((sc - so) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                            for (r, &v) in src.iter().enumerate() {
                                if bm[r >> 3] & (1 << (r & 7)) != 0 {
                                    let x = if so == sc { v } else { v.checked_mul(up).ok_or_else(over)? };
                                    let val = match (op, left) {
                                        ('+', _) => c.checked_add(x),
                                        ('-', true) => c.checked_sub(x),
                                        _ => x.checked_sub(c),
                                    }
                                    .ok_or_else(over)?;
                                    out.push(val);
                                } else {
                                    out.push(0);
                                }
                            }
                        }
                    }
                    let idx = self.cols.len();
                    self.exprs.push(e);
                    self.cols.push((std::borrow::Cow::Owned(out), ok));
                    return Ok(Some(idx));
                }
                let Some(il) = self.eval(l, b)? else { return Ok(None) };
                let Some(ir) = self.eval(rt, b)? else { return Ok(None) };
                let ok = Self::and_valid(&self.cols[il].1, &self.cols[ir].1);
                let x: &[i128] = &self.cols[il].0;
                let y: &[i128] = &self.cols[ir].0;
                let mut out = Vec::with_capacity(n);
                match (tout, &ok) {
                    (Ty::Dec(_), None) if *op == '*' => {
                        let over = || bad("decimal overflow");
                        for (&xv, &yv) in x.iter().zip(y.iter()) {
                            out.push(xv.checked_mul(yv).ok_or_else(over)?);
                        }
                    }
                    (Ty::Dec(sc), None) => {
                        let (sx, sy) = (scale(tl), scale(tr));
                        let over = || bad("decimal overflow");
                        let ux = P10.get((sc - sx) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                        let uy = P10.get((sc - sy) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                        for (&xv, &yv) in x.iter().zip(y.iter()) {
                            let ax = if sx == sc { xv } else { xv.checked_mul(ux).ok_or_else(over)? };
                            let ay = if sy == sc { yv } else { yv.checked_mul(uy).ok_or_else(over)? };
                            let v = if *op == '+' { ax.checked_add(ay) } else { ax.checked_sub(ay) }.ok_or_else(over)?;
                            out.push(v);
                        }
                    }
                    (Ty::Dec(sc), Some(bm)) => {
                        let (sx, sy) = (scale(tl), scale(tr));
                        let over = || bad("decimal overflow");
                        let ux = P10.get((sc - sx) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                        let uy = P10.get((sc - sy) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                        for r in 0..n {
                            if bm[r >> 3] & (1 << (r & 7)) != 0 {
                                let v = match op {
                                    '*' => x[r].checked_mul(y[r]).ok_or_else(over)?,
                                    '+' => {
                                        let ax = if sx == sc { x[r] } else { x[r].checked_mul(ux).ok_or_else(over)? };
                                        let ay = if sy == sc { y[r] } else { y[r].checked_mul(uy).ok_or_else(over)? };
                                        ax.checked_add(ay).ok_or_else(over)?
                                    }
                                    _ => {
                                        let ax = if sx == sc { x[r] } else { x[r].checked_mul(ux).ok_or_else(over)? };
                                        let ay = if sy == sc { y[r] } else { y[r].checked_mul(uy).ok_or_else(over)? };
                                        ax.checked_sub(ay).ok_or_else(over)?
                                    }
                                };
                                out.push(v);
                            } else {
                                out.push(0);
                            }
                        }
                    }
                    (Ty::Int, None) => {
                        for (&xv, &yv) in x.iter().zip(y.iter()) {
                            let (a, c) = (xv as i64, yv as i64);
                            let v = match op {
                                '+' => a.checked_add(c),
                                '-' => a.checked_sub(c),
                                _ => a.checked_mul(c),
                            }
                            .ok_or_else(|| bad("integer overflow"))?;
                            out.push(i128::from(v));
                        }
                    }
                    (Ty::Int, Some(bm)) => {
                        for r in 0..n {
                            if bm[r >> 3] & (1 << (r & 7)) != 0 {
                                let (a, c) = (x[r] as i64, y[r] as i64);
                                let v = match op {
                                    '+' => a.checked_add(c),
                                    '-' => a.checked_sub(c),
                                    _ => a.checked_mul(c),
                                }
                                .ok_or_else(|| bad("integer overflow"))?;
                                out.push(i128::from(v));
                            } else {
                                out.push(0);
                            }
                        }
                    }
                    (Ty::Float, _) => unreachable!("returned above"),
                }
                (std::borrow::Cow::Owned(out), ok)
            }
            VExpr::Float(_) | VExpr::Cast(..) | VExpr::Case { .. } | VExpr::CaseB { .. } => return Ok(None),
        };
        let idx = self.cols.len();
        self.exprs.push(e);
        self.cols.push(res);
        Ok(Some(idx))
    }
}

/// An exact (integer or decimal) expression over a whole batch, a column at
/// a time: each row's value at the expression's scale, and whether it is
/// non-NULL. The types are worked out once, not per row and node (the row
/// way walked the tree for them at every node of every row). The values and
/// errors are the row way's; `None` when the expression is not one this
/// covers (a float, a CAST, a column of another kind), for the row way.
pub(crate) fn eval_exact(e: &VExpr, b: &ArrowBatch) -> Result<Option<(Vec<i128>, Vec<bool>)>> {
    let n = b.rows;
    let bits = |v: &Option<Vec<u8>>| -> Vec<bool> {
        match v {
            None => vec![true; n],
            Some(bm) => (0..n).map(|r| bm[r / 8] & (1 << (r % 8)) != 0).collect(),
        }
    };
    Ok(Some(match e {
        VExpr::Col(i, k) => {
            let int = matches!(kind_ty(*k), Some(Ty::Int));
            match (&b.cols[*i], int) {
                (FinishedCol::I16 { validity, data }, true) => (data.iter().map(|&x| i128::from(x)).collect(), bits(validity)),
                (FinishedCol::I32 { validity, data }, true) => (data.iter().map(|&x| i128::from(x)).collect(), bits(validity)),
                (FinishedCol::I64 { validity, data }, true) => (data.iter().map(|&x| i128::from(x)).collect(), bits(validity)),
                (FinishedCol::Dec128 { validity, data }, false) if matches!(kind_ty(*k), Some(Ty::Dec(_))) => {
                    (data.clone(), bits(validity))
                }
                _ => return Ok(None),
            }
        }
        VExpr::Int(v) => (vec![i128::from(*v); n], vec![true; n]),
        VExpr::Dec(v, _) => (vec![*v; n], vec![true; n]),
        VExpr::Scaled(x, _) => {
            if !matches!(type_of(x)?, Ty::Int) {
                return Ok(None);
            }
            match eval_exact(x, b)? {
                Some(v) => v,
                None => return Ok(None),
            }
        }
        VExpr::Neg(x) => {
            let int = matches!(type_of(x)?, Ty::Int);
            let Some((mut v, ok)) = eval_exact(x, b)? else { return Ok(None) };
            for (x, &o) in v.iter_mut().zip(&ok) {
                if o {
                    if int && *x == i128::from(i64::MIN) {
                        return Err(bad("integer overflow"));
                    }
                    *x = -*x;
                }
            }
            (v, ok)
        }
        VExpr::Bin(l, op, rt) => {
            let (tl, tr, tout) = (type_of(l)?, type_of(rt)?, type_of(e)?);
            if !matches!(op, '+' | '-' | '*') || matches!(tout, Ty::Float) {
                return Ok(None);
            }
            // A literal operand is rescaled once, not once per row.
            let lit = |e: &VExpr| match e {
                VExpr::Int(v) => Some(i128::from(*v)),
                VExpr::Dec(v, _) => Some(*v),
                _ => None,
            };
            if let (Ty::Dec(sc), Some(c)) = (tout, lit(l).or_else(|| lit(rt))) {
                let left = lit(l).is_some();
                let (other, so, sl) = if left { (rt, scale(tr), scale(tl)) } else { (l, scale(tl), scale(tr)) };
                let Some((mut v, ok)) = eval_exact(other, b)? else { return Ok(None) };
                let over = || bad("decimal overflow");
                match op {
                    '*' => {
                        for r in 0..n {
                            if ok[r] {
                                v[r] = if left { c.checked_mul(v[r]) } else { v[r].checked_mul(c) }.ok_or_else(over)?;
                            }
                        }
                    }
                    _ => {
                        let c = rescale(c, sl, sc)?;
                        let up = P10.get((sc - so) as usize).copied().ok_or_else(|| bad("decimal scale past 38"))?;
                        for r in 0..n {
                            if ok[r] {
                                let x = if so == sc { v[r] } else { v[r].checked_mul(up).ok_or_else(over)? };
                                v[r] = match (op, left) {
                                    ('+', _) => c.checked_add(x),
                                    ('-', true) => c.checked_sub(x),
                                    _ => x.checked_sub(c),
                                }
                                .ok_or_else(over)?;
                            }
                        }
                    }
                }
                return Ok(Some((v, ok)));
            }
            let Some((x, okx)) = eval_exact(l, b)? else { return Ok(None) };
            let Some((y, oky)) = eval_exact(rt, b)? else { return Ok(None) };
            let mut out = vec![0i128; n];
            let ok: Vec<bool> = okx.iter().zip(&oky).map(|(a, c)| *a && *c).collect();
            match tout {
                Ty::Int => {
                    for r in 0..n {
                        if !ok[r] {
                            continue;
                        }
                        let (a, c) = (x[r] as i64, y[r] as i64);
                        out[r] = i128::from(
                            match op {
                                '+' => a.checked_add(c),
                                '-' => a.checked_sub(c),
                                _ => a.checked_mul(c),
                            }
                            .ok_or_else(|| bad("integer overflow"))?,
                        );
                    }
                }
                Ty::Dec(sc) => {
                    let (sx, sy) = (scale(tl), scale(tr));
                    let over = || bad("decimal overflow");
                    for r in 0..n {
                        if !ok[r] {
                            continue;
                        }
                        out[r] = match op {
                            '*' => x[r].checked_mul(y[r]).ok_or_else(over)?,
                            '+' => rescale(x[r], sx, sc)?.checked_add(rescale(y[r], sy, sc)?).ok_or_else(over)?,
                            _ => rescale(x[r], sx, sc)?.checked_sub(rescale(y[r], sy, sc)?).ok_or_else(over)?,
                        };
                    }
                }
                Ty::Float => unreachable!("returned above"),
            }
            (out, ok)
        }
        VExpr::Float(_) | VExpr::Cast(..) | VExpr::Case { .. } | VExpr::CaseB { .. } => return Ok(None),
    }))
}

/// Evaluate `e` (of type `t`) on row `r` of `b`.
fn eval(e: &VExpr, b: &ArrowBatch, r: usize) -> Result<Num> {
    Ok(match e {
        VExpr::Col(i, _) => cell_num(&b.cols[*i], r),
        VExpr::Int(v) => Num::Int(*v),
        VExpr::Dec(v, _) => Num::Dec(*v),
        VExpr::Float(v) => Num::Float(*v),
        VExpr::CaseB { .. } => return Err(bad("a CASE over the build table evaluated without its group")),
        VExpr::Case { arms, els, tys } => {
            let to = type_of(e)?;
            let pick = arms.iter().find(|(p, _)| peval(p, b, r, tys) == Some(true)).map(|a| &a.1).or(els.as_deref());
            match pick {
                None => Num::Null,
                Some(x) => coerce(eval(x, b, r)?, type_of(x)?, to)?,
            }
        }
        VExpr::Cast(x, t) => {
            if let VExpr::Col(i, ArrowKind::Utf8) = x.as_ref() {
                let Some(raw) = cell_text(&b.cols[*i], r) else { return Ok(Num::Null) };
                let txt = std::str::from_utf8(raw).unwrap_or("").trim();
                if txt.is_empty() {
                    return Ok(Num::Null);
                }
                let fail = || bad(format!("CAST of {txt:?} to {t:?}"));
                return Ok(match t {
                    Ty::Int => Num::Int(txt.parse().map_err(|_| fail())?),
                    Ty::Float => Num::Float(txt.parse().map_err(|_| fail())?),
                    Ty::Dec(s) => match number(txt).map_err(|_| fail())? {
                        VExpr::Int(v) => Num::Dec(rescale(v as i128, 0, *s)?),
                        VExpr::Dec(v, vs) if vs <= *s => Num::Dec(rescale(v, vs, *s)?),
                        _ => return Err(bad(format!("CAST of {txt:?} to DECIMAL with scale {s} would round"))),
                    },
                });
            }
            let ti = type_of(x)?;
            match (eval(x, b, r)?, t) {
                (Num::Null, _) => Num::Null,
                (v, Ty::Float) => Num::Float(as_f64(v, ti).unwrap_or(0.0)),
                (Num::Int(v), Ty::Int) => Num::Int(v),
                (Num::Int(v), Ty::Dec(s)) => Num::Dec(rescale(v as i128, 0, *s)?),
                (Num::Dec(v), Ty::Dec(s)) if scale(ti) <= *s => Num::Dec(rescale(v, scale(ti), *s)?),
                _ => return Err(unsupported(format!("CAST from {ti:?} to {t:?}"))),
            }
        }
        VExpr::Scaled(x, _) => match eval(x, b, r)? {
            Num::Int(v) => Num::Dec(i128::from(v)),
            Num::Null => Num::Null,
            _ => return Err(bad("a scaled decimal that is not an integer")),
        },
        VExpr::Neg(x) => match eval(x, b, r)? {
            Num::Null => Num::Null,
            Num::Int(v) => Num::Int(v.checked_neg().ok_or_else(|| bad("integer overflow"))?),
            Num::Dec(v) => Num::Dec(-v),
            Num::Float(v) => Num::Float(-v),
        },
        VExpr::Bin(l, op, rt) => {
            let (tl, tr, tout) = (type_of(l)?, type_of(rt)?, type_of(e)?);
            let (a, c) = (eval(l, b, r)?, eval(rt, b, r)?);
            if matches!(a, Num::Null) || matches!(c, Num::Null) {
                return Ok(Num::Null);
            }
            match tout {
                Ty::Float => {
                    let (x, y) = (as_f64(a, tl).unwrap_or(0.0), as_f64(c, tr).unwrap_or(0.0));
                    Num::Float(match op {
                        '+' => x + y,
                        '-' => x - y,
                        '*' => x * y,
                        _ => {
                            if y == 0.0 {
                                return Ok(Num::Null);
                            }
                            x / y
                        }
                    })
                }
                Ty::Int => {
                    let (Num::Int(x), Num::Int(y)) = (a, c) else {
                        return Err(bad("integer expression invariant"));
                    };
                    Num::Int(
                        match op {
                            '+' => x.checked_add(y),
                            '-' => x.checked_sub(y),
                            _ => x.checked_mul(y),
                        }
                        .ok_or_else(|| bad("integer overflow"))?,
                    )
                }
                Ty::Dec(s) => {
                    let x = match a {
                        Num::Int(v) => v as i128,
                        Num::Dec(v) => v,
                        _ => return Err(bad("decimal expression invariant")),
                    };
                    let y = match c {
                        Num::Int(v) => v as i128,
                        Num::Dec(v) => v,
                        _ => return Err(bad("decimal expression invariant")),
                    };
                    let (sx, sy) = (scale(tl), scale(tr));
                    Num::Dec(match op {
                        '*' => x.checked_mul(y).ok_or_else(|| bad("decimal overflow"))?,
                        '+' => rescale(x, sx, s)?
                            .checked_add(rescale(y, sy, s)?)
                            .ok_or_else(|| bad("decimal overflow"))?,
                        _ => rescale(x, sx, s)?
                            .checked_sub(rescale(y, sy, s)?)
                            .ok_or_else(|| bad("decimal overflow"))?,
                    })
                }
            }
        }
    })
}

fn valid(v: &Option<Vec<u8>>, r: usize) -> bool {
    v.as_ref().is_none_or(|bm| bm[r / 8] & (1 << (r % 8)) != 0)
}

fn cell_num(c: &FinishedCol, r: usize) -> Num {
    match c {
        FinishedCol::I16 { validity, data } if valid(validity, r) => Num::Int(i64::from(data[r])),
        FinishedCol::I32 { validity, data } if valid(validity, r) => Num::Int(i64::from(data[r])),
        FinishedCol::I64 { validity, data } if valid(validity, r) => Num::Int(data[r]),
        FinishedCol::F32 { validity, data } if valid(validity, r) => Num::Float(f64::from(data[r])),
        FinishedCol::F64 { validity, data } if valid(validity, r) => Num::Float(data[r]),
        FinishedCol::Dec128 { validity, data } if valid(validity, r) => Num::Dec(data[r]),
        _ => Num::Null,
    }
}

/// The join key of row `r`, if it is not NULL. A text key (a CSV or a sheet)
/// is read as an integer; one that is not is refused, naming it.
fn key_at(c: &FinishedCol, r: usize) -> Result<Option<i64>> {
    if let FinishedCol::Utf8 { validity, offsets, data } = c {
        if !valid(validity, r) {
            return Ok(None);
        }
        let t = &data[offsets[r] as usize..offsets[r + 1] as usize];
        let t = std::str::from_utf8(t).unwrap_or("").trim();
        if t.is_empty() {
            return Ok(None);
        }
        return t
            .parse::<i64>()
            .map(Some)
            .map_err(|_| bad(format!("the join key value {t:?} is not an integer")));
    }
    Ok(match cell_num(c, r) {
        Num::Int(v) => Some(v),
        _ => None,
    })
}

/// Pre-bound join-key column reader for tight row loops (avoids per-row
/// `FinishedCol` enum dispatch on the dense integer key lanes).
enum KeyCol<'a> {
    I16(&'a [i16], Option<&'a [u8]>),
    I32(&'a [i32], Option<&'a [u8]>),
    I64(&'a [i64], Option<&'a [u8]>),
    Fallback(&'a FinishedCol),
}

impl<'a> KeyCol<'a> {
    #[inline]
    fn new(c: &'a FinishedCol) -> Self {
        match c {
            FinishedCol::I16 { validity, data } => Self::I16(data, validity.as_deref()),
            FinishedCol::I32 { validity, data } => Self::I32(data, validity.as_deref()),
            FinishedCol::I64 { validity, data } => Self::I64(data, validity.as_deref()),
            _ => Self::Fallback(c),
        }
    }

    #[inline(always)]
    fn get(&self, r: usize) -> Result<Option<i64>> {
        match *self {
            Self::I32(d, None) => Ok(Some(i64::from(d[r]))),
            Self::I64(d, None) => Ok(Some(d[r])),
            Self::I16(d, None) => Ok(Some(i64::from(d[r]))),
            Self::I32(d, Some(bm)) => Ok(if bm[r >> 3] & (1 << (r & 7)) != 0 { Some(i64::from(d[r])) } else { None }),
            Self::I64(d, Some(bm)) => Ok(if bm[r >> 3] & (1 << (r & 7)) != 0 { Some(d[r]) } else { None }),
            Self::I16(d, Some(bm)) => Ok(if bm[r >> 3] & (1 << (r & 7)) != 0 { Some(i64::from(d[r])) } else { None }),
            Self::Fallback(c) => key_at(c, r),
        }
    }
}

/// A text cell's bytes, if it is a non-NULL Utf8 cell.
fn cell_text(c: &FinishedCol, r: usize) -> Option<&[u8]> {
    match c {
        FinishedCol::Utf8 { validity, offsets, data } if valid(validity, r) => {
            Some(&data[offsets[r] as usize..offsets[r + 1] as usize])
        }
        _ => None,
    }
}

/// A WHERE conjunct evaluated per row, for a side whose source cannot filter.
#[derive(Clone, Debug)]
enum PExpr {
    And(Box<PExpr>, Box<PExpr>),
    Or(Box<PExpr>, Box<PExpr>),
    Not(Box<PExpr>),
    IsNull(usize, bool),
    /// (read position, operator, literal).
    Cmp(usize, BinaryOperator, Lit),
    In(usize, Vec<Lit>, bool),
    /// (read position, pattern, negated, the column's collation): `%` any
    /// run, `_` one character; a CHAR(n) value's trailing spaces are not
    /// matched, a `_ci` column's case is folded (the pattern's at plan time).
    Like(usize, String, bool, Coll),
    /// `ABS(col % n) = i` over an integer column: the part filter a query
    /// answered in parts (`partitioned`) adds, here for a stage table.
    Part(usize, i64, i64),
    /// A compare over a text column under a MySQL pre-0900 `_ci` collation:
    /// a value at this read position that is not ASCII marks the statement
    /// (refused when it ends: [`STMT_LEGACY`]), then the inner compare runs.
    Legacy(usize, Box<PExpr>, std::sync::Arc<std::sync::atomic::AtomicBool>),
}

/// SQL LIKE of `t` against `pat` (`%` any run, `_` one character), by
/// characters, without an escape.
fn like(t: &str, pat: &str) -> bool {
    // ASCII both: the same walk over bytes, nothing allocated (a per-row
    // LIKE collected two Vec<char> a row: 13% of TPC-H Q14's CPU).
    if t.is_ascii() && pat.is_ascii() {
        return like_bytes(t.as_bytes(), pat.as_bytes());
    }
    let (t, p): (Vec<char>, Vec<char>) = (t.chars().collect(), pat.chars().collect());
    let (mut i, mut j) = (0usize, 0usize);
    let (mut star, mut mark) = (None::<usize>, 0usize);
    while i < t.len() {
        if j < p.len() && (p[j] == '_' || p[j] == t[i]) {
            i += 1;
            j += 1;
        } else if j < p.len() && p[j] == '%' {
            star = Some(j);
            mark = i;
            j += 1;
        } else if let Some(s) = star {
            j = s + 1;
            mark += 1;
            i = mark;
        } else {
            return false;
        }
    }
    while j < p.len() && p[j] == '%' {
        j += 1;
    }
    j == p.len()
}

/// [`like`] over ASCII bytes (a byte is a character).
fn like_bytes(t: &[u8], p: &[u8]) -> bool {
    let (mut i, mut j) = (0usize, 0usize);
    let (mut star, mut mark) = (None::<usize>, 0usize);
    while i < t.len() {
        if j < p.len() && (p[j] == b'_' || p[j] == t[i]) {
            i += 1;
            j += 1;
        } else if j < p.len() && p[j] == b'%' {
            star = Some(j);
            mark = i;
            j += 1;
        } else if let Some(s) = star {
            j = s + 1;
            mark += 1;
            i = mark;
        } else {
            return false;
        }
    }
    while j < p.len() && p[j] == b'%' {
        j += 1;
    }
    j == p.len()
}

#[derive(Clone, Debug)]
enum Lit {
    Num(f64),
    /// A number written with a fraction (`1772627.2087`): mantissa and
    /// scale, so a decimal column compares with it exactly (TPC-H Q15's
    /// `total_revenue = MAX(total_revenue)`).
    Dec(i128, i8),
    Str(String),
    /// A string compared under the column's collation
    /// ([`ArrowField::padded`], [`ArrowField::ci`]).
    Coll(String, Coll),
    Bool(bool),
    /// A number (or a string spelling one) against decimal text: compared
    /// as numbers ([`dec_cmp_text`], p20).
    DecText(String),
}

/// A literal as decimal text for a decimal-text column: a number, `-` a
/// number, or a string that spells one (Postgres casts it).
fn dectext_lit(x: &Expr) -> Option<Lit> {
    let t = match x {
        Expr::Nested(y) => return dectext_lit(y),
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => n.clone(),
            Value::SingleQuotedString(t) => t.clone(),
            _ => return None,
        },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => match dectext_lit(expr)? {
            Lit::DecText(t) if !t.starts_with('-') => format!("-{t}"),
            _ => return None,
        },
        _ => return None,
    };
    dec_parse(t.as_bytes())?;
    Some(Lit::DecText(t))
}

/// How a text column compares: trailing spaces ignored (`pad`), case
/// folded (`ci`), accents folded (`ai`: MySQL's `_ai_ci` and `general_ci`,
/// `'é' = 'e'`), as the column's server compares.
#[derive(Clone, Copy, Debug, PartialEq, Default)]
struct Coll {
    pad: bool,
    /// MySQL's (its fields sort NULLs low): padded text orders PAD SPACE
    /// there, stripped on Postgres ([`Pad`]).
    my: bool,
    ci: bool,
    ai: bool,
    /// A MySQL `_ci` collation from before 0900 (`general_ci`,
    /// `unicode_ci`, `latin1_swedish_ci`, MariaDB's): its weights are not
    /// 0900's (general_ci keeps `æ`, `ø`, `ß` apart from `ae`, `o`, `ss`),
    /// so only ASCII folds here; a GROUP BY or DISTINCT meeting a value
    /// that is not ASCII is refused by name (W1 round P, QA C10).
    legacy: bool,
    /// Decimal text (p20): values equal as numbers are one group, kept
    /// under the first spelling met (`1.0` and `1.00`: [`dec_norm`]).
    dec: bool,
}

impl Coll {
    fn of(f: &ArrowField) -> Coll {
        let legacy = f.ci && f.nulls_low && f.locale.as_deref().is_some_and(|c| !c.contains("0900"));
        Coll { pad: f.padded, my: f.nulls_low, ci: f.ci, ai: f.ai, legacy, dec: f.tord.class == crate::read::TClass::Decimal }
    }

    fn plain(self) -> bool {
        !self.pad && !self.ci && !self.dec
    }

    /// The bytes two values are equal by under this collation: padding off,
    /// case folded, accents and the letters UCA weighs as base letters
    /// (`ß` = `ss`, `æ` = `ae`, `ø` = `o`, …) folded. ASCII folds in place.
    fn fold<'a>(self, t: &'a [u8]) -> std::borrow::Cow<'a, [u8]> {
        use std::borrow::Cow;
        if self.dec {
            return dec_norm(t);
        }
        // Spaces only: a trailing tab or newline counts under both rules
        // (it was trimmed too, which made 'a\t' one group with 'a').
        let t = if self.pad { strip_spaces(t) } else { t };
        if !self.ci {
            return Cow::Borrowed(t);
        }
        if t.is_ascii() {
            return if t.iter().any(u8::is_ascii_uppercase) { Cow::Owned(t.to_ascii_lowercase()) } else { Cow::Borrowed(t) };
        }
        if self.legacy {
            // Not folded: its weights are not known here. The GROUP BY
            // refuses it, the ORDER BY check refuses a pair with it, and a
            // compare evaluated here marks its statement (`PExpr::Legacy`).
            return Cow::Borrowed(t);
        }
        let s = String::from_utf8_lossy(t);
        if !self.ai {
            return Cow::Owned(s.to_lowercase().into_bytes());
        }
        use unicode_normalization::char::is_combining_mark;
        use unicode_normalization::UnicodeNormalization as _;
        let mut out = String::with_capacity(s.len());
        for c in s.nfkd().filter(|c| !is_combining_mark(*c)) {
            match c {
                'ß' | 'ẞ' => out.push_str("ss"),
                'æ' | 'Æ' => out.push_str("ae"),
                'œ' | 'Œ' => out.push_str("oe"),
                'ø' | 'Ø' => out.push('o'),
                'đ' | 'Đ' => out.push('d'),
                'ł' | 'Ł' => out.push('l'),
                'ħ' | 'Ħ' => out.push('h'),
                'ı' => out.push('i'),
                c => out.extend(c.to_lowercase()),
            }
        }
        Cow::Owned(out.into_bytes())
    }

    /// `t` against `y` under this collation.
    fn cmp(self, t: &[u8], y: &[u8]) -> std::cmp::Ordering {
        if self.plain() {
            return t.cmp(y);
        }
        txt_cmp(&self.fold(t), &self.fold(y), self.pad_rule())
    }

    /// The padding rule its order follows ([`Pad`]).
    fn pad_rule(self) -> Pad {
        match (self.pad, self.my) {
            (false, _) => Pad::No,
            (true, true) => Pad::Space,
            (true, false) => Pad::Strip,
        }
    }

    /// The value a LIKE matches (the pattern was folded the same way at
    /// plan time).
    fn like_text<'a>(self, t: &'a [u8]) -> Option<std::borrow::Cow<'a, str>> {
        use std::borrow::Cow;
        match self.fold(t) {
            Cow::Borrowed(b) => std::str::from_utf8(b).ok().map(Cow::Borrowed),
            Cow::Owned(v) => String::from_utf8(v).ok().map(Cow::Owned),
        }
    }
}

/// The cell as a comparable value: text, number or bool.
enum Cv<'a> {
    Null,
    Num(f64),
    Text(&'a [u8]),
    Bool(bool),
}

fn cv<'a>(c: &'a FinishedCol, r: usize, ty: Option<Ty>) -> Cv<'a> {
    if let Some(t) = cell_text(c, r) {
        return Cv::Text(t);
    }
    match c {
        FinishedCol::Bool { validity, data } if valid(validity, r) => Cv::Bool(data[r / 8] & (1 << (r % 8)) != 0),
        _ => match as_f64(cell_num(c, r), ty.unwrap_or(Ty::Float)) {
            Some(f) => Cv::Num(f),
            None => Cv::Null,
        },
    }
}

/// Three-valued: `None` = unknown (a NULL took part); a row passes on Some(true).
fn peval(e: &PExpr, b: &ArrowBatch, r: usize, tys: &[Option<Ty>]) -> Option<bool> {
    use std::cmp::Ordering as O;
    let cmp = |i: usize, l: &Lit| -> Option<O> {
        if let (Lit::Dec(m, ls), FinishedCol::Dec128 { validity, data }, Some(Ty::Dec(cs))) = (l, &b.cols[i], tys[i]) {
            if !valid(validity, r) {
                return None;
            }
            return dec_cmp(data[r], cs, *m, *ls);
        }
        match (cv(&b.cols[i], r, tys[i]), l) {
            (Cv::Null, _) => None,
            (Cv::Num(x), Lit::Num(y)) => x.partial_cmp(y),
            (Cv::Num(x), Lit::Dec(m, ls)) => x.partial_cmp(&(*m as f64 / pow10f(*ls))),
            (Cv::Text(t), Lit::Dec(m, ls)) => std::str::from_utf8(t).ok()?.trim().parse::<f64>().ok()?.partial_cmp(&(*m as f64 / pow10f(*ls))),
            // Trailing spaces count for VARCHAR and TEXT, not for CHAR(n)
            // (PG's bpchar): TPC-H's l_shipmode arrives padded.
            (Cv::Text(t), Lit::Str(y)) => Some(t.cmp(y.as_bytes())),
            (Cv::Text(t), Lit::Coll(y, c)) => Some(c.cmp(t, y.as_bytes())),
            (Cv::Text(t), Lit::DecText(y)) => Some(dec_cmp_text(t, y.as_bytes())),
            (Cv::Text(t), Lit::Num(y)) => std::str::from_utf8(t).ok()?.trim().parse::<f64>().ok()?.partial_cmp(y),
            (Cv::Bool(x), Lit::Bool(y)) => Some(x.cmp(y)),
            (Cv::Text(t), Lit::Bool(y)) => Some(matches!(t, b"true" | b"t" | b"1").cmp(y)),
            _ => None,
        }
    };
    match e {
        PExpr::And(a, c) => match (peval(a, b, r, tys), peval(c, b, r, tys)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        PExpr::Or(a, c) => match (peval(a, b, r, tys), peval(c, b, r, tys)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
        PExpr::Not(a) => peval(a, b, r, tys).map(|x| !x),
        PExpr::IsNull(i, neg) => {
            // The cell's own validity (p20): a binary cell has no value `cv`
            // reads, so COUNT(DISTINCT varbinary) counted none (0 vs 3).
            let null = match &b.cols[*i] {
                FinishedCol::Bin { validity, .. } => !valid(validity, r),
                c => matches!(cv(c, r, tys[*i]), Cv::Null),
            };
            Some(null != *neg)
        }
        PExpr::Cmp(i, op, l) => {
            let o = cmp(*i, l)?;
            Some(match op {
                BinaryOperator::Eq => o == O::Equal,
                BinaryOperator::NotEq => o != O::Equal,
                BinaryOperator::Lt => o == O::Less,
                BinaryOperator::LtEq => o != O::Greater,
                BinaryOperator::Gt => o == O::Greater,
                _ => o != O::Less,
            })
        }
        PExpr::Part(i, n, k) => key_at(&b.cols[*i], r).ok().flatten().map(|v| (v % *n).abs() == *k),
        PExpr::Legacy(i, inner, mark) => {
            if let Cv::Text(t) = cv(&b.cols[*i], r, tys[*i]) {
                if !t.is_ascii() {
                    mark.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            }
            peval(inner, b, r, tys)
        }
        PExpr::Like(i, pat, neg, c) => match cv(&b.cols[*i], r, tys[*i]) {
            Cv::Text(t) => Some(like(&c.like_text(t)?, pat) != *neg),
            _ => None,
        },
        PExpr::In(i, ls, neg) => {
            let mut unknown = false;
            for l in ls {
                match cmp(*i, l) {
                    Some(O::Equal) => return Some(!*neg),
                    None => unknown = true,
                    _ => {}
                }
            }
            if unknown {
                None
            } else {
                Some(*neg)
            }
        }
    }
}

/// `a / 10^sa` against `b / 10^sb`, exactly (`None` past i128).
fn dec_cmp(a: i128, sa: i8, b: i128, sb: i8) -> Option<std::cmp::Ordering> {
    let up = |v: i128, by: i8| -> Option<i128> { (0..by).try_fold(v, |x, _| x.checked_mul(10)) };
    let s = sa.max(sb);
    Some(up(a, s - sa)?.cmp(&up(b, s - sb)?))
}

impl Lit {
    /// The literal as a float, when it is a number.
    fn num(&self) -> Option<f64> {
        match self {
            Lit::Num(f) => Some(*f),
            Lit::Dec(m, s) => Some(*m as f64 / pow10f(*s)),
            _ => None,
        }
    }
}

/// A numeric literal's digits as (mantissa, scale), when it has a fraction
/// and fits.
fn dec_lit(n: &str) -> Option<Lit> {
    let (i, f) = n.split_once('.')?;
    if f.is_empty() || f.len() > 30 || !i.bytes().chain(f.bytes()).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let m: i128 = format!("{i}{f}").parse().ok()?;
    Some(Lit::Dec(m, i8::try_from(f.len()).ok()?))
}

fn lit(e: &Expr) -> Option<Lit> {
    match e {
        // Arithmetic of numbers, folded (TPC-H Q19's `1 + 10`).
        Expr::BinaryOp { left, op, right } if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply | BinaryOperator::Divide) => {
            let (a, b) = (lit(left)?.num()?, lit(right)?.num()?);
            Some(Lit::Num(match op {
                BinaryOperator::Plus => a + b,
                BinaryOperator::Minus => a - b,
                BinaryOperator::Multiply => a * b,
                _ => a / b,
            }))
        }
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => dec_lit(n).or_else(|| n.parse::<f64>().ok().map(Lit::Num)),
            Value::SingleQuotedString(t) => Some(Lit::Str(t.clone())),
            Value::Boolean(x) => Some(Lit::Bool(*x)),
            _ => None,
        },
        Expr::TypedString { data_type: sqlparser::ast::DataType::Date, value } => match value {
            Value::SingleQuotedString(t) => days_from_text(t).map(|d| Lit::Num(d as f64)),
            _ => None,
        },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => match lit(expr)? {
            Lit::Num(f) => Some(Lit::Num(-f)),
            Lit::Dec(m, s) => Some(Lit::Dec(-m, s)),
            _ => None,
        },
        Expr::Nested(x) => lit(x),
        _ => None,
    }
}

/// Days since 1970-01-01 of a `YYYY-MM-DD` text (Howard Hinnant's
/// days_from_civil), `None` when it is not one.
fn days_from_text(t: &str) -> Option<i64> {
    let t = t.trim();
    let (y, rest) = t.split_once('-')?;
    let (m, d) = rest.split_once('-')?;
    let d = d.get(..2).filter(|_| d.len() == 2 || !d.as_bytes()[2].is_ascii_digit())?;
    let (y, m, d): (i64, i64, i64) = (y.parse().ok()?, m.parse().ok()?, d.parse().ok()?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// `ABS(x % n) = k` (integers `n > 0`, `k`): x, n, k.
fn part_of<'a>(left: &'a Expr, right: &Expr) -> Option<(&'a Expr, i64, i64)> {
    let k = right.to_string().parse::<i64>().ok()?;
    let Expr::Function(f) = left else { return None };
    if !f.name.to_string().eq_ignore_ascii_case("abs") {
        return None;
    }
    let FunctionArguments::List(l) = &f.args else { return None };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(a))] = l.args.as_slice() else { return None };
    let a = match a {
        Expr::Nested(x) => x.as_ref(),
        x => x,
    };
    let Expr::BinaryOp { left: x, op: BinaryOperator::Modulo, right: n } = a else { return None };
    let n = n.to_string().parse::<i64>().ok().filter(|n| *n > 0)?;
    Some((x.as_ref(), n, k))
}

/// The words every class refusal carries ([`type_refusal`]): how the dry
/// pass knows one (p21).
const TYPE_REFUSED: &str = " is refused: ";

/// What a refused use of a column needs from its type (p20).
#[derive(Clone, Copy)]
enum TypeUse {
    Order,
    MinMax,
    Group,
    Literal,
}

/// One wording for every type refusal (p20, QA type sweep): the column, its
/// source type, the use, why, and the remedy. Up front, before any read.
fn type_refusal(col: &str, t: &crate::read::TypeOrder, u: TypeUse) -> Error {
    use crate::read::TClass;
    // p21: every class check runs in the dry pass, before any read; one
    // that fires after a read is a check the dry pass missed (B3).
    debug_assert!(
        SQL_DRY.try_with(|_| ()).is_ok() || !STMT_PLAN.try_with(|m| m.borrow().read).unwrap_or(false),
        "a class refusal after a read: {col}"
    );
    let ty = t.ty.as_deref().unwrap_or("this type");
    let what = match u {
        TypeUse::Order => "ORDER BY",
        TypeUse::MinMax => "MIN/MAX",
        TypeUse::Group => "GROUP BY / DISTINCT / COUNT(DISTINCT)",
        TypeUse::Literal => "a comparison with a literal evaluated by apitap",
    };
    let why = match (t.class, u) {
        (TClass::Enum, TypeUse::Order | TypeUse::MinMax) => "an enum orders by its declaration, not by its labels".to_string(),
        (TClass::Byte, TypeUse::MinMax) => format!("the source has no MIN/MAX for {ty}"),
        (_, TypeUse::Literal) => format!("apitap holds it as the text the source sends, and a literal's text need not be the value's own (as {ty} spells it)"),
        (_, TypeUse::Group) => format!("apitap holds it as the text the source sends, and two different texts can be one {ty} value"),
        _ => format!("apitap holds it as the text the source sends, which does not order as {ty} does"),
    };
    let remedy = match t.class {
        TClass::Enum => "expose its position as an integer column in a view on the source (array_position(enum_range(NULL::<type>), col) on Postgres, col+0 on MySQL), or order by another column",
        _ => "expose it in a view on the source as a type apitap compares natively (an integer, numeric(p,s), a timestamp or text), or leave it out of this use",
    };
    bad(format!("{what} on {col} ({ty}){TYPE_REFUSED}{why}; {remedy}"))
}

/// Compile a conjunct of side `s` for per-row evaluation.
/// A per-row condition for side `s` ([`pexpr_inner`]); each text column it
/// compares under a MySQL pre-0900 `_ci` collation is wrapped so a value
/// that is not ASCII marks the statement (`PExpr::Legacy`), and a literal or
/// LIKE pattern that is not ASCII there is refused here (W1 round P).
fn pexpr(sides: &mut [Side], s: usize, e: &Expr) -> Result<PExpr> {
    let mut pe = pexpr_inner(sides, s, e)?;
    let mut cols = Vec::new();
    pe.cols(&mut cols);
    for c in cols {
        let f = &sides[s].schema[sides[s].read[c]];
        if !Coll::of(f).legacy {
            continue;
        }
        let name = f.name.clone();
        if !e.to_string().is_ascii() {
            return Err(bad(format!(
                "the condition {e} compares {name} (a MySQL collation from before 0900: {}) with text that is not ASCII, \
                 whose weights apitap does not know; compare under utf8mb4_0900_ai_ci or utf8mb4_bin in the source",
                f.locale.as_deref().unwrap_or("?")
            )));
        }
        let mark = STMT_LEGACY.try_with(|m| m.clone()).map_err(|_| {
            bad(format!("the condition {e} on {name} (a MySQL collation from before 0900) outside a statement's context"))
        })?;
        pe = PExpr::Legacy(c, Box::new(pe), mark);
    }
    Ok(pe)
}

fn pexpr_inner(sides: &mut [Side], s: usize, e: &Expr) -> Result<PExpr> {
    let col = |sides: &mut [Side], x: &Expr| -> Result<Option<usize>> {
        Ok(match column_of(sides, x)? {
            Some((ss, c)) if ss == s => Some(sides[s].want(c)),
            _ => None,
        })
    };
    let side_name = sides[s].name.clone();
    // A string literal compares under its column's collation (`Lit::Coll`).
    // p20: a column held as its type's text form compares with a literal
    // only where the literal's text is the value's own: decimal text as a
    // number (`Lit::DecText`), an enum's label for = / <> / IN; any other
    // class is refused by name.
    let padl = |sides: &[Side], c: usize, l: Lit, x: &Expr, eq: bool| -> Result<Lit> {
        let f = &sides[s].schema[sides[s].read[c]];
        if f.kind == ArrowKind::Utf8 {
            match f.tord.class {
                crate::read::TClass::Collated => {}
                crate::read::TClass::Decimal => {
                    return dectext_lit(x).ok_or_else(|| type_refusal(&f.name, &f.tord, TypeUse::Literal));
                }
                crate::read::TClass::Enum if eq => {}
                _ => return Err(type_refusal(&f.name, &f.tord, TypeUse::Literal)),
            }
        }
        Ok(match l {
            Lit::Str(t) if !Coll::of(f).plain() => Lit::Coll(t, Coll::of(f)),
            l => l,
        })
    };
    let eqop = |o: &BinaryOperator| matches!(o, BinaryOperator::Eq | BinaryOperator::NotEq);
    let no = || unsupported(format!("the WHERE condition {e} on {side_name} (comparisons of a column with a literal, IN, IS NULL, AND/OR/NOT)"));
    Ok(match e {
        Expr::Nested(x) => pexpr_inner(sides, s, x)?,
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            PExpr::And(Box::new(pexpr_inner(sides, s, left)?), Box::new(pexpr_inner(sides, s, right)?))
        }
        Expr::BinaryOp { left, op: BinaryOperator::Or, right } => {
            PExpr::Or(Box::new(pexpr_inner(sides, s, left)?), Box::new(pexpr_inner(sides, s, right)?))
        }
        Expr::UnaryOp { op: UnaryOperator::Not, expr } => PExpr::Not(Box::new(pexpr_inner(sides, s, expr)?)),
        Expr::IsNull(x) => PExpr::IsNull(col(sides, x)?.ok_or_else(no)?, false),
        Expr::IsNotNull(x) => PExpr::IsNull(col(sides, x)?.ok_or_else(no)?, true),
        Expr::Like { negated, any: false, expr, pattern, escape_char: None } => match pattern.as_ref() {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(pt) => {
                    let c = col(sides, expr)?.ok_or_else(no)?;
                    let f = &sides[s].schema[sides[s].read[c]];
                    if f.kind == ArrowKind::Utf8 && f.tord.class != crate::read::TClass::Collated {
                        return Err(type_refusal(&f.name, &f.tord, TypeUse::Literal));
                    }
                    let co = Coll::of(&sides[s].schema[sides[s].read[c]]);
                    let pt = if co.ci { String::from_utf8_lossy(&Coll { pad: false, ..co }.fold(pt.as_bytes())).into_owned() } else { pt.clone() };
                    PExpr::Like(c, pt, *negated, co)
                }
                _ => return Err(no()),
            },
            _ => return Err(no()),
        },
        Expr::Between { expr, negated, low, high } => {
            let c = col(sides, expr)?.ok_or_else(no)?;
            let (lo, hi) = (padl(sides, c, lit(low).ok_or_else(no)?, low, false)?, padl(sides, c, lit(high).ok_or_else(no)?, high, false)?);
            let both = PExpr::And(Box::new(PExpr::Cmp(c, BinaryOperator::GtEq, lo)), Box::new(PExpr::Cmp(c, BinaryOperator::LtEq, hi)));
            if *negated {
                PExpr::Not(Box::new(both))
            } else {
                both
            }
        }
        Expr::InList { expr, list, negated } => {
            let c = col(sides, expr)?.ok_or_else(no)?;
            let ls = list.iter().map(lit).collect::<Option<Vec<_>>>().ok_or_else(no)?;
            PExpr::In(c, ls.into_iter().zip(list).map(|(l, x)| padl(sides, c, l, x, true)).collect::<Result<Vec<_>>>()?, *negated)
        }
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } if part_of(left, right).is_some() => {
            let (x, n, k) = part_of(left, right).expect("matched");
            PExpr::Part(col(sides, x)?.ok_or_else(no)?, n, k)
        }
        Expr::BinaryOp { left, op, right }
            if matches!(
                op,
                BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq
            ) =>
        {
            if let (Some(c), Some(l)) = (col(sides, left)?, lit(right)) {
                PExpr::Cmp(c, op.clone(), padl(sides, c, l, right, eqop(op))?)
            } else if let (Some(l), Some(c)) = (lit(left), col(sides, right)?) {
                let flipped = match op {
                    BinaryOperator::Lt => BinaryOperator::Gt,
                    BinaryOperator::LtEq => BinaryOperator::GtEq,
                    BinaryOperator::Gt => BinaryOperator::Lt,
                    BinaryOperator::GtEq => BinaryOperator::LtEq,
                    o => o.clone(),
                };
                PExpr::Cmp(c, flipped, padl(sides, c, l, left, eqop(op))?)
            } else {
                return Err(no());
            }
        }
        _ => return Err(no()),
    })
}

impl PExpr {
    /// The read positions this condition names.
    fn cols(&self, out: &mut Vec<usize>) {
        match self {
            PExpr::And(a, c) | PExpr::Or(a, c) => {
                a.cols(out);
                c.cols(out);
            }
            PExpr::Not(a) => a.cols(out),
            PExpr::Legacy(i, a, _) => {
                if !out.contains(i) {
                    out.push(*i);
                }
                a.cols(out);
            }
            PExpr::IsNull(i, _) | PExpr::Cmp(i, ..) | PExpr::In(i, ..) | PExpr::Like(i, ..) | PExpr::Part(i, ..) => {
                if !out.contains(i) {
                    out.push(*i);
                }
            }
        }
    }

    /// The condition over other read positions (`f` maps each).
    fn remap(&self, f: &dyn Fn(usize) -> usize) -> PExpr {
        match self {
            PExpr::And(a, c) => PExpr::And(Box::new(a.remap(f)), Box::new(c.remap(f))),
            PExpr::Or(a, c) => PExpr::Or(Box::new(a.remap(f)), Box::new(c.remap(f))),
            PExpr::Not(a) => PExpr::Not(Box::new(a.remap(f))),
            PExpr::IsNull(i, n) => PExpr::IsNull(f(*i), *n),
            PExpr::Cmp(i, o, l) => PExpr::Cmp(f(*i), o.clone(), l.clone()),
            PExpr::In(i, ls, n) => PExpr::In(f(*i), ls.clone(), *n),
            PExpr::Like(i, pt, n, c) => PExpr::Like(f(*i), pt.clone(), *n, *c),
            PExpr::Part(i, n, k) => PExpr::Part(f(*i), *n, *k),
            PExpr::Legacy(i, a, m) => PExpr::Legacy(f(*i), Box::new(a.remap(f)), m.clone()),
        }
    }
}

impl VExpr {
    /// The read positions this expression names (its CASE conditions too).
    pub(crate) fn cols(&self, out: &mut Vec<usize>) {
        match self {
            VExpr::Col(i, _) => {
                if !out.contains(i) {
                    out.push(*i);
                }
            }
            VExpr::Neg(x) | VExpr::Cast(x, _) | VExpr::Scaled(x, _) => x.cols(out),
            VExpr::Bin(l, _, r) => {
                l.cols(out);
                r.cols(out);
            }
            VExpr::Case { arms, els, .. } => {
                for (p, x) in arms {
                    p.cols(out);
                    x.cols(out);
                }
                if let Some(x) = els {
                    x.cols(out);
                }
            }
            VExpr::CaseB { arms, els, .. } => {
                for (_, x) in arms {
                    x.cols(out);
                }
                if let Some(x) = els {
                    x.cols(out);
                }
            }
            VExpr::Int(_) | VExpr::Dec(..) | VExpr::Float(_) => {}
        }
    }

    /// The expression over other read positions: position `i` becomes
    /// `at`'s index of it.
    pub(crate) fn remap(&self, at: &[usize]) -> VExpr {
        let f = |i: usize| at.iter().position(|x| *x == i).expect("listed");
        match self {
            VExpr::Col(i, k) => VExpr::Col(f(*i), *k),
            VExpr::Neg(x) => VExpr::Neg(Box::new(x.remap(at))),
            VExpr::Cast(x, t) => VExpr::Cast(Box::new(x.remap(at)), *t),
            VExpr::Scaled(x, sc) => VExpr::Scaled(Box::new(x.remap(at)), *sc),
            VExpr::Bin(l, o, r) => VExpr::Bin(Box::new(l.remap(at)), *o, Box::new(r.remap(at))),
            VExpr::Case { arms, els, tys } => {
                let mut nt = vec![None; at.len()];
                for (n, &o) in at.iter().enumerate() {
                    nt[n] = tys.get(o).copied().flatten();
                }
                VExpr::Case {
                    arms: arms.iter().map(|(p, x)| (p.remap(&f), x.remap(at))).collect(),
                    els: els.as_ref().map(|x| Box::new(x.remap(at))),
                    tys: nt,
                }
            }
            VExpr::CaseB { arms, els, side } => VExpr::CaseB {
                arms: arms.iter().map(|(b, x)| (*b, x.remap(at))).collect(),
                els: els.as_ref().map(|x| Box::new(x.remap(at))),
                side: *side,
            },
            other => other.clone(),
        }
    }
}

/// Each read column's numeric type, for the local predicates.
fn side_tys(side: &Side) -> Vec<Option<Ty>> {
    side.read.iter().map(|&c| kind_ty(side.schema[c].kind)).collect()
}

/// Whether row `r` passes every local conjunct of `side`.
fn local_ok(side: &Side, tys: &[Option<Ty>], b: &ArrowBatch, r: usize) -> bool {
    side.local.iter().all(|p| peval(p, b, r, tys) == Some(true)) && side.semis.iter().all(|s| s.pass(b, r))
}

/// A float as a group, DISTINCT or join key (p20): -0 is 0 and every NaN
/// is one value, as Postgres groups them (MySQL has no NaN).
#[inline]
fn f_key(x: f64) -> f64 {
    if x.is_nan() {
        f64::NAN
    } else if x == 0.0 {
        0.0
    } else {
        x
    }
}

/// Floats in the source's order (p20): NaN above every number, NaN = NaN,
/// -0 = 0 (Postgres; MySQL has no NaN).
fn f_cmp(a: f64, b: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering as O;
    match (a.is_nan(), b.is_nan()) {
        (true, true) => O::Equal,
        (true, false) => O::Greater,
        (false, true) => O::Less,
        _ => a.partial_cmp(&b).unwrap_or(O::Equal),
    }
}

/// MAX of floats: NaN is the greatest (Postgres).
fn f_max(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else {
        a.max(b)
    }
}

/// MIN of floats: NaN only when every value is.
fn f_min(a: f64, b: f64) -> f64 {
    if a.is_nan() {
        b
    } else if b.is_nan() {
        a
    } else {
        a.min(b)
    }
}

/// A decimal text's parts (p20): Postgres' and MySQL's numeric output
/// (`-12.340`, `0`, `NaN`, `Infinity`, `-Infinity`; no exponent).
/// `None` for text that is none of these.
enum DecText<'a> {
    NegInf,
    /// Sign (true: negative), integer digits with no leading zeros, fraction
    /// digits with no trailing zeros. Zero is `(false, "", "")`.
    Fin(bool, &'a [u8], &'a [u8]),
    PosInf,
    NaN,
}

fn dec_parse(t: &[u8]) -> Option<DecText<'_>> {
    let t = t.trim_ascii();
    if t.eq_ignore_ascii_case(b"nan") {
        return Some(DecText::NaN);
    }
    let (neg, rest) = match t.first() {
        Some(b'-') => (true, &t[1..]),
        Some(b'+') => (false, &t[1..]),
        _ => (false, t),
    };
    if rest.eq_ignore_ascii_case(b"infinity") || rest.eq_ignore_ascii_case(b"inf") {
        return Some(if neg { DecText::NegInf } else { DecText::PosInf });
    }
    let (int, frac) = match rest.iter().position(|&c| c == b'.') {
        Some(i) => (&rest[..i], &rest[i + 1..]),
        None => (rest, &rest[rest.len()..]),
    };
    if (int.is_empty() && frac.is_empty()) || !int.iter().chain(frac).all(u8::is_ascii_digit) {
        return None;
    }
    let int = &int[int.iter().position(|&c| c != b'0').unwrap_or(int.len())..];
    let frac = &frac[..frac.iter().rposition(|&c| c != b'0').map_or(0, |i| i + 1)];
    Some(DecText::Fin(neg && !(int.is_empty() && frac.is_empty()), int, frac))
}

/// Two decimal texts compared as numbers (p20): no float, no precision
/// limit; NaN = NaN above +Infinity (Postgres). Text that is not a decimal
/// compares by bytes, after every decimal.
fn dec_cmp_text(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    use std::cmp::Ordering as O;
    let rank = |d: &DecText| match d {
        DecText::NegInf => 0,
        DecText::Fin(true, ..) => 1,
        DecText::Fin(false, i, f) if i.is_empty() && f.is_empty() => 2,
        DecText::Fin(false, ..) => 3,
        DecText::PosInf => 4,
        DecText::NaN => 5,
    };
    match (dec_parse(a), dec_parse(b)) {
        (Some(x), Some(y)) => match rank(&x).cmp(&rank(&y)) {
            O::Equal => match (x, y) {
                (DecText::Fin(neg, ia, fa), DecText::Fin(_, ib, fb)) => {
                    let mag = ia.len().cmp(&ib.len()).then_with(|| ia.cmp(ib)).then_with(|| fa.cmp(fb));
                    if neg { mag.reverse() } else { mag }
                }
                _ => O::Equal,
            },
            o => o,
        },
        (Some(_), None) => O::Less,
        (None, Some(_)) => O::Greater,
        (None, None) => a.cmp(b),
    }
}

/// A decimal text's one spelling per value (p20): what a GROUP BY, DISTINCT
/// or COUNT(DISTINCT) key holds, so `1.0` and `1.00` are one group.
fn dec_norm(t: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    use std::borrow::Cow;
    match dec_parse(t) {
        Some(DecText::NaN) => Cow::Borrowed(b"NaN"),
        Some(DecText::PosInf) => Cow::Borrowed(b"Infinity"),
        Some(DecText::NegInf) => Cow::Borrowed(b"-Infinity"),
        Some(DecText::Fin(neg, i, f)) => {
            let mut v = Vec::with_capacity(i.len() + f.len() + 3);
            if neg {
                v.push(b'-');
            }
            if i.is_empty() {
                v.push(b'0');
            } else {
                v.extend_from_slice(i);
            }
            if !f.is_empty() {
                v.push(b'.');
                v.extend_from_slice(f);
            }
            Cow::Owned(v)
        }
        None => Cow::Borrowed(t),
    }
}

/// Append group column `c`'s row `r` to the group-key encoding `kb`.
fn encode_group(c: &FinishedCol, r: usize, kb: &mut Vec<u8>) {
    let put = |kb: &mut Vec<u8>, tag: u8, bytes: &[u8]| {
        kb.push(tag);
        kb.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        kb.extend_from_slice(bytes);
    };
    match c {
        FinishedCol::I16 { validity, data } if valid(validity, r) => put(kb, 1, &i64::from(data[r]).to_le_bytes()),
        FinishedCol::I32 { validity, data } if valid(validity, r) => put(kb, 1, &i64::from(data[r]).to_le_bytes()),
        FinishedCol::I64 { validity, data } if valid(validity, r) => put(kb, 1, &data[r].to_le_bytes()),
        FinishedCol::F32 { validity, data } if valid(validity, r) => put(kb, 2, &f_key(f64::from(data[r])).to_le_bytes()),
        FinishedCol::F64 { validity, data } if valid(validity, r) => put(kb, 2, &f_key(data[r]).to_le_bytes()),
        FinishedCol::Dec128 { validity, data } if valid(validity, r) => put(kb, 3, &data[r].to_le_bytes()),
        FinishedCol::Bool { validity, data } if valid(validity, r) => {
            put(kb, 4, &[u8::from(data[r / 8] & (1 << (r % 8)) != 0)])
        }
        FinishedCol::Utf8 { validity, offsets, data } | FinishedCol::Bin { validity, offsets, data }
            if valid(validity, r) =>
        {
            put(kb, 5, &data[offsets[r] as usize..offsets[r + 1] as usize])
        }
        _ => kb.push(0),
    }
}

/// Group keys end to end in one buffer: a key costs its bytes and a 4-byte
/// offset, not a box of its own (a pointer, a length and the allocator's
/// rounding and header: ~30 bytes more per group at 2M+ groups).
#[derive(Default, Clone)]
struct KeyArena {
    data: Vec<u8>,
    /// End of each key in `data`.
    ends: Vec<u32>,
}

impl KeyArena {
    #[inline]
    fn len(&self) -> usize {
        self.ends.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    fn push(&mut self, k: &[u8]) -> Result<()> {
        self.data.extend_from_slice(k);
        self.ends.push(u32::try_from(self.data.len()).map_err(|_| bad("group keys past 4 GiB"))?);
        Ok(())
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> + '_ {
        (0..self.len()).map(move |i| &self[i])
    }
}

impl std::ops::Index<usize> for KeyArena {
    type Output = [u8];
    #[inline]
    fn index(&self, i: usize) -> &[u8] {
        let a = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.data[a..self.ends[i] as usize]
    }
}

impl<'a> IntoIterator for &'a KeyArena {
    type Item = &'a [u8];
    type IntoIter = Box<dyn Iterator<Item = &'a [u8]> + 'a>;
    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

/// Group ids by encoded group key, and each group's first row's key bytes.
/// The index holds group ids, not keys: each key is held once, in `keys`
/// (a map from key to id held it twice, and TPC-H Q3's 1.5M groups took
/// four passes for it).
#[derive(Default, Clone)]
struct Groups {
    ids: hashbrown::HashTable<u32>,
    hasher: foldhash::fast::RandomState,
    keys: KeyArena,
    /// What the keys hold, priced: each key's bytes, its box (pointer and
    /// allocator rounding), its list slot and index entry with their slack.
    bytes: u64,
}

/// Up to this many groups, a row's group is found by comparing its key
/// bytes with each group's: a few memcmp of short keys beat hashing every
/// row (profiled at 8% of a 7.3M-row build with 5 groups).
const GROUPS_LINEAR: usize = 16;

impl Groups {
    /// Room for `n` groups of about `key` bytes each, reserved up front (a
    /// streaming top-N, round P p16): reserved, not touched, so a LIMIT the
    /// rows never reach costs address space, not resident memory, except the
    /// index's control bytes (one a slot).
    fn with_capacity(n: usize, key: usize) -> Groups {
        Groups {
            ids: hashbrown::HashTable::with_capacity(n),
            hasher: Default::default(),
            keys: KeyArena { data: Vec::with_capacity(n.saturating_mul(key)), ends: Vec::with_capacity(n) },
            bytes: 0,
        }
    }

    /// Room for `n` groups in all (p18: one growth past a row estimate).
    fn reserve_to(&mut self, n: usize, key: usize) {
        use std::hash::BuildHasher as _;
        let Groups { ids, hasher, keys, .. } = self;
        let add = n.saturating_sub(keys.len());
        ids.reserve(add, |&x| hasher.hash_one(&keys[x as usize]));
        keys.ends.reserve(add);
        keys.data.reserve(n.saturating_mul(key).saturating_sub(keys.data.len()));
    }

    /// Empty, keeping every allocation (a top-N cut refills it).
    fn clear(&mut self) {
        self.ids.clear();
        self.keys.data.clear();
        self.keys.ends.clear();
        self.bytes = 0;
    }

    #[inline]
    fn id(&mut self, kb: &[u8]) -> Result<u32> {
        use std::hash::BuildHasher as _;
        let Groups { ids, hasher, keys, bytes } = self;
        if keys.len() <= GROUPS_LINEAR {
            if let Some(i) = keys.iter().position(|k| k == kb) {
                return Ok(i as u32);
            }
        }
        let h = hasher.hash_one(kb);
        if keys.len() > GROUPS_LINEAR {
            if let Some(&g) = ids.find(h, |&g| keys[g as usize] == *kb) {
                return Ok(g);
            }
        }
        let g = u32::try_from(keys.len()).map_err(|_| bad("more than 4 billion groups"))?;
        *bytes += kb.len() as u64 + 24;
        keys.push(kb)?;
        ids.insert_unique(h, g, |&x| hasher.hash_one(&keys[x as usize]));
        Ok(g)
    }
}

/// key → group id, built from the GROUP BY side.
enum KeyMap {
    /// Packed 4-bit direct-address over [lo, lo + len): 2 keys/byte, `0x0F` = empty (up to 15 groups).
    Direct4(i64, usize, Arc<Vec<u8>>),
    /// Direct-address over [lo, lo + len): `NONE` = no row at that key.
    Direct8(i64, Arc<Vec<u8>>),
    Direct16(i64, Arc<Vec<u16>>),
    Direct32(i64, Vec<u32>),
    Hash(HashMap<i64, u32, foldhash::fast::RandomState>),
}

impl KeyMap {
    #[inline]
    fn get(&self, k: i64) -> Option<u32> {
        match self {
            KeyMap::Direct4(lo, len, a) => {
                let i = usize::try_from(k.checked_sub(*lo)?).ok()?;
                if i >= *len {
                    return None;
                }
                let g = (a[i >> 1] >> ((i & 1) << 2)) & 0x0F;
                (g != 0x0F).then_some(u32::from(g))
            }
            KeyMap::Direct8(lo, a) => k.checked_sub(*lo).and_then(|i| a.get(usize::try_from(i).ok()?)).and_then(|&g| (g != u8::MAX).then_some(u32::from(g))),
            KeyMap::Direct16(lo, a) => k.checked_sub(*lo).and_then(|i| a.get(usize::try_from(i).ok()?)).and_then(|&g| (g != u16::MAX).then_some(u32::from(g))),
            KeyMap::Direct32(lo, a) => k.checked_sub(*lo).and_then(|i| a.get(usize::try_from(i).ok()?)).and_then(|&g| (g != u32::MAX).then_some(g)),
            KeyMap::Hash(m) => m.get(&k).copied(),
        }
    }

    /// Keys held (a count; the direct arrays are scanned).
    fn keys(&self) -> usize {
        match self {
            KeyMap::Direct4(_, len, a) => {
                let mut cnt = 0usize;
                let full_bytes = *len >> 1;
                for &b in &a[..full_bytes] {
                    if b != 0xFF {
                        if (b & 0x0F) != 0x0F {
                            cnt += 1;
                        }
                        if (b >> 4) != 0x0F {
                            cnt += 1;
                        }
                    }
                }
                if (*len & 1) != 0 && (a[full_bytes] & 0x0F) != 0x0F {
                    cnt += 1;
                }
                cnt
            }
            KeyMap::Direct8(_, a) => a.iter().filter(|&&g| g != u8::MAX).count(),
            KeyMap::Direct16(_, a) => a.iter().filter(|&&g| g != u16::MAX).count(),
            KeyMap::Direct32(_, a) => a.iter().filter(|&&g| g != u32::MAX).count(),
            KeyMap::Hash(m) => m.len(),
        }
    }

    fn for_each_key(&self, mut f: impl FnMut(i64)) {
        match self {
            KeyMap::Direct4(lo, len, a) => {
                let full_bytes = *len >> 1;
                for (bi, &b) in a[..full_bytes].iter().enumerate() {
                    if b != 0xFF {
                        let base_i = (bi << 1) as i64;
                        if (b & 0x0F) != 0x0F {
                            f(*lo + base_i);
                        }
                        if (b >> 4) != 0x0F {
                            f(*lo + base_i + 1);
                        }
                    }
                }
                if (*len & 1) != 0 && (a[full_bytes] & 0x0F) != 0x0F {
                    f(*lo + (full_bytes << 1) as i64);
                }
            }
            KeyMap::Direct8(lo, a) => a.iter().enumerate().filter(|x| *x.1 != u8::MAX).for_each(|(i, _)| f(lo + i as i64)),
            KeyMap::Direct16(lo, a) => a.iter().enumerate().filter(|x| *x.1 != u16::MAX).for_each(|(i, _)| f(lo + i as i64)),
            KeyMap::Direct32(lo, a) => a.iter().enumerate().filter(|x| *x.1 != u32::MAX).for_each(|(i, _)| f(lo + i as i64)),
            KeyMap::Hash(m) => m.keys().for_each(|&k| f(k)),
        }
    }

    fn key_bounds(&self) -> Option<(i64, i64)> {
        match self {
            KeyMap::Direct4(lo, len, a) => {
                if *len == 0 {
                    return None;
                }
                let mut first = None;
                for (bi, &b) in a.iter().enumerate() {
                    if b != 0xFF {
                        let i0 = bi << 1;
                        if i0 < *len && (b & 0x0F) != 0x0F {
                            first = Some(i0);
                            break;
                        }
                        if i0 + 1 < *len && (b >> 4) != 0x0F {
                            first = Some(i0 + 1);
                            break;
                        }
                    }
                }
                let first = first?;
                let mut last = first;
                for (bi, &b) in a.iter().enumerate().rev() {
                    if b != 0xFF {
                        let i0 = bi << 1;
                        if i0 + 1 < *len && (b >> 4) != 0x0F {
                            last = i0 + 1;
                            break;
                        }
                        if i0 < *len && (b & 0x0F) != 0x0F {
                            last = i0;
                            break;
                        }
                    }
                }
                Some((*lo + first as i64, *lo + last as i64))
            }
            KeyMap::Direct8(lo, a) => {
                let first = a.iter().position(|&g| g != u8::MAX)?;
                let last = a.iter().rposition(|&g| g != u8::MAX)?;
                Some((*lo + first as i64, *lo + last as i64))
            }
            KeyMap::Direct16(lo, a) => {
                let first = a.iter().position(|&g| g != u16::MAX)?;
                let last = a.iter().rposition(|&g| g != u16::MAX)?;
                Some((*lo + first as i64, *lo + last as i64))
            }
            KeyMap::Direct32(lo, a) => {
                let first = a.iter().position(|&g| g != u32::MAX)?;
                let last = a.iter().rposition(|&g| g != u32::MAX)?;
                Some((*lo + first as i64, *lo + last as i64))
            }
            KeyMap::Hash(m) => {
                let mut it = m.keys();
                let first = *it.next()?;
                let (mut lo, mut hi) = (first, first);
                for &k in it {
                    lo = lo.min(k);
                    hi = hi.max(k);
                }
                Some((lo, hi))
            }
        }
    }

    fn bytes(&self) -> u64 {
        match self {
            KeyMap::Direct4(_, _, a) => a.len() as u64,
            KeyMap::Direct8(_, a) => a.len() as u64,
            KeyMap::Direct16(_, a) => 2 * a.len() as u64,
            KeyMap::Direct32(_, a) => 4 * a.len() as u64,
            KeyMap::Hash(m) => 24 * m.capacity() as u64,
        }
    }
}

// The largest direct-address array the build may allocate:
// `ledger::direct_max()` (a quarter of the limit, 64 MiB at 256 MiB).

/// Backends a Postgres key range without an index is asked of at once.
const KEY_RANGE_PARTS: usize = 8;

/// One page range of a Postgres table and the key range it holds: what the
/// partitioned MIN/MAX found, and the span an early probe scans.
#[derive(Clone, Debug)]
struct Part {
    pages: (i64, Option<i64>),
    keys: Option<(i64, i64)>,
}

/// The page range a key range's rows lie in, from the per-part key ranges
/// the server gave (a table stored in key order: TPC-H's lineitem), as a
/// `ctid` condition; `None` when every part holds some (no narrowing). A
/// pass over [lo, hi] then scans its pages, not the whole table — a scan
/// bound, not another table's data sent to the server.
fn ctid_span(parts: &[Part], lo: i64, hi: i64) -> Option<String> {
    // (APITAP_SQL_NARROW=0: off, for measuring against the whole-table scan.)
    if parts.is_empty() || std::env::var("APITAP_SQL_NARROW").is_ok_and(|v| v == "0") {
        return None;
    }
    // The parts whose keys meet [lo, hi]. The open-ended last part was taken
    // always (rows appended since its range was asked land there), which
    // dropped the upper page bound and had every pass of TPC-H Q3 scan to
    // the table's end. A row appended between the passes is the passes'
    // snapshot question (one snapshot for every pass, on the production
    // list), not this one's.
    let hit: Vec<&Part> = parts.iter().filter(|x| x.keys.is_some_and(|(a, b)| a <= hi && b >= lo)).collect();
    if hit.len() == parts.len() {
        return None;
    }
    let Some(start) = hit.iter().map(|x| x.pages.0).min() else {
        return Some("false".into());
    };
    let end = if hit.iter().any(|x| x.pages.1.is_none()) { None } else { hit.iter().filter_map(|x| x.pages.1).max() };
    Some(format!("ctid >= '({start},0)'::tid{}", end.map(|e| format!(" AND ctid < '({e},0)'::tid")).unwrap_or_default()))
}

/// The widest key range the runtime key filter covers (a 16 MiB bitmap;
/// `get_bit` takes an int4 bit index).
const KEY_FILTER_MAX_KEYS: u64 = 128 << 20;

// What a probe holds past its read pipes and the build structure: the
// batches the fold has in hand and the ones queued to it, and the host
// process (an interpreter, its runtime). The read price per pipe was swept
// on reads alone; a probe priced on it filled a 256 MB cage to the last
// pipe and an unfiltered 60M x 70M probe (TPC-H lineitem x orders, five
// aggregates) was OOM-killed at 8 pipes beside a 57 MiB key map:
// `ledger::probe_headroom()` (a quarter of the limit, at least 64 MiB).

/// Fill the structure for UNIQUE keys; `None` if a key repeats.
fn key_map_unique(pairs: &[(i64, u32)], groups: usize) -> Option<KeyMap> {
    let (Some(lo), Some(hi)) = (pairs.iter().map(|p| p.0).min(), pairs.iter().map(|p| p.0).max()) else {
        return Some(KeyMap::Hash(HashMap::default()));
    };
    let span = u64::try_from(hi as i128 - lo as i128 + 1).unwrap_or(u64::MAX);
    let width: u64 = if groups < 255 {
        1
    } else if groups < 65535 {
        2
    } else {
        4
    };
    // Direct-address only where it is the smaller structure (the price
    // `build_cost` gives a hash entry): a sparse range is a hash map (TPC-H
    // Q3's 366K orders over 15M keys measured 57 MiB as a direct array).
    let direct = span.saturating_mul(width);
    if direct <= ledger::direct_max() && direct <= 24 * pairs.len() as u64 {
        let span = span as usize;
        macro_rules! fill {
            ($t:ty, $v:ident) => {{
                let mut a = vec![<$t>::MAX; span];
                for &(k, g) in pairs {
                    let slot = &mut a[(k - lo) as usize];
                    if *slot != <$t>::MAX {
                        return None;
                    }
                    *slot = g as $t;
                }
                KeyMap::$v(lo, a)
            }};
        }
        return Some(match width {
            1 => {
                let mut a = vec![u8::MAX; span];
                for &(k, g) in pairs {
                    let slot = &mut a[(k - lo) as usize];
                    if *slot != u8::MAX { return None; }
                    *slot = g as u8;
                }
                KeyMap::Direct8(lo, Arc::new(a))
            }
            2 => {
                let mut a = vec![u16::MAX; span];
                for &(k, g) in pairs {
                    let slot = &mut a[(k - lo) as usize];
                    if *slot != u16::MAX { return None; }
                    *slot = g as u16;
                }
                KeyMap::Direct16(lo, Arc::new(a))
            }
            _ => fill!(u32, Direct32),
        });
    }
    let mut m: HashMap<i64, u32, foldhash::fast::RandomState> =
        HashMap::with_capacity_and_hasher(pairs.len(), Default::default());
    for &(k, g) in pairs {
        if m.insert(k, g).is_some() {
            return None;
        }
    }
    Some(KeyMap::Hash(m))
}

/// The build side's key → group(s). A unique key maps straight to its group;
/// when keys repeat (issues × labels, orders × items) each key maps to a slot
/// whose groups sit in `multi` (CSR: offsets, group ids), and a probe row
/// counts once per match, as an SQL join does.
struct BuildMap {
    map: KeyMap,
    multi: Option<(Vec<u32>, Vec<u32>)>,
    nkeys: Option<usize>,
}

enum Look<'a> {
    Miss,
    One(u32),
    Many(&'a [u32]),
}

impl BuildMap {
    #[inline]
    fn keys(&self) -> usize {
        self.nkeys.unwrap_or_else(|| self.map.keys())
    }

    fn for_each_key(&self, f: impl FnMut(i64)) {
        self.map.for_each_key(f)
    }

    fn key_bounds(&self) -> Option<(i64, i64)> {
        self.map.key_bounds()
    }

    #[inline]
    fn look(&self, k: i64) -> Look<'_> {
        match (self.map.get(k), &self.multi) {
            (None, _) => Look::Miss,
            (Some(g), None) => Look::One(g),
            (Some(slot), Some((offs, gids))) => {
                let s = slot as usize;
                Look::Many(&gids[offs[s] as usize..offs[s + 1] as usize])
            }
        }
    }

    fn bytes(&self) -> u64 {
        self.map.bytes() + self.multi.as_ref().map_or(0, |(o, g)| 4 * (o.len() + g.len()) as u64)
    }

    fn label(&self) -> String {
        let base = match &self.map {
            KeyMap::Direct4(..) => "direct u4",
            KeyMap::Direct8(..) => "direct u8",
            KeyMap::Direct16(..) => "direct u16",
            KeyMap::Direct32(..) => "direct u32",
            KeyMap::Hash(_) => "hash",
        };
        match &self.multi {
            None => base.to_string(),
            Some((o, g)) => format!("{base}, {} keys repeat into {} rows", o.len() - 1, g.len()),
        }
    }
}

/// Pick and fill the build structure from the (key, group) pairs.
fn build_map(pairs: &mut [(i64, u32)], groups: usize) -> BuildMap {
    if let Some(map) = key_map_unique(pairs, groups) {
        return BuildMap { map, multi: None, nkeys: Some(pairs.len()) };
    }
    pairs.sort_by_key(|p| p.0);
    let mut slots: Vec<(i64, u32)> = Vec::new();
    let mut offs: Vec<u32> = vec![0];
    let mut gids: Vec<u32> = Vec::with_capacity(pairs.len());
    let mut i = 0;
    while i < pairs.len() {
        let k = pairs[i].0;
        slots.push((k, slots.len() as u32));
        while i < pairs.len() && pairs[i].0 == k {
            gids.push(pairs[i].1);
            i += 1;
        }
        offs.push(gids.len() as u32);
    }
    let map = key_map_unique(&slots, slots.len()).expect("one slot per key");
    BuildMap { map, multi: Some((offs, gids)), nkeys: Some(slots.len()) }
}

/// One aggregate's running state for one group.
#[derive(Clone)]
enum Acc {
    None,
    I(i64),
    D(i128),
    F(f64),
    Avg(f64, u64),
    /// Exact integer/decimal running sum + count for `AVG`, dividing once at
    /// finalize (`avgd_f64`) instead of per-row `i128 -> f64` division.
    AvgD(i128, u64),
    N(u64),
    /// MIN/MAX of text under a byte collation (`Agg::txt`).
    T(Txt),
}

// A text accumulator keeps `Acc` at the size of the i128 one: the number
// paths hold millions of them.
const _: () = assert!(std::mem::size_of::<Acc>() <= 32);

/// A text accumulator's value, priced while it lives in the statement's
/// text ledger ([`TEXT_BYTES`]), which the group budget counts
/// ([`groups_bytes`]): a group's MIN of a 1 MB value is 1 MB of groups.
struct Txt {
    v: Box<[u8]>,
    led: Option<Arc<std::sync::atomic::AtomicU64>>,
}

tokio::task_local! {
    /// The text accumulators' bytes under one plan's execution ([`execute`]).
    static TEXT_BYTES: Arc<std::sync::atomic::AtomicU64>;
}

/// What a text value costs held: its bytes at the allocator's 16-byte
/// rounding, plus the allocation's header.
fn txt_cost(n: usize) -> u64 {
    n.next_multiple_of(16) as u64 + 16
}

/// The text accumulators' bytes held now in this statement (0 outside one).
fn text_bytes() -> u64 {
    TEXT_BYTES.try_with(|l| l.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0)
}

impl Txt {
    fn new(v: &[u8]) -> Txt {
        let led = TEXT_BYTES.try_with(Arc::clone).ok();
        if let Some(l) = &led {
            l.fetch_add(txt_cost(v.len()), std::sync::atomic::Ordering::Relaxed);
        }
        Txt { v: v.into(), led }
    }

    fn set(&mut self, v: &[u8]) {
        if let Some(l) = &self.led {
            l.fetch_add(txt_cost(v.len()), std::sync::atomic::Ordering::Relaxed);
            l.fetch_sub(txt_cost(self.v.len()), std::sync::atomic::Ordering::Relaxed);
        }
        self.v = v.into();
    }
}

impl Clone for Txt {
    fn clone(&self) -> Txt {
        if let Some(l) = &self.led {
            l.fetch_add(txt_cost(self.v.len()), std::sync::atomic::Ordering::Relaxed);
        }
        Txt { v: self.v.clone(), led: self.led.clone() }
    }
}

impl Drop for Txt {
    fn drop(&mut self) {
        if let Some(l) = &self.led {
            l.fetch_sub(txt_cost(self.v.len()), std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// How trailing spaces count when a text column's values are ordered
/// (round P p10, QA: `bpchar` and MySQL PAD SPACE differ below a space).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
enum Pad {
    /// They count: bytes as they are.
    #[default]
    No,
    /// MySQL PAD SPACE (`CHAR`, every collation but the NO PAD ones): the
    /// shorter value compares as if padded with spaces, so `'a\t' < 'a'`.
    Space,
    /// Postgres `bpchar`: trailing spaces are dropped, then bytes compare,
    /// so `'' < '\t'` and `'a' < 'a\t'`.
    Strip,
    /// Decimal text (an unconstrained Postgres numeric, a MySQL DECIMAL past
    /// 38 digits): compared as the number it spells ([`dec_cmp_text`]).
    Dec,
}

impl Pad {
    /// A column's rule: padded text on MySQL (its fields sort NULLs low)
    /// pads, on Postgres strips.
    fn of(f: &ArrowField) -> Pad {
        if f.tord.class == crate::read::TClass::Decimal {
            return Pad::Dec;
        }
        match (f.padded, f.nulls_low) {
            (false, _) => Pad::No,
            (true, true) => Pad::Space,
            (true, false) => Pad::Strip,
        }
    }
}

/// Trailing spaces (not tabs, not newlines) off: the value padded text is
/// equal by under either rule.
fn strip_spaces(t: &[u8]) -> &[u8] {
    let n = t.iter().rposition(|&c| c != b' ').map_or(0, |i| i + 1);
    &t[..n]
}

/// Two text values in their column's byte order under its [`Pad`] rule.
fn txt_cmp(a: &[u8], b: &[u8], pad: Pad) -> std::cmp::Ordering {
    use std::cmp::Ordering as O;
    match pad {
        Pad::No => return a.cmp(b),
        Pad::Strip => return strip_spaces(a).cmp(strip_spaces(b)),
        Pad::Dec => return dec_cmp_text(a, b),
        Pad::Space => {}
    }
    let n = a.len().min(b.len());
    match a[..n].cmp(&b[..n]) {
        O::Equal => {}
        o => return o,
    }
    // The longer one's rest against spaces: its first byte that is not a
    // space decides (below a space: the longer is lower).
    let (rest, flip) = if a.len() > n { (&a[n..], false) } else { (&b[n..], true) };
    let o = rest.iter().find(|&&c| c != b' ').map_or(O::Equal, |&c| c.cmp(&b' '));
    if flip { o.reverse() } else { o }
}

/// Fold one text value into a MIN/MAX of text (`v` None: a NULL, skipped).
/// Ties under the collation keep the value met first.
#[inline]
fn fold_text(a: &mut Acc, f: AggFn, pad: Pad, v: Option<&[u8]>) -> Result<()> {
    let Some(v) = v else { return Ok(()) };
    match a {
        Acc::None => *a = Acc::T(Txt::new(v)),
        Acc::T(t) => {
            let o = txt_cmp(v, &t.v, pad);
            if (f == AggFn::Min && o == std::cmp::Ordering::Less) || (f == AggFn::Max && o == std::cmp::Ordering::Greater) {
                t.set(v);
            }
        }
        _ => return Err(bad("aggregate type invariant (text)")),
    }
    Ok(())
}

/// Aggregate `a`'s text argument at row `r` (a column, `Agg::txt`).
#[inline]
fn text_at<'b>(a: &Agg, b: &'b ArrowBatch, r: usize) -> Result<Option<&'b [u8]>> {
    match &a.arg {
        Some(VExpr::Col(i, _)) => Ok(cell_text(&b.cols[*i], r)),
        _ => Err(bad("a text MIN/MAX without its column")),
    }
}

/// Two accumulators of one aggregate as one (groups merged).
fn merge_acc(a: &mut Acc, b: Acc, ag: &Agg) -> Result<()> {
    let f = ag.f;
    if let (Acc::T(x), Acc::T(y)) = (&mut *a, &b) {
        let o = txt_cmp(&y.v, &x.v, ag.txt.unwrap_or_default());
        if (f == AggFn::Min && o == std::cmp::Ordering::Less) || (f == AggFn::Max && o == std::cmp::Ordering::Greater) {
            *a = b;
        }
        return Ok(());
    }
    *a = match (std::mem::replace(a, Acc::None), b) {
        (x, Acc::None) => x,
        (Acc::None, y) => y,
        (Acc::N(x), Acc::N(y)) => Acc::N(x + y),
        (Acc::Avg(s, n), Acc::Avg(t, m)) => Acc::Avg(s + t, n + m),
        (Acc::AvgD(s, n), Acc::AvgD(t, m)) => match s.checked_add(t) {
            Some(ns) => Acc::AvgD(ns, n + m),
            None => {
                let p10 = pow10f(scale(ag.ty.unwrap_or(Ty::Int)));
                Acc::Avg(s as f64 / p10 + t as f64 / p10, n + m)
            }
        },
        (Acc::AvgD(s, n), Acc::Avg(t, m)) | (Acc::Avg(t, m), Acc::AvgD(s, n)) => {
            let p10 = pow10f(scale(ag.ty.unwrap_or(Ty::Int)));
            Acc::Avg(s as f64 / p10 + t, n + m)
        }
        (Acc::I(x), Acc::I(y)) => Acc::I(match f {
            AggFn::Sum => x.checked_add(y).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
            AggFn::Min => x.min(y),
            _ => x.max(y),
        }),
        (Acc::D(x), Acc::D(y)) => Acc::D(match f {
            AggFn::Sum => x.checked_add(y).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
            AggFn::Min => x.min(y),
            _ => x.max(y),
        }),
        (Acc::F(x), Acc::F(y)) => Acc::F(match f {
            AggFn::Sum => x + y,
            AggFn::Min => f_min(x, y),
            _ => f_max(x, y),
        }),
        _ => return Err(bad("two accumulators of one aggregate of different kinds")),
    };
    Ok(())
}

/// The matched groups re-keyed to the fields `keep(i, n)` holds (field `i`
/// of `n`), the accumulators of groups that become one merged.
fn merge_fields(groups: Groups, mut accs: Vec<Acc>, hit: Vec<bool>, aggs: &[Agg], keep: &dyn Fn(usize, usize) -> bool) -> Result<(Groups, Vec<Acc>, Vec<bool>)> {
    let na = aggs.len();
    let mut ng = Groups::default();
    let mut nacc: Vec<Acc> = Vec::new();
    let mut nhit: Vec<bool> = Vec::new();
    let mut kb = Vec::new();
    for (g, k) in groups.keys.iter().enumerate() {
        if !hit.get(g).copied().unwrap_or(false) {
            continue;
        }
        kb.clear();
        let f = group_fields(k);
        let n = f.len();
        for (i, (t, v)) in f.into_iter().enumerate() {
            if keep(i, n) {
                kb.push(t);
                if t != 0 {
                    kb.extend_from_slice(&(v.len() as u32).to_le_bytes());
                    kb.extend_from_slice(v);
                }
            }
        }
        let to = ng.id(&kb)? as usize;
        if nacc.len() < (to + 1) * na {
            nacc.resize((to + 1) * na, Acc::None);
            nhit.resize(to + 1, false);
        }
        nhit[to] = true;
        for (i, a) in aggs.iter().enumerate() {
            merge_acc(&mut nacc[to * na + i], std::mem::replace(&mut accs[g * na + i], Acc::None), a)?;
        }
    }
    Ok((ng, nacc, nhit))
}

/// The build groups with the probe's GROUP BY fields: each combined group
/// (`cg`, keyed by build group id then probe fields) as the build key then
/// those fields, in the combined ids' order (the accumulators' indices).
fn combine(groups: &Groups, cg: Groups) -> Result<Groups> {
    let mut out = Groups::default();
    for k in &cg.keys {
        let g = u32::from_le_bytes(k[..4].try_into().map_err(|_| bad("a combined group key"))?) as usize;
        let mut key = groups.keys[g].to_vec();
        key.extend_from_slice(&k[4..]);
        out.id(&key)?;
    }
    Ok(out)
}

/// The groups without the fields only the passes needed: a star plan's
/// check values, the CASE flags (the probe's GROUP BY fields after them stay).
fn strip(p: &Plan, g: Groups, a: Vec<Acc>, h: Vec<bool>) -> Result<(Groups, Vec<Acc>, Vec<bool>)> {
    let nflags = usize::from(!p.sides[p.group_side].flags.is_empty());
    match &p.star {
        Some(st) if nflags > 0 || st.hidden.iter().any(|&x| x) => {
            let nb = st.hidden.len();
            merge_fields(g, a, h, &p.aggs, &|i, _| (i < nb && !st.hidden[i]) || i >= nb + nflags)
        }
        None if nflags > 0 => merge_fields(g, a, h, &p.aggs, &|i, n| i + 1 < n),
        _ => Ok((g, a, h)),
    }
}

/// Groups whose GROUP BY text is equal under its column's collation, as
/// one: a MySQL `_ci` column's 'Brazil' and 'BRAZIL' are one group there, and
/// the answer shows the first value the group met (MySQL shows one of them).
/// Groups are few next to rows, so the fold runs here, not per row.
fn collate(p: &Plan, g: Groups, a: Vec<Acc>, h: Vec<bool>) -> Result<(Groups, Vec<Acc>, Vec<bool>)> {
    let keep = p.keys.is_some().then_some(h.as_slice());
    Ok(collated(p, &g, &a, keep)?.unwrap_or((g, a, h)))
}

/// [`collate`] over borrowed groups (`keep`: the groups that are rows;
/// `None`: all); `None` when no GROUP BY column folds.
fn collated(p: &Plan, g: &Groups, a: &[Acc], keep: Option<&[bool]>) -> Result<Option<(Groups, Vec<Acc>, Vec<bool>)>> {
    // A plain SELECT staged as GROUP BY every output (`stage`): its rows are
    // rows, not groups, and 'a' and 'A' are both returned.
    if GROUPS_EXACT.try_with(|_| ()).is_ok() {
        return Ok(None);
    }
    let folds: Vec<(usize, Coll)> = p
        .gcoll
        .iter()
        .enumerate()
        .filter(|(_, c)| !c.plain())
        .filter_map(|(gi, &c)| Some((match &p.star { Some(st) => st.gpos_rt[gi]?, None => gi }, c)))
        .collect();
    if folds.is_empty() {
        return Ok(None);
    }
    let na = p.aggs.len();
    let mut rep: HashMap<(usize, Vec<u8>), Vec<u8>> = HashMap::new();
    let (mut ng, mut nacc, mut nhit) = (Groups::default(), Vec::<Acc>::new(), Vec::<bool>::new());
    let mut kb = Vec::new();
    for (gi, k) in g.keys.iter().enumerate() {
        if keep.is_some_and(|h| !h.get(gi).copied().unwrap_or(false)) {
            continue;
        }
        kb.clear();
        for (i, (t, v)) in group_fields(k).into_iter().enumerate() {
            kb.push(t);
            if t == 0 {
                continue;
            }
            let v: Vec<u8> = match folds.iter().find(|x| x.0 == i) {
                Some(&(_, c)) if t == 5 && c.legacy && !v.is_ascii() => {
                    return Err(bad(format!(
                        "GROUP BY or DISTINCT on a MySQL column under a collation from before 0900 (general_ci, unicode_ci, \
                         latin1_swedish_ci, …) met the value {}, which is not ASCII: apitap folds only ASCII exactly under \
                         those collations' weights. Group it under utf8mb4_0900_ai_ci or utf8mb4_bin in the source (a view with \
                         CONVERT(col USING utf8mb4) COLLATE utf8mb4_0900_ai_ci), or group by a column that is not text",
                        order::shown(v)
                    )))
                }
                Some(&(_, c)) if t == 5 => rep.entry((i, c.fold(v).into_owned())).or_insert_with(|| v.to_vec()).clone(),
                _ => v.to_vec(),
            };
            kb.extend_from_slice(&(v.len() as u32).to_le_bytes());
            kb.extend_from_slice(&v);
        }
        let to = ng.id(&kb)? as usize;
        if nacc.len() < (to + 1) * na {
            nacc.resize((to + 1) * na, Acc::None);
            nhit.resize(to + 1, false);
        }
        nhit[to] = true;
        for (i, ag) in p.aggs.iter().enumerate() {
            merge_acc(&mut nacc[to * na + i], a[gi * na + i].clone(), ag)?;
        }
    }
    Ok(Some((ng, nacc, nhit)))
}

fn fold(a: &mut Acc, f: AggFn, ty: Option<Ty>, v: Num) -> Result<()> {
    if f == AggFn::CountStar {
        if let Acc::N(n) = a {
            *n += 1;
        } else {
            *a = Acc::N(1);
        }
        return Ok(());
    }
    if matches!(v, Num::Null) {
        if matches!(a, Acc::None) && f == AggFn::Count {
            *a = Acc::N(0);
        }
        return Ok(());
    }
    match f {
        AggFn::Count => {
            *a = Acc::N(if let Acc::N(n) = a { *n + 1 } else { 1 });
        }
        AggFn::Avg => match (v, &mut *a) {
            (Num::Int(x), Acc::AvgD(s, n)) => {
                if let Some(ns) = s.checked_add(i128::from(x)) {
                    *s = ns;
                    *n += 1;
                } else {
                    let cur = *s as f64 / pow10f(scale(ty.unwrap_or(Ty::Int)));
                    *a = Acc::Avg(cur + x as f64, *n + 1);
                }
            }
            (Num::Dec(x), Acc::AvgD(s, n)) => {
                if let Some(ns) = s.checked_add(x) {
                    *s = ns;
                    *n += 1;
                } else {
                    let p10 = pow10f(scale(ty.unwrap_or(Ty::Int)));
                    *a = Acc::Avg(*s as f64 / p10 + x as f64 / p10, *n + 1);
                }
            }
            (Num::Int(x), Acc::None) => *a = Acc::AvgD(i128::from(x), 1),
            (Num::Dec(x), Acc::None) => *a = Acc::AvgD(x, 1),
            _ => {
                let x = as_f64(v, ty.unwrap_or(Ty::Float)).unwrap_or(0.0);
                *a = match *a {
                    Acc::Avg(s, n) => Acc::Avg(s + x, n + 1),
                    Acc::AvgD(s, n) => Acc::Avg(s as f64 / pow10f(scale(ty.unwrap_or(Ty::Int))) + x, n + 1),
                    _ => Acc::Avg(x, 1),
                };
            }
        },
        AggFn::Sum | AggFn::Min | AggFn::Max => {
            *a = match (&*a, v) {
                (&Acc::None, Num::Int(x)) => Acc::I(x),
                (&Acc::None, Num::Dec(x)) => Acc::D(x),
                (&Acc::None, Num::Float(x)) => Acc::F(x),
                (&Acc::I(s), Num::Int(x)) => Acc::I(match f {
                    AggFn::Sum => s.checked_add(x).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                    AggFn::Min => s.min(x),
                    _ => s.max(x),
                }),
                (&Acc::D(s), Num::Dec(x)) => Acc::D(match f {
                    AggFn::Sum => s.checked_add(x).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                    AggFn::Min => s.min(x),
                    _ => s.max(x),
                }),
                (&Acc::F(s), Num::Float(x)) => Acc::F(match f {
                    AggFn::Sum => s + x,
                    AggFn::Min => f_min(s, x),
                    _ => f_max(s, x),
                }),
                _ => return Err(bad("aggregate type invariant")),
            };
        }
        AggFn::CountStar => unreachable!("handled above"),
    }
    Ok(())
}

/// Everything resolved from the statement.
struct Plan {
    sides: Vec<Side>,
    /// (side, read position) of each side's join key, when there is a join.
    keys: Option<[(usize, usize); 2]>,
    /// The GROUP BY side (the build side of a join) and its group columns'
    /// read positions; `group_side` is the only side without a join.
    group_side: usize,
    groups: Vec<usize>,
    agg_side: usize,
    aggs: Vec<Agg>,
    out: Vec<(String, OutCol)>,
    order: Vec<(usize, bool)>,
    limit: Option<usize>,
    /// Three or more tables: the dimensions and the field layout
    /// (`sides` then holds `B` at 0 and `P` at 1).
    star: Option<star::Star>,
    /// The GROUP BY holds the build side's join key: a key range's groups
    /// are its own, so each pass's answer is final when it ends (and the
    /// groups' memory is the pass's to split on).
    key_groups: bool,
    /// WHERE conditions naming several tables, all of whose columns are
    /// GROUP BY columns: a filter of the final groups.
    residual: Option<Residual>,
    /// An OR over two tables' conditions (TPC-H Q19): per branch, the build
    /// row's flag bit (`None`: no build condition) and the probe row's
    /// condition (`None`: none); a match passes when one branch holds on both.
    orx: Vec<(Option<u32>, Option<PExpr>)>,
    /// Each GROUP BY column's collation: groups equal under it are one
    /// (`collate`), and ORDER BY compares by it.
    gcoll: Vec<Coll>,
    /// Each GROUP BY column's collation when its order is not byte order
    /// (`ArrowField::locale`): an ORDER BY on it is checked (`order`).
    gloc: Vec<Option<String>>,
    /// Each GROUP BY column's source server (a table read from one), which
    /// orders the pairs the check cannot vouch for (`order::verify`).
    gsrc: Vec<Option<String>>,
    /// Each GROUP BY column's [`crate::read::TypeOrder`] (p20): a stage of
    /// it keeps the class, and a decimal-text key compares as a decimal.
    gord: Vec<crate::read::TypeOrder>,
    /// Per output column: NULL sorts lowest at its source (MySQL).
    nlow: Vec<bool>,
    /// Per ORDER BY key: NULLs first (explicit NULLS FIRST/LAST, else the
    /// column's source's placement).
    onull: Vec<bool>,
    /// HAVING: (aggregate, op, number) per conjunct, all must hold.
    having: Vec<(usize, star::Op, VExpr)>,
}

/// Conditions over the GROUP BY columns: each read position is a GROUP BY
/// index (`read`), typed by `tys`.
struct Residual {
    preds: Vec<PExpr>,
    read: Vec<usize>,
    tys: Vec<Option<Ty>>,
}

impl Residual {
    /// Whether the group whose fields are `f` passes (`fi`: GROUP BY index →
    /// field).
    fn ok(&self, f: &[(u8, &[u8])], fi: &dyn Fn(usize) -> usize) -> bool {
        let cols: Vec<FinishedCol> = self
            .read
            .iter()
            .map(|&g| {
                let (t, b) = f[fi(g)];
                let some = Some(vec![1u8]);
                match t {
                    1 => FinishedCol::I64 { validity: some, data: vec![i64::from_le_bytes(b.try_into().unwrap_or([0; 8]))] },
                    2 => FinishedCol::F64 { validity: some, data: vec![f64::from_le_bytes(b.try_into().unwrap_or([0; 8]))] },
                    3 => FinishedCol::Dec128 { validity: some, data: vec![i128::from_le_bytes(b.try_into().unwrap_or([0; 16]))] },
                    4 => FinishedCol::Bool { validity: some, data: vec![u8::from(b.first() == Some(&1))] },
                    5 => FinishedCol::Utf8 { validity: some, offsets: vec![0, b.len() as i32], data: b.to_vec() },
                    _ => FinishedCol::I64 { validity: Some(vec![0]), data: vec![0] },
                }
            })
            .collect();
        let b = ArrowBatch { rows: 1, cols, pre_gids: None };
        self.preds.iter().all(|p| peval(p, &b, 0, &self.tys) == Some(true))
    }
}

fn ident_name(i: &Ident) -> String {
    i.value.clone()
}

/// A column of each table compared on the joined row: only kinds whose
/// values compare as the servers would. The check compares the group-key
/// encoding, where a date, an integer and a timestamp are all one i64 and
/// text is raw bytes; so a date against a timestamp (days against micros),
/// a date against a number, a number against text, and text under a
/// collation (MySQL `_ci`/`_ai`, a non-C Postgres locale) would answer
/// silently wrong. Those are refused, naming both columns.
fn comparable(sides: &[Side], a: (usize, usize), b: (usize, usize)) -> Result<()> {
    use ArrowKind as K;
    let (ka, kb) = (&sides[a.0].schema[a.1].kind, &sides[b.0].schema[b.1].kind);
    let num = |k: &K| matches!(k, K::Int16 | K::Int32 | K::Int64 | K::Decimal { .. } | K::Float32 | K::Float64);
    let ok = (num(ka) && num(kb))
        || matches!((ka, kb), (K::Date32, K::Date32) | (K::TimestampUtc, K::TimestampUtc) | (K::TimestampNaive, K::TimestampNaive));
    if ok {
        return Ok(());
    }
    Err(unsupported(format!(
        "a comparison of {}.{} ({ka:?}) with {}.{} ({kb:?}) across tables (numbers, two dates or two timestamps of one kind \
         compare there; text, whose collation may differ, and mixed kinds do not)",
        sides[a.0].name, sides[a.0].schema[a.1].name, sides[b.0].name, sides[b.0].schema[b.1].name
    )))
}

/// The (side, schema column) an expression names, if it is a column.
fn column_of(sides: &[Side], e: &Expr) -> Result<Option<(usize, usize)>> {
    match e {
        Expr::Identifier(i) => {
            let n = ident_name(i);
            let hits: Vec<(usize, usize)> = sides
                .iter()
                .enumerate()
                .filter_map(|(s, side)| side.col(&n).map(|c| (s, c)))
                .collect();
            match hits.as_slice() {
                [one] => Ok(Some(*one)),
                [] => Err(bad(format!("no table has a column {n}"))),
                _ => Err(bad(format!("column {n} is in both tables; qualify it"))),
            }
        }
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let (t, c) = (ident_name(&parts[0]), ident_name(&parts[1]));
            let s = sides
                .iter()
                .position(|x| x.name.eq_ignore_ascii_case(&t))
                .ok_or_else(|| bad(format!("{t} is not a table of the query")))?;
            let col = sides[s]
                .col(&c)
                .ok_or_else(|| bad(format!("{t} has no column {c}")))?;
            Ok(Some((s, col)))
        }
        Expr::Nested(x) => column_of(sides, x),
        _ => Ok(None),
    }
}

/// Every side an expression's columns come from.
fn sides_of(sides: &[Side], e: &Expr, out: &mut Vec<usize>) -> Result<()> {
    let mut err = None;
    let _ = sqlparser::ast::visit_expressions(e, |x| {
        if matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            match column_of(sides, x) {
                Ok(Some((s, _))) => {
                    if !out.contains(&s) {
                        out.push(s);
                    }
                }
                Ok(None) => {}
                Err(e) => err = Some(e),
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// A conjunct for one side, rendered for its source: qualifiers dropped,
/// column names spelled as that side's schema spells them.
fn render_for(sides: &[Side], s: usize, e: &Expr) -> Result<String> {
    // A subquery left inside a condition (under OR, NOT, CASE …) would go to
    // the server as text naming tables it does not have (a stage table:
    // `relation "__s.st1_a0" does not exist`): only a top-level IN/EXISTS
    // conjunct is a subquery here.
    let mut sub = false;
    let _ = sqlparser::ast::visit_expressions(e, |x| {
        if matches!(x, Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }) {
            sub = true;
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    if sub {
        return Err(unsupported(format!("the WHERE condition {e}: a subquery under OR, NOT or an expression (an IN or EXISTS of its own conjunct only)")));
    }
    let mut e = e.clone();
    let mut err = None;
    let _ = sqlparser::ast::visit_expressions_mut(&mut e, |x| {
        if matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            match column_of(sides, x) {
                Ok(Some((_, c))) => *x = Expr::Identifier(Ident::new(sides[s].schema[c].name.clone())),
                Ok(None) => {}
                Err(e) => err = Some(e),
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    match err {
        Some(e) => Err(e),
        None => Ok(e.to_string()),
    }
}

fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        // Any parenthesised conjunct: `(NOT EXISTS (…))` from a rewrite's
        // `and_of` must still be seen as the EXISTS it is.
        Expr::Nested(x) => conjuncts(x, out),
        _ => out.push(e.clone()),
    }
}

fn number(s: &str) -> Result<VExpr> {
    if let Ok(i) = s.parse::<i64>() {
        return Ok(VExpr::Int(i));
    }
    if !s.contains(['e', 'E']) {
        if let Some((w, f)) = s.split_once('.') {
            let digits = format!("{w}{f}");
            if let (Ok(v), Ok(sc)) = (digits.parse::<i128>(), i8::try_from(f.len())) {
                if sc <= 38 {
                    return Ok(VExpr::Dec(v, sc));
                }
            }
        }
    }
    s.parse::<f64>()
        .map(VExpr::Float)
        .map_err(|_| bad(format!("number {s}")))
}

/// An aggregate argument: arithmetic over one side's numeric columns.
fn vexpr(sides: &mut [Side], e: &Expr, side: &mut Option<usize>) -> Result<VExpr> {
    if let Some((s, c)) = column_of(sides, e)? {
        let k = sides[s].schema[c].kind;
        // A star dimension's column (index 2 on, B and P first): read off
        // its payload into a lookup column of the fact table (P, index 1).
        let (s, at) = if s >= 2 && side.is_none_or(|x| x == 1) {
            let name = format!("__lk_{}_{}", sides[s].name, sides[s].schema[c].name);
            let i = match sides[1].schema.iter().position(|f| f.name == name) {
                Some(i) => i,
                None => {
                    sides[1].schema.push(ArrowField { name, kind: k, nullable: true, rewritten: false, padded: false, ci: false, ai: false, locale: None, nulls_low: false, origin: None, tord: Default::default() });
                    let i = sides[1].schema.len() - 1;
                    sides[1].lookups.push((i, s, c));
                    i
                }
            };
            (1, sides[1].want(i))
        } else {
            (s, sides[s].want(c))
        };
        if side.is_some_and(|x| x != s) {
            return Err(unsupported("an aggregate argument mixing both tables' columns"));
        }
        *side = Some(s);
        return Ok(VExpr::Col(at, k));
    }
    Ok(match e {
        Expr::Nested(x) => vexpr(sides, x, side)?,
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => number(n)?,
            other => return Err(unsupported(format!("the literal {other} in an aggregate"))),
        },
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => VExpr::Neg(Box::new(vexpr(sides, expr, side)?)),
        Expr::UnaryOp { op: UnaryOperator::Plus, expr } => vexpr(sides, expr, side)?,
        Expr::Cast { expr, data_type, .. } => {
            let dt = data_type.to_string().to_ascii_uppercase();
            let t = if ["INT", "INTEGER", "BIGINT", "SMALLINT", "INT8", "INT4", "SIGNED"].contains(&dt.as_str()) {
                Ty::Int
            } else if ["DOUBLE", "DOUBLE PRECISION", "FLOAT", "FLOAT8", "REAL"].contains(&dt.as_str()) {
                Ty::Float
            } else if let Some(args) = dt
                .strip_prefix("DECIMAL(")
                .or_else(|| dt.strip_prefix("NUMERIC("))
                .and_then(|r| r.strip_suffix(')'))
            {
                let sc = args.split(',').nth(1).map(str::trim).unwrap_or("0");
                Ty::Dec(sc.parse::<i8>().map_err(|_| bad(format!("CAST to {dt}")))?)
            } else {
                return Err(unsupported(format!("CAST to {dt} (INTEGER, BIGINT, DECIMAL(p,s), DOUBLE)")));
            };
            VExpr::Cast(Box::new(vexpr(sides, expr, side)?), t)
        }
        Expr::BinaryOp { left, op, right } => {
            let o = match op {
                BinaryOperator::Plus => '+',
                BinaryOperator::Minus => '-',
                BinaryOperator::Multiply => '*',
                BinaryOperator::Divide => '/',
                other => return Err(unsupported(format!("the operator {other} in an aggregate"))),
            };
            VExpr::Bin(Box::new(vexpr(sides, left, side)?), o, Box::new(vexpr(sides, right, side)?))
        }
        Expr::Case { operand, conditions, else_result } if case_other_table(sides, operand.as_deref(), conditions, else_result.as_deref(), *side)?.is_some() => {
            let (cs, rs) = case_other_table(sides, operand.as_deref(), conditions, else_result.as_deref(), *side)?.expect("checked");
            *side = Some(rs);
            let mut arms = Vec::new();
            for w in conditions {
                let cond = match operand {
                    Some(o) => Expr::BinaryOp { left: o.clone(), op: BinaryOperator::Eq, right: Box::new(w.condition.clone()) },
                    None => w.condition.clone(),
                };
                let p = pexpr(sides, cs, &cond)?;
                let bit = u32::try_from(sides[cs].flags.len()).ok().filter(|&b| b < 64).ok_or_else(|| unsupported("more than 64 CASE conditions over the build table"))?;
                sides[cs].flags.push(p);
                arms.push((bit, vexpr(sides, &w.result, side)?));
            }
            let els = match else_result {
                Some(x) if !matches!(x.as_ref(), Expr::Value(v) if matches!(v.value, Value::Null)) => Some(Box::new(vexpr(sides, x, side)?)),
                _ => None,
            };
            if *side != Some(rs) {
                return Err(unsupported("a CASE whose results name both tables"));
            }
            let e = VExpr::CaseB { arms, els, side: cs };
            type_of(&e)?;
            e
        }
        Expr::Case { operand, conditions, else_result } => {
            // The side is the one the conditions name (or the one already
            // set by the rest of the argument).
            let s = match *side {
                Some(s) => s,
                None => {
                    let mut found = None;
                    for w in conditions {
                        found = found.or(first_side(sides, &w.condition)?);
                    }
                    found.or(operand.as_deref().map(|o| first_side(sides, o)).transpose()?.flatten())
                        .ok_or_else(|| unsupported("a CASE whose conditions name no column"))?
                }
            };
            *side = Some(s);
            let mut arms = Vec::new();
            for w in conditions {
                // `CASE x WHEN v` is `CASE WHEN x = v`.
                let cond = match operand {
                    Some(o) => Expr::BinaryOp { left: o.clone(), op: BinaryOperator::Eq, right: Box::new(w.condition.clone()) },
                    None => w.condition.clone(),
                };
                let p = pexpr(sides, s, &cond)?;
                arms.push((p, vexpr(sides, &w.result, side)?));
            }
            let els = match else_result {
                Some(x) if !matches!(x.as_ref(), Expr::Value(v) if matches!(v.value, Value::Null)) => Some(Box::new(vexpr(sides, x, side)?)),
                _ => None,
            };
            if *side != Some(s) {
                return Err(unsupported("a CASE mixing both tables' columns"));
            }
            let tys = side_tys(&sides[s]);
            let e = VExpr::Case { arms, els, tys };
            type_of(&e)?;
            e
        }
        other => return Err(unsupported(format!("the expression {other} in an aggregate"))),
    })
}

/// A CASE whose conditions name one table and whose results name another:
/// (conditions' table, results' table).
fn case_other_table(sides: &[Side], operand: Option<&Expr>, conditions: &[sqlparser::ast::CaseWhen], els: Option<&Expr>, side: Option<usize>) -> Result<Option<(usize, usize)>> {
    let mut cs = None;
    for w in conditions {
        cs = cs.or(first_side(sides, &w.condition)?);
    }
    if let Some(o) = operand {
        cs = cs.or(first_side(sides, o)?);
    }
    let mut rs = side;
    for x in conditions.iter().map(|w| &w.result).chain(els) {
        rs = rs.or(first_side(sides, x)?);
    }
    Ok(match (cs, rs) {
        (Some(c), Some(r)) if c != r => Some((c, r)),
        _ => None,
    })
}

/// The tables whose columns an aggregate's value is made of, inside `e`
/// (a SELECT item, maybe arithmetic over aggregates): a CASE's results
/// count, its conditions do not (they may be another table's).
fn agg_value_sides(sides: &[Side], e: &Expr, inside: bool, out: &mut Vec<usize>) -> Result<()> {
    match e {
        Expr::Function(f) => {
            if let FunctionArguments::List(l) = &f.args {
                for a in &l.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a {
                        agg_value_sides(sides, x, true, out)?;
                    }
                }
            }
            Ok(())
        }
        Expr::Nested(x) | Expr::UnaryOp { expr: x, .. } => agg_value_sides(sides, x, inside, out),
        Expr::BinaryOp { left, right, .. } => {
            agg_value_sides(sides, left, inside, out)?;
            agg_value_sides(sides, right, inside, out)
        }
        Expr::Case { conditions, else_result, .. } if inside => {
            for w in conditions {
                agg_value_sides(sides, &w.result, true, out)?;
            }
            if let Some(x) = else_result {
                agg_value_sides(sides, x, true, out)?;
            }
            Ok(())
        }
        _ if inside => sides_of(sides, e, out),
        _ => Ok(()),
    }
}

/// The side the first column `e` names belongs to, if it names one.
fn first_side(sides: &[Side], e: &Expr) -> Result<Option<usize>> {
    let mut on = Vec::new();
    sides_of(sides, e, &mut on)?;
    Ok(on.first().copied())
}

fn aggregate(sides: &mut [Side], e: &Expr, side: &mut Option<usize>) -> Result<Option<Agg>> {
    let Expr::Function(f) = e else { return Ok(None) };
    let name = f.name.to_string().to_ascii_lowercase();
    let func = match name.as_str() {
        "sum" => AggFn::Sum,
        "count" => AggFn::Count,
        "min" => AggFn::Min,
        "max" => AggFn::Max,
        "avg" => AggFn::Avg,
        _ => return Err(unsupported(format!("the function {}", f.name))),
    };
    if f.filter.is_some() || f.over.is_some() || !f.within_group.is_empty() {
        return Err(unsupported(format!("{} with FILTER, OVER or WITHIN GROUP", f.name)));
    }
    let FunctionArguments::List(list) = &f.args else {
        return Err(unsupported(format!("{} without an argument list", f.name)));
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() || list.args.len() != 1 {
        return Err(unsupported(format!("{} with DISTINCT, clauses, or not one argument", f.name)));
    }
    match &list.args[0] {
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if func == AggFn::Count => Ok(Some(Agg {
            f: AggFn::CountStar,
            arg: None,
            ty: None,
            txt: None,
            when: None,
        })),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => {
            // An argument over the other table than an earlier aggregate's is
            // named as that (QA M9: `MIN(p.tc), MAX(m.tb)` was called "an
            // aggregate argument mixing both tables' columns").
            let before = *side;
            let v = match vexpr(sides, x, side) {
                Err(e0) if before.is_some() && e0.to_string().contains("mixing both tables") => {
                    let mut on = Vec::new();
                    sides_of(sides, x, &mut on)?;
                    match (before, on.as_slice()) {
                        (Some(a), [b]) if *b != a => {
                            return Err(unsupported(format!(
                                "{e} reads {} while another aggregate reads {}: the aggregates of a join must all \
                                 read one table here. Join first in a CTE that selects the columns, then aggregate \
                                 the CTE (a derived table in FROM does not do it): WITH j AS (SELECT {}.<group col> \
                                 AS g, {}.<col> AS x, {}.<col> AS y FROM … JOIN … ON …) SELECT g, MIN(x), MAX(y), \
                                 COUNT(*) FROM j GROUP BY g",
                                sides[*b].name, sides[a].name, sides[a].name, sides[*b].name, sides[a].name
                            )));
                        }
                        _ => return Err(e0),
                    }
                }
                r => r?,
            };
            let own = *side;
            fn nested_caseb(e: &VExpr) -> bool {
                match e {
                    VExpr::CaseB { .. } => true,
                    VExpr::Neg(x) | VExpr::Cast(x, _) | VExpr::Scaled(x, _) => nested_caseb(x),
                    VExpr::Bin(l, _, r) => nested_caseb(l) || nested_caseb(r),
                    VExpr::Case { arms, els, .. } => arms.iter().any(|a| nested_caseb(&a.1)) || els.as_deref().is_some_and(nested_caseb),
                    _ => false,
                }
            }
            let inner = match &v {
                VExpr::CaseB { arms, els, .. } => arms.iter().any(|a| nested_caseb(&a.1)) || els.as_deref().is_some_and(nested_caseb),
                other => nested_caseb(other),
            };
            if inner {
                return Err(unsupported(format!("{}: a CASE over the other table inside an expression (make the CASE the whole argument)", f.name)));
            }
            // COUNT of a column that is not a number (text, a date): counts
            // its non-NULL rows; it was refused as arithmetic on the column.
            if func == AggFn::Count {
                if let VExpr::Col(i, k) = &v {
                    if kind_ty(*k).is_none() {
                        let one = VExpr::Case { arms: vec![(PExpr::IsNull(*i, true), VExpr::Int(1))], els: None, tys: vec![None; *i + 1] };
                        return Ok(Some(Agg { f: func, arg: Some(one), ty: Some(Ty::Int), txt: None, when: None }));
                    }
                }
            }
            // MIN/MAX of text: answered where the source orders the column by
            // its bytes (Postgres "C"/"POSIX"/C.UTF-8, MySQL `_bin`/binary,
            // round P p8): the accumulator keeps the value (`Acc::T`, priced
            // in the group budget). Under any other collation the order is
            // the collation's, which apitap does not apply: refused by name
            // (L12). Dates and other kinds: refused, not arithmetic.
            // MIN/MAX of a date or timestamp: its integer (days since the
            // epoch, microseconds) orders as the value does, so it folds as an
            // integer and is answered in its own kind (round P p11: MIN/MAX of
            // a date was refused as "arithmetic", an ordinary query).
            if matches!(func, AggFn::Min | AggFn::Max) {
                if let VExpr::Col(_, k) = &v {
                    if matches!(k, ArrowKind::Date32 | ArrowKind::TimestampUtc | ArrowKind::TimestampNaive) {
                        return Ok(Some(Agg { f: func, arg: Some(v.clone()), ty: Some(Ty::Int), txt: None, when: Some(*k) }));
                    }
                }
            }
            if matches!(func, AggFn::Min | AggFn::Max) {
                if let VExpr::Col(i, k) = &v {
                    if kind_ty(*k).is_none() {
                        let fld = own.and_then(|s| sides.get(s)).and_then(|sd| sd.read.get(*i).and_then(|&c| sd.schema.get(c)));
                        match fld {
                            Some(fl) if *k == ArrowKind::Utf8 && !fl.tord.minmax_ok() => {
                                return Err(type_refusal(&x.to_string(), &fl.tord, TypeUse::MinMax));
                            }
                            Some(fl) if *k == ArrowKind::Utf8 && fl.locale.is_none() && !fl.ci => {
                                return Ok(Some(Agg { f: func, arg: Some(v), ty: None, txt: Some(Pad::of(fl)), when: None }));
                            }
                            Some(fl) if *k == ArrowKind::Utf8 => {
                                // The collation as a person names it, not as it is carried.
                                let coll = fl.locale.as_deref().map_or_else(|| "case-insensitive".into(), order::Locale::shown);
                                return Err(unsupported(format!(
                                    "{}({x}): the column's collation {coll} does not order text by its bytes, and apitap \
                                     answers MIN and MAX of text only where it does. Take MIN/MAX under a byte collation in \
                                     the source (Postgres: COLLATE \"C\" in a view; MySQL: a _bin collation or BINARY)",
                                    f.name
                                )));
                            }
                            _ => {
                                return Err(unsupported(format!(
                                    "{}({x}) over a {k:?} column (MIN and MAX run on numbers and on text under a byte \
                                     collation here). Run it in the source (a view), or MIN/MAX a number",
                                    f.name
                                )));
                            }
                        }
                    }
                }
            }
            let ty = Some(type_of(&v)?);
            Ok(Some(Agg { f: func, arg: Some(v), ty, txt: None, when: None }))
        }
        _ => Err(unsupported(format!("the argument of {}", f.name))),
    }
}

mod ledger;
mod live;
mod order;
pub(crate) mod mem;
mod semi;
mod stage;
mod star;
mod view;
pub use live::run_live;

fn plan(query: &str, sources: &HashMap<String, String>, schemas: &mut dyn FnMut(&str, &str) -> Result<Vec<ArrowField>>) -> Result<Plan> {
    plan_with(query, sources, schemas, &mut |_, _| Ok(None))
}

/// [`plan`] with each table's estimated row count (`rows(url, table)`, from
/// its server's catalog) to choose the build table of a star by.
fn plan_with(
    query: &str,
    sources: &HashMap<String, String>,
    schemas: &mut dyn FnMut(&str, &str) -> Result<Vec<ArrowField>>,
    rows: &mut dyn FnMut(&str, &str) -> Result<Option<f64>>,
) -> Result<Plan> {
    let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, query)
        .map_err(|e| bad(format!("parse error: {e}")))?;
    let [Statement::Query(q)] = stmts.as_slice() else {
        return Err(bad("expected exactly one SELECT statement"));
    };
    if q.with.is_some() || q.offset.is_some() || q.fetch.is_some() || !q.limit_by.is_empty() {
        return Err(unsupported("WITH, OFFSET, FETCH or LIMIT BY"));
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Err(unsupported("anything but a plain SELECT (UNION, VALUES, …)"));
    };
    // A derived table in FROM is inlined (TPC-H Q7/Q8/Q9).
    let flat;
    let sel: &sqlparser::ast::Select = match flatten(sel)? {
        Some(f) => {
            flat = f;
            &flat
        }
        None => sel,
    };
    if sel.distinct.is_some() || sel.top.is_some() || sel.prewhere.is_some() {
        return Err(unsupported("DISTINCT, TOP or PREWHERE"));
    }
    if sel.from.is_empty() {
        return Err(unsupported("a SELECT without FROM"));
    }
    let mut sides = Vec::new();
    let mut add = |tf: &TableFactor, sides: &mut Vec<Side>| -> Result<()> {
        let TableFactor::Table { name, alias, args: None, .. } = tf else {
            return Err(unsupported("a FROM item that is not a table"));
        };
        let parts: Vec<String> = name
            .0
            .iter()
            .map(|p| match p {
                ObjectNamePart::Identifier(i) => ident_name(i),
            })
            .collect();
        if parts.len() < 2 || parts.len() > 3 {
            return Err(bad(format!(
                "table {name} must be <source>.<table> or <source>.<schema>.<table>, the source named in sources="
            )));
        }
        let url = sources
            .get(&parts[0])
            .ok_or_else(|| bad(format!("{} is not in sources= ({})", parts[0], sources.keys().cloned().collect::<Vec<_>>().join(", "))))?
            .clone();
        let dialect = if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            Dialect::Pg
        } else if url.starts_with("mysql://") || url.starts_with("mariadb://") {
            Dialect::My
        } else if [
            "iceberg://",
            "iceberg+http://",
            "iceberg+https://",
            "github://",
            "github+api://",
            "gsheets://",
            mem::SCHEME,
        ]
        .iter()
        .any(|p| url.starts_with(p))
        {
            Dialect::Other
        } else {
            return Err(unsupported(format!(
                "the source {} (postgres://, mysql://, iceberg://, github://, github+api://, gsheets:// today)",
                parts[0]
            )));
        };
        let table = parts[1..].join(".");
        let schema = schemas(&url, &table)?;
        let nm = alias.as_ref().map(|a| ident_name(&a.name)).unwrap_or_else(|| parts.last().cloned().unwrap_or_default());
        if sides.iter().any(|s: &Side| s.name.eq_ignore_ascii_case(&nm)) {
            return Err(bad(format!("two tables named {nm}; alias one")));
        }
        let whole = url.starts_with("github://") || url.starts_with("gsheets://");
        let read = if whole { (0..schema.len()).collect() } else { Vec::new() };
        sides.push(Side { name: nm, url, table, dialect, schema, read, conj: Vec::new(), conj_src: Vec::new(), local: Vec::new(), computed: Vec::new(), whole, semis: Vec::new(), flags: Vec::new(), virt: Vec::new(), lookups: Vec::new() });
        Ok(())
    };
    // Every table, in the order named: comma-separated FROM items and their
    // INNER JOINs; the ON conditions join the WHERE's conjuncts.
    let mut pool = Vec::new();
    for f in &sel.from {
        add(&f.relation, &mut sides)?;
        for j in &f.joins {
            add(&j.relation, &mut sides)?;
            match &j.join_operator {
                JoinOperator::Inner(JoinConstraint::On(e)) | JoinOperator::Join(JoinConstraint::On(e)) => conjuncts(e, &mut pool),
                _ => return Err(unsupported("a join that is not INNER JOIN … ON")),
            }
        }
    }
    if let Some(w) = &sel.selection {
        conjuncts(w, &mut pool);
    }
    // A conjunct every disjunct of an OR shares stands on its own (TPC-H
    // Q19 repeats its join `p_partkey = l_partkey` in each branch).
    let mut lifted = Vec::new();
    for c in pool.iter_mut() {
        let mut ds = Vec::new();
        disjuncts(c, &mut ds);
        if ds.len() < 2 {
            continue;
        }
        let parts: Vec<Vec<Expr>> = ds
            .iter()
            .map(|d| {
                let mut v = Vec::new();
                conjuncts(d, &mut v);
                v
            })
            .collect();
        let common: Vec<Expr> = parts[0].iter().filter(|x| parts.iter().all(|p| p.iter().any(|y| y.to_string() == x.to_string()))).cloned().collect();
        if common.is_empty() {
            continue;
        }
        let rest: Vec<Vec<Expr>> = parts.iter().map(|p| p.iter().filter(|x| !common.iter().any(|y| y.to_string() == x.to_string())).cloned().collect()).collect();
        lifted.extend(common);
        // A disjunct left with nothing is TRUE: the OR is.
        *c = if rest.iter().any(|r| r.is_empty()) {
            Expr::Value(sqlparser::ast::Value::Boolean(true).into())
        } else {
            or_of(rest.into_iter().map(and_of).collect())
        };
    }
    pool.retain(|c| !matches!(c, Expr::Value(v) if matches!(v.value, Value::Boolean(true))));
    pool.extend(lifted);
    // (Two tables: the OR's branches go to each server already, `orx`.)
    if sides.len() > 2 {
        let implied = implied_filters(&sides, &pool)?;
        pool.extend(implied);
    }
    // Equalities of two tables' columns join them; other comparisons of two
    // tables' columns are checks of the joined row; the rest filter.
    let mut eqs: Vec<(star::Col, star::Col)> = Vec::new();
    let mut cmps: Vec<(star::Col, star::Col, star::Op)> = Vec::new();
    let mut filters = Vec::new();
    for c in pool {
        if let Expr::BinaryOp { left, op, right } = &c {
            if let Some(o) = star::Op::of(op).filter(|o| *o != star::Op::Eq) {
                if let (Some(a), Some(b)) = (column_of(&sides, left)?, column_of(&sides, right)?) {
                    if a.0 != b.0 {
                        comparable(&sides, a, b)?;
                        cmps.push((a, b, o));
                        continue;
                    }
                }
            }
        }
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = &c {
            if let (Some(a), Some(b)) = (column_of(&sides, left)?, column_of(&sides, right)?) {
                if a.0 != b.0 {
                    let keyable = |s: usize, k: usize| matches!(sides[s].schema[k].kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 | ArrowKind::Utf8);
                    // A DECIMAL equality (TPC-H Q2's `ps_supplycost =` the
                    // staged MIN) is not a key to join by: it is checked on
                    // the row the integer keys joined, as `<` would be.
                    let dec = |s: usize, k: usize| matches!(sides[s].schema[k].kind, ArrowKind::Decimal { .. });
                    if dec(a.0, a.1) && dec(b.0, b.1) {
                        cmps.push((a, b, star::Op::Eq));
                        continue;
                    }
                    for (s, k) in [a, b] {
                        if !keyable(s, k) {
                            return Err(unsupported(format!(
                                "a join key that is not an integer ({}.{} is {:?})",
                                sides[s].name, sides[s].schema[k].name, sides[s].schema[k].kind
                            )));
                        }
                        // A text key is read as an integer only from a source
                        // with no types of its own (a sheet, a CSV, the GitHub
                        // API). A server's text column would be matched as an
                        // integer range — the server's own `text >= integer`
                        // error, or no row at all (D2) — and a stage table's
                        // text column came from a server, where '010' <> '10'
                        // (D2b): both are refused.
                        let untyped = ["github://", "github+api://", "gsheets://"].iter().any(|p| sides[s].url.starts_with(p));
                        if sides[s].schema[k].kind == ArrowKind::Utf8 && !untyped {
                            return Err(unsupported(format!(
                                "a join key that is text ({}.{}, from a database or a CTE; join on an integer column)",
                                sides[s].name, sides[s].schema[k].name
                            )));
                        }
                    }
                    eqs.push((a, b));
                    continue;
                }
            }
        }
        filters.push(c);
    }
    let items: Vec<(Expr, Option<String>)> = sel
        .projection
        .iter()
        .map(|i| match i {
            SelectItem::UnnamedExpr(e) => Ok((e.clone(), None)),
            SelectItem::ExprWithAlias { expr, alias } => Ok((expr.clone(), Some(ident_name(alias)))),
            _ => Err(unsupported("SELECT *")),
        })
        .collect::<Result<_>>()?;
    // EXTRACT(YEAR FROM col) in SELECT and GROUP BY: a virtual column of
    // col's table, computed here.
    let mut items = items;
    let mut gby = group_list(&sel.group_by, &items)?;
    for e in items.iter_mut().map(|x| &mut x.0).chain(gby.iter_mut()) {
        years_to_virtual(&mut sides, e)?;
    }
    let n = sides.len();
    // Two tables grouped on columns of both go the star way (its probe part
    // holds GROUP BY fields too).
    let two_sided = n == 2 && {
        let mut gt = Vec::new();
        for g in &gby {
            if let Some((s, _)) = column_of(&sides, g)? {
                if !gt.contains(&s) {
                    gt.push(s);
                }
            }
        }
        gt.len() == 2
    };
    let mut star_tree: Option<star::Tree> = None;
    match n {
        1 if !eqs.is_empty() => return Err(bad("an equality of two columns of one table")),
        1 => {}
        2 if eqs.is_empty() => return Err(unsupported("two tables with no join condition (a.k = b.k)")),
        // Two tables joined on one equality, nothing else of both compared:
        // the two-table plan. Otherwise the star plan, which checks the
        // other equalities and comparisons on the joined row.
        2 if !two_sided && eqs.len() == 1 && cmps.is_empty() => {}
        _ => {
            // The fact table: the one the aggregates name.
            let mut agg_tables = Vec::new();
            for (e, _) in &items {
                agg_value_sides(&sides, e, false, &mut agg_tables)?;
            }
            // Several (a fact's columns beside a dimension's, TPC-H Q9): the
            // one joined to the most tables is the fact.
            let degree = |t: usize| {
                let mut o: Vec<usize> = eqs.iter().filter_map(|&(a, b)| if a.0 == t { Some(b.0) } else if b.0 == t { Some(a.0) } else { None }).collect();
                o.sort_unstable();
                o.dedup();
                o.len()
            };
            let mut est = Vec::with_capacity(n);
            for sd in &sides {
                est.push(rows(&sd.url, &sd.table)?);
            }
            let p = match agg_tables.as_slice() {
                [p] => *p,
                // Only COUNT(*) (or nothing, a staged plan's hidden count):
                // the largest table streams, by the row estimates.
                [] => (0..n).max_by(|&a, &b| est[a].unwrap_or(-1.0).partial_cmp(&est[b].unwrap_or(-1.0)).unwrap_or(std::cmp::Ordering::Equal).then(b.cmp(&a))).unwrap_or(0),
                many => *many.iter().max_by_key(|&&t| (degree(t), std::cmp::Reverse(t))).expect("several"),
            };
            // The GROUP BY tables (P's join key stands for its partner's).
            let mut gt = Vec::new();
            for g in gby.clone() {
                if let Some((s, _)) = column_of(&sides, &g)? {
                    gt.push(s);
                }
            }
            // B: a table joined to P whose part holds every GROUP BY table.
            // B: a table joined to P whose part holds every GROUP BY table
            // if one does (the groups are then the build's alone), else the
            // first that places every table (the probe part groups too).
            // Among those, the one whose part holds the most tables: the
            // build gets the key-range passes, the probe part's dimensions
            // are held whole (TPC-H Q7 builds orders → customer → nation and
            // keeps supplier → nation beside the probe, not the reverse).
            // With row estimates, the largest table of those (it builds key
            // range by key range; what is held whole should be small): TPC-H
            // Q9 builds orders, not supplier, though supplier's part holds
            // more tables.
            let mut found: Option<star::Tree> = None;
            let mut any: Option<star::Tree> = None;
            let size = |t: &star::Tree| (est[t.b].unwrap_or(-1.0), t.build.iter().filter(|&&x| x).count());
            for b in (0..n).filter(|&b| b != p) {
                if let Some(t) = star::tree(n, p, b, &eqs) {
                    let slot = if gt.iter().all(|&g| g == p || t.build[g]) { &mut found } else { &mut any };
                    if slot.as_ref().is_none_or(|x| size(&t).partial_cmp(&size(x)) == Some(std::cmp::Ordering::Greater)) {
                        *slot = Some(t);
                    }
                }
            }
            let t = found.or(any).ok_or_else(|| {
                unsupported("this join: every table but the aggregated one must join by its first (key) column to a table already joined")
            })?;
            // B and P first; the dimensions after, in the order named.
            let mut order = vec![t.b, t.p];
            order.extend((0..n).filter(|&x| x != t.b && x != t.p));
            let at = |x: usize| order.iter().position(|&y| y == x).expect("every table");
            let mut taken: Vec<Option<Side>> = sides.into_iter().map(Some).collect();
            sides = order.iter().map(|&x| taken[x].take().expect("once")).collect();
            let rm = |c: star::Col| (at(c.0), c.1);
            eqs = eqs.into_iter().map(|(a, b)| (rm(a), rm(b))).collect();
            let mut parent = vec![None; n];
            let mut build = vec![false; n];
            for x in 0..n {
                parent[at(x)] = t.parent[x].map(|(u, k, uc)| (at(u), k, uc));
                build[at(x)] = t.build[x];
            }
            let mut parent2 = vec![None; n];
            for x in 0..n {
                parent2[at(x)] = t.parent2[x];
            }
            star_tree = Some(star::Tree {
                b: 0,
                p: 1,
                main: t.main,
                parent,
                build,
                checks: t.checks.into_iter().map(|(a, b)| (rm(a), rm(b))).collect(),
                cmps: cmps.iter().map(|&(a, b, o)| (rm(a), rm(b), o)).collect(),
                parent2,
                filters: t.filters.iter().map(|&(d, c, e)| (at(d), c, at(e))).collect(),
            });
        }
    }
    let mut keys = None;
    if n >= 2 {
        let (a, b) = match &star_tree {
            Some(t) => ((0, t.main.0), (1, t.main.1)),
            None => eqs[0],
        };
        let ka = sides[a.0].want(a.1);
        let kb = sides[b.0].want(b.1);
        let mut k = [(a.0, ka), (b.0, kb)];
        k.sort_by_key(|x| x.0);
        keys = Some(k);
    }

    // WHERE: each conjunct goes to the one side it names; a subquery
    // becomes a key-set filter of the table it names.
    let mut residual_exprs: Vec<Expr> = Vec::new();
    let mut orx_raw: Vec<Expr> = Vec::new();
    {
        for c in filters {
            let sub = match &c {
                Expr::Exists { subquery, negated } => Some((None, subquery, *negated)),
                Expr::InSubquery { expr, subquery, negated } => Some((Some(expr), subquery, *negated)),
                _ => None,
            };
            if let Some((outer_e, q, neg)) = sub {
                let no = |what: &str| unsupported(format!("the subquery in {c}: {what}"));
                let SetExpr::Select(ss) = q.body.as_ref() else { return Err(no("not a plain SELECT")) };
                let [f] = ss.from.as_slice() else { return Err(no("not one table")) };
                if !f.joins.is_empty() || ss.distinct.is_some() || q.limit.is_some() || q.order_by.is_some() || q.offset.is_some() || q.fetch.is_some() || !q.limit_by.is_empty() {
                    return Err(no("a join, DISTINCT, LIMIT, OFFSET, FETCH, LIMIT BY or ORDER BY"));
                }
                let mut inner = Vec::new();
                add(&f.relation, &mut inner)?;
                let mut ic = Vec::new();
                if let Some(w) = &ss.selection {
                    conjuncts(w, &mut ic);
                }
                // The correlation (EXISTS): inner.k = outer.k; the rest is
                // the inner table's own WHERE.
                let mut corr: Option<((usize, usize), usize)> = None;
                let mut ne: Option<((usize, usize), usize, star::Op)> = None;
                for x in ic {
                    // inner.c <> outer.c (or < > <= >=): decided per key by
                    // the inner rows' least and greatest c (`Semi::cmp`).
                    if let Expr::BinaryOp { left, op, right } = &x {
                        if let Some(o) = star::Op::of(op).filter(|o| *o != star::Op::Eq) {
                            let (li, ri) = (column_of(&inner, left).ok().flatten(), column_of(&inner, right).ok().flatten());
                            let (lo, ro) = (column_of(&sides, left).ok().flatten(), column_of(&sides, right).ok().flatten());
                            let hit = match (li, ri, lo, ro) {
                                (Some(i), None, _, Some(oc)) => Some((oc, i.1, o)),
                                (None, Some(i), Some(oc), _) => Some((oc, i.1, o.flip())),
                                _ => None,
                            };
                            if let Some(h) = hit {
                                if ne.replace(h).is_some() {
                                    return Err(no("more than one comparison with the outer table"));
                                }
                                continue;
                            }
                        }
                    }
                    // A subquery of the subquery's own table: its keys narrow
                    // the subquery's rows (a staged plan's narrowing).
                    if let Expr::InSubquery { expr: ie, subquery: nq, negated: nneg } = &x {
                        let SetExpr::Select(ns) = nq.body.as_ref() else { return Err(no("a nested subquery that is not a plain SELECT")) };
                        let [nf] = ns.from.as_slice() else { return Err(no("a nested subquery not over one table")) };
                        if !nf.joins.is_empty() || ns.having.is_some() || !matches!(&ns.group_by, GroupByExpr::Expressions(es, _) if es.is_empty()) {
                            return Err(no("a nested subquery with a join, GROUP BY or HAVING"));
                        }
                        let mut nsd = Vec::new();
                        add(&nf.relation, &mut nsd)?;
                        if let Some(w) = &ns.selection {
                            let mut nc = Vec::new();
                            conjuncts(w, &mut nc);
                            for y in nc {
                                if nsd[0].dialect == Dialect::Other {
                                    let pe = pexpr(&mut nsd, 0, &y)?;
                                    nsd[0].local.push(pe);
                                } else {
                                    let r = render_for(&nsd, 0, &y)?;
                                    nsd[0].conj.push(r);
                                    nsd[0].conj_src.push(y);
                                }
                            }
                        }
                        let [SelectItem::UnnamedExpr(pe) | SelectItem::ExprWithAlias { expr: pe, .. }] = ns.projection.as_slice() else {
                            return Err(no("a nested subquery not selecting one column"));
                        };
                        let nk = column_of(&nsd, pe)?.ok_or_else(|| no("a nested subquery selecting an expression"))?.1;
                        let oc = column_of(&inner, ie)?.ok_or_else(|| no("a nested IN of an expression"))?.1;
                        let key = nsd[0].want(nk);
                        let col = inner[0].want(oc);
                        let side = nsd.remove(0);
                        inner[0].semis.push(semi::Semi { col, anti: *nneg, not_in: *nneg, sub: semi::Sub { side, key, having: None }, set: Default::default(), cmp: None });
                        continue;
                    }
                    if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = &x {
                        // A name the inner table lacks is the outer's.
                        let (li, ri) = (column_of(&inner, left).ok().flatten(), column_of(&inner, right).ok().flatten());
                        let (lo, ro) = (column_of(&sides, left).ok().flatten(), column_of(&sides, right).ok().flatten());
                        let hit = match (li, ri, lo, ro) {
                            (Some(i), None, _, Some(o)) => Some((o, i.1)),
                            (None, Some(i), Some(o), _) => Some((o, i.1)),
                            _ => None,
                        };
                        if let Some(h) = hit {
                            if corr.replace(h).is_some() {
                                return Err(no("more than one correlation"));
                            }
                            continue;
                        }
                    }
                    if inner[0].dialect == Dialect::Other {
                        let pe = pexpr(&mut inner, 0, &x)?;
                        inner[0].local.push(pe);
                        if crate::ice_read::is_iceberg_url(&inner[0].url) {
                            inner[0].conj_src.push(x.clone());
                        }
                    } else {
                        let r = render_for(&inner, 0, &x)?;
                        inner[0].conj.push(r);
                        inner[0].conj_src.push(x.clone());
                    }
                }
                let (outer, ikey) = match (outer_e, corr) {
                    (None, Some((o, i))) => (o, i),
                    (None, None) => return Err(no("EXISTS with no equality to the outer table")),
                    (Some(e), None) => {
                        let o = column_of(&sides, e)?.ok_or_else(|| no("IN of an expression"))?;
                        let [SelectItem::UnnamedExpr(ie) | SelectItem::ExprWithAlias { expr: ie, .. }] = ss.projection.as_slice() else {
                            return Err(no("IN of a subquery not selecting one column"));
                        };
                        let i = column_of(&inner, ie)?.ok_or_else(|| no("IN of a subquery selecting an expression"))?;
                        (o, i.1)
                    }
                    (Some(_), Some(_)) => return Err(no("a correlated IN")),
                };
                for (sd, k) in [(&sides[outer.0], outer.1), (&inner[0], ikey)] {
                    if !matches!(sd.schema[k].kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64) {
                        return Err(no(&format!("{}.{} is not an integer key", sd.name, sd.schema[k].name)));
                    }
                }
                // GROUP BY the key HAVING agg op literal.
                let groups_by = group_list(&ss.group_by, &[])?;
                let having = match (&ss.having, groups_by.as_slice()) {
                    (None, []) => None,
                    (None, [g]) if column_of(&inner, g)?.is_some_and(|x| x.1 == ikey) => None,
                    (Some(Expr::BinaryOp { left, op, right }), [g]) if column_of(&inner, g)?.is_some_and(|x| x.1 == ikey) => {
                        let mut s0 = None;
                        let agg = aggregate(&mut inner, left, &mut s0)?.ok_or_else(|| no("HAVING not on an aggregate"))?;
                        let lit = match right.as_ref() {
                            Expr::Value(v) => match &v.value {
                                Value::Number(n, _) => number(n)?,
                                _ => return Err(no("HAVING against a non-number")),
                            },
                            _ => return Err(no("HAVING against an expression")),
                        };
                        if !matches!(op, BinaryOperator::Gt | BinaryOperator::GtEq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Eq | BinaryOperator::NotEq) {
                            return Err(no("HAVING with that comparison"));
                        }
                        Some(semi::Having { agg, op: op.clone(), lit })
                    }
                    _ => return Err(no("a GROUP BY other than its key, or a HAVING other than aggregate-compares-number")),
                };
                let cmp = match ne {
                    None => None,
                    Some((oc, ic, op)) => {
                        if oc.0 != outer.0 || having.is_some() {
                            return Err(no("a comparison with a table other than the correlated one, or beside a HAVING"));
                        }
                        for (sd, k) in [(&sides[oc.0], oc.1), (&inner[0], ic)] {
                            if !matches!(sd.schema[k].kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64) {
                                return Err(no(&format!("{}.{} compared with the outer table is not an integer", sd.name, sd.schema[k].name)));
                            }
                        }
                        Some((sides[oc.0].want(oc.1), inner[0].want(ic), op))
                    }
                };
                let key = inner[0].want(ikey);
                let col = sides[outer.0].want(outer.1);
                let side = inner.remove(0);
                sides[outer.0].semis.push(semi::Semi {
                    col,
                    anti: neg,
                    not_in: neg && outer_e.is_some(),
                    sub: semi::Sub { side, key, having },
                    set: Default::default(),
                    cmp,
                });
                continue;
            }
            let mut on = Vec::new();
            sides_of(&sides, &c, &mut on)?;
            match on.as_slice() {
                [s] if sides[*s].dialect == Dialect::Other => {
                    let pe = pexpr(&mut sides, *s, &c)?;
                    sides[*s].local.push(pe);
                    if crate::ice_read::is_iceberg_url(&sides[*s].url) {
                        sides[*s].conj_src.push(c.clone());
                    }
                }
                [s] => {
                    let r = render_for(&sides, *s, &c)?;
                    sides[*s].conj.push(r);
                    sides[*s].conj_src.push(c.clone());
                }
                [] => return Err(unsupported(format!("the WHERE condition {c}, which names no column"))),
                // An OR over the two tables of a join, each branch's
                // conditions one table's each: matched branch by branch.
                _ if n == 2 && star_tree.is_none() && {
                    let mut ds = Vec::new();
                    disjuncts(&c, &mut ds);
                    ds.len() > 1
                } => orx_raw.push(c.clone()),
                // Several tables: a filter of the groups, when every column
                // it names is grouped on (checked below).
                _ if star_tree.is_some() => residual_exprs.push(c.clone()),
                _ => return Err(unsupported(format!("the WHERE condition {c}, which names more than one table"))),
            }
        }
    }

    // GROUP BY: columns, by name or by SELECT ordinal.
    let group_exprs = gby.clone();
    let mut group_cols: Vec<(usize, usize)> = Vec::new();
    for e in &group_exprs {
        let mut c = column_of(&sides, e)?.ok_or_else(|| unsupported(format!("GROUP BY on the expression {e}")))?;
        if let Some(t) = &star_tree {
            if c.0 == 1 {
                // P's join key stands for B's (Q3's l_orderkey = o_orderkey);
                // P's other columns group at the probe.
                if c.1 == t.main.1 {
                    c = (0, t.main.0);
                }
            }
        }
        group_cols.push(c);
    }

    // P's join key stands for B's in a star plan, wherever it is named.
    let subst = |c: (usize, usize)| match &star_tree {
        Some(t) if c.0 == 1 && c.1 == t.main.1 => (0, t.main.0),
        _ => c,
    };
    // SELECT: group columns and aggregates.
    let mut agg_side = None;
    let mut aggs = Vec::new();
    let mut out = Vec::new();
    for (e, alias) in &items {
        let name = alias.clone().unwrap_or_else(|| e.to_string());
        if let Some(a) = aggregate(&mut sides, e, &mut agg_side)? {
            aggs.push(a);
            out.push((name, OutCol::Agg(aggs.len() - 1)));
            continue;
        }
        let col = column_of(&sides, e)?;
        if col.is_none() && matches!(e, Expr::BinaryOp { .. } | Expr::Nested(_) | Expr::UnaryOp { .. }) {
            let o = oexpr(&mut sides, e, &mut agg_side, &mut aggs)?;
            out.push((name, OutCol::Expr(o)));
            continue;
        }
        let c = subst(col.ok_or_else(|| unsupported(format!("the SELECT expression {e}")))?);
        let gi = group_cols
            .iter()
            .position(|g| *g == c)
            .ok_or_else(|| bad(format!("{e} is neither aggregated nor in GROUP BY")))?;
        let name = alias.clone().unwrap_or_else(|| sides[c.0].schema[c.1].name.clone());
        out.push((name, OutCol::Group(gi)));
    }
    if aggs.is_empty() {
        return Err(unsupported("a query without aggregates (v1 runs join + aggregate)"));
    }
    // HAVING: a conjunction of `aggregate op number`, filtered on the final
    // groups (`order_rows`) — a staged plan's grouping keeps only the groups
    // that pass (TPC-H Q11 10g seed: 2M groups, a few thousand kept).
    let mut having = Vec::new();
    if let Some(h) = &sel.having {
        let mut hc = Vec::new();
        conjuncts(h, &mut hc);
        for c in hc {
            let no = || unsupported(format!("the HAVING condition {c} (v1 takes aggregate op number)"));
            let Expr::BinaryOp { left, op, right } = &c else { return Err(no()) };
            let o = star::Op::of(op).ok_or_else(no)?;
            let (ae, le, o) = match (number_lit(left), number_lit(right)) {
                (None, Some(v)) => (left, v, o),
                (Some(v), None) => (right, v, o.flip()),
                _ => return Err(no()),
            };
            // The SELECT's own aggregate when it is the same (Q11's
            // `value`): one accumulator a group, not two.
            let same = items.iter().zip(&out).find_map(|((e, _), (_, oc))| match oc {
                OutCol::Agg(i) if e.to_string() == ae.to_string() => Some(*i),
                _ => None,
            });
            let i = match same {
                Some(i) => i,
                None => {
                    let a = aggregate(&mut sides, ae, &mut agg_side)?.ok_or_else(no)?;
                    aggs.push(a);
                    aggs.len() - 1
                }
            };
            if aggs[i].txt.is_some() || aggs[i].when.is_some() {
                return Err(unsupported(format!("the HAVING condition {c} (MIN/MAX of text, a date or a timestamp against a number)")));
            }
            having.push((i, o, le));
        }
    }
    // Each GROUP BY column's collation (before a star layout reorders sides).
    let gcoll: Vec<Coll> = group_cols.iter().map(|&(s, c)| Coll::of(&sides[s].schema[c])).collect();
    let gloc: Vec<Option<String>> = group_cols.iter().map(|&(s, c)| sides[s].schema[c].locale.clone()).collect();
    let gord: Vec<crate::read::TypeOrder> = group_cols.iter().map(|&(s, c)| sides[s].schema[c].tord.clone()).collect();
    let gname: Vec<String> = group_cols.iter().map(|&(s, c)| sides[s].schema[c].name.clone()).collect();
    let gsrc: Vec<Option<String>> = group_cols
        .iter()
        .map(|&(s, c)| match sides[s].dialect {
            Dialect::Pg | Dialect::My => Some(sides[s].url.clone()),
            // A stage table's pass-through column: its source's server.
            _ => sides[s].schema[c].origin.clone(),
        })
        .collect();
    let group_side = match (group_cols.first(), &star_tree) {
        (_, Some(_)) => 0,
        (Some(g), None) => g.0,
        (None, None) => {
            // A global aggregate: the build side is the one without the
            // aggregate arguments (COUNT(*) alone reads from the first).
            match (keys, agg_side) {
                (Some(_), Some(a)) => 1 - a,
                _ => 0,
            }
        }
    };
    if star_tree.is_none() && group_cols.iter().any(|g| g.0 != group_side) {
        return Err(unsupported("GROUP BY columns from both tables"));
    }
    if star_tree.is_some() && agg_side.is_some_and(|a| a != 1) {
        return Err(unsupported("aggregates over a joined dimension table (the aggregated table must be the one the rest hang on)"));
    }
    let agg_side = agg_side.unwrap_or(if keys.is_some() { 1 - group_side } else { group_side });
    if keys.is_some() && agg_side == group_side {
        return Err(unsupported(
            "aggregating the GROUP BY table's own columns across a join (v1 aggregates the other table)",
        ));
    }

    let mut order = Vec::new();
    let mut onull_explicit: Vec<Option<bool>> = Vec::new();
    if let Some(ob) = &q.order_by {
        let OrderByKind::Expressions(es) = &ob.kind else {
            return Err(unsupported("ORDER BY ALL"));
        };
        for o in es {
            let i = match &o.expr {
                Expr::Value(v) => match &v.value {
                    Value::Number(n, _) => n.parse::<usize>().ok().and_then(|i| i.checked_sub(1)),
                    _ => None,
                },
                e => {
                    let s = e.to_string();
                    // EXTRACT / date_trunc of a column: the virtual column the
                    // SELECT's same expression became (round P p9).
                    let mut ev = e.clone();
                    years_to_virtual(&mut sides, &mut ev)?;
                    let e = &ev;
                    out.iter().position(|(n, _)| n.eq_ignore_ascii_case(&s)).or_else(|| {
                        column_of(&sides, e).ok().flatten().map(subst).and_then(|c| {
                            out.iter().position(|(_, oc)| matches!(oc, OutCol::Group(g) if group_cols[*g] == c))
                        })
                    })
                }
            }
            .filter(|&i| i < out.len())
            .ok_or_else(|| unsupported(format!("ORDER BY {} (name an output column or its position)", o.expr)))?;
            order.push((i, o.options.asc != Some(false)));
            onull_explicit.push(o.options.nulls_first);
        }
    }
    // Where NULLs sort when the ORDER BY does not say (W1 round P): as the
    // column's source sorts them, lowest on MySQL (first ascending), highest
    // on Postgres (last ascending). An aggregate follows the table it reads;
    // an expression the Postgres default.
    let nlow: Vec<bool> = out
        .iter()
        .map(|(_, oc)| match oc {
            OutCol::Group(g) => {
                let (s, c) = group_cols[*g];
                sides[s].schema[c].nulls_low
            }
            OutCol::Agg(_) => sides.get(agg_side).is_some_and(|s| s.dialect == Dialect::My || s.schema.iter().any(|f| f.nulls_low)),
            OutCol::Expr(_) => false,
        })
        .collect();
    let onull: Vec<bool> = order
        .iter()
        .zip(&onull_explicit)
        .map(|(&(i, asc), e)| e.unwrap_or(if nlow[i] { asc } else { !asc }))
        .collect();
    let limit = match &q.limit {
        None => None,
        Some(Expr::Value(v)) => match &v.value {
            Value::Number(n, _) => Some(n.parse::<usize>().map_err(|_| bad(format!("LIMIT {n}")))?),
            _ => return Err(unsupported("a LIMIT that is not a number")),
        },
        Some(other) => return Err(unsupported(format!("LIMIT {other}"))),
    };
    // An OR over the build and probe tables: implied filters to each server
    // (the OR of its own branches' conditions, when every branch has one),
    // the build's conditions as flag bits, the probe's per row.
    let mut orx = Vec::new();
    if let Some(c) = orx_raw.first() {
        if orx_raw.len() > 1 {
            return Err(unsupported("more than one OR over both tables"));
        }
        let (bs, ps) = (group_side, agg_side);
        let mut ds = Vec::new();
        disjuncts(c, &mut ds);
        let mut per: Vec<(Vec<Expr>, Vec<Expr>)> = Vec::new();
        for d in &ds {
            let mut cs = Vec::new();
            conjuncts(d, &mut cs);
            let (mut b, mut pp) = (Vec::new(), Vec::new());
            for x in cs {
                let mut on = Vec::new();
                sides_of(&sides, &x, &mut on)?;
                match on.as_slice() {
                    [s1] if *s1 == bs => b.push(x),
                    [s1] if *s1 == ps => pp.push(x),
                    _ => return Err(unsupported(format!("the WHERE condition {c}: a branch's condition {x} names both tables"))),
                }
            }
            per.push((b, pp));
        }
        for (s0, pick) in [(bs, 0usize), (ps, 1)] {
            let all: Option<Vec<Expr>> = per.iter().map(|x| {
                let v = if pick == 0 { &x.0 } else { &x.1 };
                (!v.is_empty()).then(|| and_of(v.clone()))
            }).collect();
            if let Some(all) = all {
                let e = or_of(all);
                if sides[s0].dialect == Dialect::Other {
                    let pe = pexpr(&mut sides, s0, &e)?;
                    sides[s0].local.push(pe);
                    if crate::ice_read::is_iceberg_url(&sides[s0].url) {
                        sides[s0].conj_src.push(e);
                    }
                } else {
                    let r = render_for(&sides, s0, &e)?;
                    sides[s0].conj.push(r);
                    sides[s0].conj_src.push(e);
                }
            }
        }
        for (b, pp) in per {
            let bit = if b.is_empty() {
                None
            } else {
                let pe = pexpr(&mut sides, bs, &and_of(b))?;
                let bit = u32::try_from(sides[bs].flags.len()).ok().filter(|&x| x < 64).ok_or_else(|| unsupported("more than 64 OR branches"))?;
                sides[bs].flags.push(pe);
                Some(bit)
            };
            let probe = if pp.is_empty() { None } else { Some(pexpr(&mut sides, ps, &and_of(pp))?) };
            orx.push((bit, probe));
        }
    }
    // Conditions over several tables: on the GROUP BY columns only.
    let residual = if residual_exprs.is_empty() {
        None
    } else {
        let mut gside = Side {
            name: "__groups".into(),
            url: String::new(),
            table: String::new(),
            dialect: Dialect::Other,
            schema: group_cols
                .iter()
                .enumerate()
                .map(|(i, &(s, c))| ArrowField { name: format!("__g{i}"), kind: sides[s].schema[c].kind, nullable: true, rewritten: false, padded: sides[s].schema[c].padded, ci: sides[s].schema[c].ci, ai: sides[s].schema[c].ai, locale: sides[s].schema[c].locale.clone(), nulls_low: sides[s].schema[c].nulls_low, origin: sides[s].schema[c].origin.clone(), tord: sides[s].schema[c].tord.clone() })
                .collect(),
            read: Vec::new(),
            conj: Vec::new(),
            conj_src: Vec::new(),
            local: Vec::new(),
            computed: Vec::new(),
            whole: false,
            semis: Vec::new(),
            flags: Vec::new(),
            virt: Vec::new(),
            lookups: Vec::new(),
        };
        let mut preds = Vec::new();
        for e in &residual_exprs {
            let mut e2 = e.clone();
            let mut miss = None;
            let _ = sqlparser::ast::visit_expressions_mut(&mut e2, |x| {
                if matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    match column_of(&sides, x).ok().flatten().map(subst).and_then(|c| group_cols.iter().position(|g| *g == c)) {
                        Some(i) => *x = Expr::Identifier(Ident::new(format!("__g{i}"))),
                        None => miss = Some(x.to_string()),
                    }
                }
                std::ops::ControlFlow::<()>::Continue(())
            });
            if let Some(m) = miss {
                return Err(unsupported(format!("the WHERE condition {e}: it names several tables and {m}, which is not grouped on")));
            }
            preds.push(pexpr(std::slice::from_mut(&mut gside), 0, &e2)?);
        }
        let tys = gside.read.iter().map(|&c| kind_ty(gside.schema[c].kind)).collect();
        Some(Residual { preds, read: gside.read.clone(), tys })
    };
    // A CASE over the other table conditions on the build table only.
    for (i, sd) in sides.iter().enumerate() {
        // (A star plan's dimension may hold them too; its layout checks it
        // is one the probe reaches.)
        if !sd.flags.is_empty() && i != group_side && !(star_tree.is_some() && i >= 2) {
            return Err(unsupported(format!(
                "a CASE whose conditions name {} while it is not the GROUP BY (build) table",
                sd.name
            )));
        }
    }
    // Last: the star layout moves the dimensions out of `sides`.
    let (groups, star) = match &star_tree {
        None => (group_cols.iter().map(|&(s, c)| sides[s].want(c)).collect::<Vec<usize>>(), None),
        Some(t) => {
            // A GROUP BY column an ORDER BY before a LIMIT, or a condition
            // over the groups, needs is read with its rows; the rest of a
            // dimension's may be read late.
            let mut ordered: Vec<usize> = order.iter().filter_map(|&(i, _)| match out[i].1 {
                OutCol::Group(g) => Some(g),
                OutCol::Agg(_) | OutCol::Expr(_) => None,
            }).collect();
            if let Some(r) = &residual {
                ordered.extend(r.read.iter().copied());
            }
            let may_defer = |g: usize| limit.is_none() || !ordered.contains(&g);
            let st = star::layout(&mut sides, t, &group_cols, &may_defer)?;
            (Vec::new(), Some(st))
        }
    };
    // p20: a column held as its type's text form groups and orders only as
    // far as its class carries; anything past it is refused here, before
    // any read. A plain SELECT's GROUP BY every output (`GROUPS_EXACT`)
    // keeps rows apart that the source might call equal, never merges
    // them: only its ORDER BY keys need an order.
    let explicit = GROUPS_EXACT.try_with(|_| ()).is_err();
    for (g, t) in gord.iter().enumerate() {
        if explicit && !t.eq_ok() {
            return Err(type_refusal(&gname[g], t, TypeUse::Group));
        }
    }
    for &(c, _) in &order {
        if let OutCol::Group(g) = &out[c].1 {
            if !gord[*g].order_ok() {
                return Err(type_refusal(&gname[*g], &gord[*g], TypeUse::Order));
            }
        }
    }
    let key_groups = keys.is_some_and(|k| {
        let (bs, bk) = k.into_iter().find(|x| x.0 == group_side).expect("keyed");
        let bcol = sides[bs].read[bk];
        group_cols.iter().any(|&(s, c)| s == bs && c == bcol)
    });
    Ok(Plan { sides, keys, group_side, groups, agg_side, aggs, out, order, limit, star, key_groups, residual, orx, gcoll, gloc, gsrc, gord, nlow, onull, having })
}

/// `FROM (SELECT exprs AS a, … FROM … WHERE …) AS t` with no GROUP BY,
/// HAVING, DISTINCT, ORDER BY or LIMIT inside, as one SELECT: the outer
/// SELECT, WHERE and GROUP BY take the inner expressions for the derived
/// columns (an outer item keeps its name as an alias), the WHEREs are ANDed.
fn flatten(sel: &sqlparser::ast::Select) -> Result<Option<sqlparser::ast::Select>> {
    let [f] = sel.from.as_slice() else { return Ok(None) };
    let TableFactor::Derived { lateral, subquery, alias } = &f.relation else { return Ok(None) };
    let no = |w: &str| unsupported(format!("a derived table in FROM with {w}"));
    if *lateral || !f.joins.is_empty() {
        return Err(no("LATERAL or a join beside it"));
    }
    if subquery.with.is_some() || subquery.order_by.is_some() || subquery.limit.is_some() || subquery.offset.is_some() || subquery.fetch.is_some() || !subquery.limit_by.is_empty() {
        return Err(no("WITH, ORDER BY, LIMIT, OFFSET, FETCH or LIMIT BY"));
    }
    let SetExpr::Select(inner) = subquery.body.as_ref() else { return Err(no("a set operation")) };
    let grouped = !matches!(&inner.group_by, GroupByExpr::Expressions(es, _) if es.is_empty());
    if grouped || inner.having.is_some() || inner.distinct.is_some() {
        return Err(no("GROUP BY, HAVING or DISTINCT inside"));
    }
    let tname = alias.as_ref().map(|a| a.name.value.to_ascii_lowercase());
    let mut map: Vec<(String, Expr)> = Vec::new();
    for it in &inner.projection {
        let (name, e) = match it {
            SelectItem::ExprWithAlias { expr, alias } => (alias.value.clone(), expr.clone()),
            SelectItem::UnnamedExpr(e @ Expr::Identifier(i)) => (i.value.clone(), e.clone()),
            SelectItem::UnnamedExpr(e @ Expr::CompoundIdentifier(p)) => (p.last().map(|x| x.value.clone()).unwrap_or_default(), e.clone()),
            _ => return Err(no("a column that is neither named nor a column")),
        };
        map.push((name.to_ascii_lowercase(), e));
    }
    let look = |name: &str| map.iter().find(|m| m.0 == name.to_ascii_lowercase()).map(|m| m.1.clone());
    let rewrite = |e: &Expr| -> Expr {
        let mut e = e.clone();
        let _ = sqlparser::ast::visit_expressions_mut(&mut e, |x| {
            let hit = match x {
                Expr::Identifier(i) => look(&i.value),
                Expr::CompoundIdentifier(p) if p.len() == 2 && tname.as_deref() == Some(&p[0].value.to_ascii_lowercase()) => look(&p[1].value),
                _ => None,
            };
            if let Some(h) = hit {
                *x = Expr::Nested(Box::new(h));
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        e
    };
    let mut out = (**inner).clone();
    out.projection = sel
        .projection
        .iter()
        .map(|it| match it {
            SelectItem::UnnamedExpr(e @ Expr::Identifier(i)) => SelectItem::ExprWithAlias { expr: rewrite(e), alias: i.clone() },
            SelectItem::UnnamedExpr(e) => SelectItem::UnnamedExpr(rewrite(e)),
            SelectItem::ExprWithAlias { expr, alias } => SelectItem::ExprWithAlias { expr: rewrite(expr), alias: alias.clone() },
            other => other.clone(),
        })
        .collect();
    out.selection = match (&inner.selection, &sel.selection) {
        (a, None) => a.clone(),
        (None, Some(b)) => Some(rewrite(b)),
        (Some(a), Some(b)) => Some(Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(a.clone()))), op: BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(rewrite(b)))) }),
    };
    out.group_by = match &sel.group_by {
        GroupByExpr::Expressions(es, m) => GroupByExpr::Expressions(es.iter().map(|e| rewrite(e)).collect(), m.clone()),
        other => other.clone(),
    };
    out.having = sel.having.as_ref().map(|h| rewrite(h));
    Ok(Some(out))
}

/// `EXTRACT(YEAR FROM col)` of a date or timestamp column → a virtual
/// column of col's table (computed as its rows arrive), named by col.
fn years_to_virtual(sides: &mut [Side], e: &mut Expr) -> Result<()> {
    let mut err = None;
    let _ = sqlparser::ast::visit_expressions_mut(e, |x| {
        // SUBSTRING(col FROM a FOR b), a and b integer literals: a virtual
        // text column of col's table (TPC-H Q22's country code).
        if let Expr::Substring { expr, substring_from, substring_for, .. } = x {
            let int = |e: &Option<Box<Expr>>| -> std::result::Result<Option<i64>, ()> {
                match e.as_deref() {
                    None => Ok(None),
                    Some(e) => match lit(e) {
                        Some(Lit::Num(v)) if v.fract() == 0.0 && v.abs() < 1e9 => Ok(Some(v as i64)),
                        _ => Err(()),
                    },
                }
            };
            let (Ok(from), Ok(len)) = (int(substring_from), int(substring_for)) else {
                err = Some(unsupported("SUBSTRING with a start or length that is not an integer literal"));
                return std::ops::ControlFlow::Break(());
            };
            let c = match column_of(sides, expr) {
                Ok(Some(c)) => c,
                Ok(None) => {
                    err = Some(unsupported("SUBSTRING of an expression (a column only)"));
                    return std::ops::ControlFlow::Break(());
                }
                Err(e) => {
                    err = Some(e);
                    return std::ops::ControlFlow::Break(());
                }
            };
            let side = &mut sides[c.0];
            let base = side.schema[c.1].clone();
            if base.kind != ArrowKind::Utf8 {
                err = Some(unsupported(format!("SUBSTRING of the {:?} column {}", base.kind, base.name)));
                return std::ops::ControlFlow::Break(());
            }
            let from = from.unwrap_or(1);
            let name = format!("__substr_{}_{}_{}", base.name, from, len.map_or("end".to_string(), |l| l.to_string()));
            if !side.schema.iter().any(|f| f.name == name) {
                side.schema.push(ArrowField { name: name.clone(), kind: ArrowKind::Utf8, nullable: true, rewritten: false, padded: base.padded, ci: base.ci, ai: base.ai, locale: base.locale.clone(), nulls_low: base.nulls_low, origin: base.origin.clone(), tord: base.tord.clone() });
                let vi = side.schema.len() - 1;
                side.virt.push((vi, c.1, Virt::Substr(from, len)));
                side.want(c.1);
            }
            *x = Expr::CompoundIdentifier(vec![Ident::new(side.name.clone()), Ident::new(name)]);
            return std::ops::ControlFlow::Continue(());
        }
        // EXTRACT(field FROM col) and date_trunc('unit', col) of a date or
        // timestamp column: a virtual column of col's table (round P p9,
        // L13a; YEAR since W1). Postgres's fields; a timestamp with time
        // zone only where the source's default zone is UTC (checked once
        // planned: `tz_check`).
        let dt: Option<(DPart, bool, &Expr)> = match &*x {
            Expr::Extract { field, expr, .. } => match DPart::of(&field.to_string()) {
                Some(p) => Some((p, false, &**expr)),
                None => {
                    err = Some(unsupported(format!(
                        "EXTRACT({field}) (YEAR, QUARTER, MONTH, WEEK, DAY, DOW, ISODOW, DOY, HOUR, MINUTE)"
                    )));
                    return std::ops::ControlFlow::Break(());
                }
            },
            Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("date_trunc") => {
                let args: Vec<&Expr> = match &f.args {
                    FunctionArguments::List(l) if l.duplicate_treatment.is_none() && l.clauses.is_empty() => l
                        .args
                        .iter()
                        .filter_map(|a| match a {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                            _ => None,
                        })
                        .collect(),
                    _ => Vec::new(),
                };
                let unit = match args.first().and_then(|e| lit(e)) {
                    Some(Lit::Str(u)) if args.len() == 2 => DPart::of(&u).filter(|u| {
                        matches!(u, DPart::Year | DPart::Quarter | DPart::Month | DPart::Week | DPart::Day | DPart::Hour | DPart::Minute)
                    }),
                    _ => None,
                };
                match unit {
                    Some(u) => Some((u, true, args[1])),
                    None => {
                        err = Some(unsupported(format!(
                            "{x} (date_trunc takes a unit literal — year, quarter, month, week, day, hour, minute — and a column)"
                        )));
                        return std::ops::ControlFlow::Break(());
                    }
                }
            }
            _ => None,
        };
        if let Some((part, trunc, expr)) = dt {
            let what = if trunc { "date_trunc" } else { "EXTRACT" };
            let c = match column_of(sides, expr) {
                Ok(Some(c)) => c,
                Ok(None) => {
                    err = Some(unsupported(format!("{what} of an expression (a column only)")));
                    return std::ops::ControlFlow::Break(());
                }
                Err(e) => {
                    err = Some(e);
                    return std::ops::ControlFlow::Break(());
                }
            };
            let side = &mut sides[c.0];
            let base = side.schema[c.1].clone();
            // A MySQL column's field is MySQL's (round P p9): WEEK is
            // WEEK(d, 0); DOW, ISODOW and DOY are not MySQL's EXTRACT fields
            // and date_trunc is not MySQL's, so its week (Monday-start, as
            // Postgres has it) is not guessed: refused by name.
            let part = match (side.dialect == Dialect::My, trunc, part) {
                (true, false, DPart::Week) => DPart::MyWeek,
                (true, false, DPart::Dow | DPart::Isodow | DPart::Doy) => {
                    err = Some(unsupported(format!(
                        "EXTRACT({part:?}) of the MySQL column {}.{}: MySQL's EXTRACT has no {part:?} field (DAYOFWEEK(), \
                         WEEKDAY() and DAYOFYEAR() are its functions); group on them through a view in the source",
                        side.name, base.name
                    )));
                    return std::ops::ControlFlow::Break(());
                }
                (true, true, DPart::Week) => {
                    err = Some(unsupported(format!(
                        "date_trunc('week', …) of the MySQL column {}.{}: MySQL has no date_trunc, and its weeks start \
                         on Sunday or Monday by mode; group on a week start computed in a view in the source",
                        side.name, base.name
                    )));
                    return std::ops::ControlFlow::Break(());
                }
                (_, _, p) => p,
            };
            let ts = matches!(base.kind, ArrowKind::TimestampUtc | ArrowKind::TimestampNaive);
            if !ts && base.kind != ArrowKind::Date32 {
                err = Some(unsupported(format!("{what}({part:?}) of the {:?} column {}", base.kind, base.name)));
                return std::ops::ControlFlow::Break(());
            }
            if !ts && part.time_of_day() {
                err = Some(unsupported(format!("{what}({part:?}) of the date column {} (a date has no time of day)", base.name)));
                return std::ops::ControlFlow::Break(());
            }
            let (name, kind, how) = match (trunc, part) {
                (false, DPart::Year) => (format!("__year_{}", base.name), ArrowKind::Int32, Virt::Year),
                (false, p) => (format!("__part_{p:?}_{}", base.name).to_ascii_lowercase(), ArrowKind::Int32, Virt::Part(p)),
                (true, p) => (format!("__trunc_{p:?}_{}", base.name).to_ascii_lowercase(), base.kind, Virt::Trunc(p)),
            };
            if !side.schema.iter().any(|f| f.name == name) {
                side.schema.push(ArrowField { name: name.clone(), kind, nullable: true, rewritten: false, padded: false, ci: false, ai: false, locale: None, nulls_low: base.nulls_low, origin: None, tord: Default::default() });
                let vi = side.schema.len() - 1;
                side.virt.push((vi, c.1, how));
                side.want(c.1);
            }
            *x = Expr::CompoundIdentifier(vec![Ident::new(side.name.clone()), Ident::new(name)]);
        }
        std::ops::ControlFlow::Continue(())
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// One table's filters an OR over several tables implies (what DuckDB and
/// Postgres derive too): when every disjunct holds conjuncts of table t
/// alone, t's rows must pass the OR of those, whatever the other tables
/// hold. TPC-H Q7's `(n1 = FRANCE AND n2 = GERMANY) OR (n1 = GERMANY AND
/// n2 = FRANCE)` implies `n1 IN (FRANCE, GERMANY)` and the same of n2, so
/// 2 of 25 nations' suppliers and customers join, not all of them. The OR
/// itself still decides each row: an implied filter only drops rows it
/// would drop (a row it rejects fails every disjunct), and it is an ordinary
/// filter of one table, pushed to that table's server like any other.
fn implied_filters(sides: &[Side], pool: &[Expr]) -> Result<Vec<Expr>> {
    let mut out = Vec::new();
    for c in pool {
        let mut ds = Vec::new();
        disjuncts(c, &mut ds);
        if ds.len() < 2 {
            continue;
        }
        let mut all = Vec::new();
        sides_of(sides, c, &mut all)?;
        if all.len() < 2 {
            continue;
        }
        for &t in &all {
            let mut arms = Vec::new();
            for d in &ds {
                let mut cs = Vec::new();
                conjuncts(d, &mut cs);
                let mut mine = Vec::new();
                for x in cs {
                    let mut o = Vec::new();
                    sides_of(sides, &x, &mut o)?;
                    if o == [t] {
                        mine.push(x);
                    }
                }
                if mine.is_empty() {
                    break;
                }
                arms.push(and_of(mine));
            }
            if arms.len() == ds.len() {
                out.push(or_of(arms));
            }
        }
    }
    Ok(out)
}

/// The disjuncts of an OR (an OR inside parentheses too).
fn disjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::Or, right } => {
            disjuncts(left, out);
            disjuncts(right, out);
        }
        Expr::Nested(x) if matches!(x.as_ref(), Expr::BinaryOp { op: BinaryOperator::Or, .. }) => disjuncts(x, out),
        other => out.push(other.clone()),
    }
}

fn and_of(mut v: Vec<Expr>) -> Expr {
    let first = v.remove(0);
    v.into_iter().fold(first, |a, b| Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(a))), op: BinaryOperator::And, right: Box::new(Expr::Nested(Box::new(b))) })
}

fn or_of(mut v: Vec<Expr>) -> Expr {
    let first = v.remove(0);
    v.into_iter().fold(first, |a, b| Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(a))), op: BinaryOperator::Or, right: Box::new(Expr::Nested(Box::new(b))) })
}

/// The GROUP BY expressions, an ordinal read as the SELECT item it names.
fn group_list(g: &GroupByExpr, items: &[(Expr, Option<String>)]) -> Result<Vec<Expr>> {
    let es = match g {
        GroupByExpr::Expressions(es, mods) if mods.is_empty() => es,
        GroupByExpr::Expressions(..) | GroupByExpr::All(..) => return Err(unsupported("GROUP BY ALL or GROUP BY modifiers")),
    };
    es.iter()
        .map(|g| match g {
            Expr::Value(v) => match &v.value {
                Value::Number(n, _) => {
                    let i: usize = n.parse().map_err(|_| bad(format!("GROUP BY {n}")))?;
                    items.get(i.wrapping_sub(1)).map(|x| x.0.clone()).ok_or_else(|| bad(format!("GROUP BY {i} is past the SELECT list")))
                }
                _ => Err(unsupported(format!("GROUP BY {g}"))),
            },
            // A SELECT alias names its item (`GROUP BY y` of `… AS y`).
            Expr::Identifier(i) => Ok(items
                .iter()
                .find(|(_, a)| a.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(&i.value)))
                .map(|(e, _)| e.clone())
                .unwrap_or_else(|| g.clone())),
            other => Ok(other.clone()),
        })
        .collect()
}

fn quote(d: Dialect, name: &str) -> String {
    name.split('.')
        .map(|p| match d {
            Dialect::Pg => format!("\"{}\"", p.replace('"', "\"\"")),
            Dialect::My | Dialect::Other => format!("`{}`", p.replace('`', "``")),
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Unfiltered MIN/MAX of a side's join key, asked of its own server.
/// What a side's key range is known to be.
#[derive(Clone, Copy, Debug)]
enum Kr {
    Empty,
    Known(i64, i64),
    /// A source with no SQL server: nothing to ask.
    Unknown,
}

fn intersect(a: Kr, b: Kr) -> Kr {
    match (a, b) {
        (Kr::Empty, _) | (_, Kr::Empty) => Kr::Empty,
        (Kr::Known(a0, a1), Kr::Known(b0, b1)) => {
            if a0.max(b0) > a1.min(b1) {
                Kr::Empty
            } else {
                Kr::Known(a0.max(b0), a1.min(b1))
            }
        }
        (Kr::Known(x, y), Kr::Unknown) | (Kr::Unknown, Kr::Known(x, y)) => Kr::Known(x, y),
        (Kr::Unknown, Kr::Unknown) => Kr::Unknown,
    }
}

/// Extract exact integer literal bounds on `key_col` from parsed single-side
/// WHERE conjuncts (`=`, `<=`, `<`, `>=`, `>`, `BETWEEN`). Returns `None` if
/// the conjuncts are contradictory (`lo > hi`), else `Some((min, max))`.
fn key_bounds_from_conj(conjs: &[Expr], key_col: &str) -> Option<(Option<i64>, Option<i64>)> {
    fn strip_nested(mut e: &Expr) -> &Expr {
        while let Expr::Nested(inner) = e {
            e = inner;
        }
        e
    }
    fn matches_col(e: &Expr, col: &str) -> bool {
        match strip_nested(e) {
            Expr::Identifier(id) => id.value.eq_ignore_ascii_case(col),
            Expr::CompoundIdentifier(parts) => {
                parts.last().is_some_and(|id| id.value.eq_ignore_ascii_case(col))
            }
            _ => false,
        }
    }
    fn int_lit(e: &Expr) -> Option<i64> {
        match strip_nested(e) {
            Expr::Value(v) => match &v.value {
                Value::Number(s, _) => s.parse::<i64>().ok(),
                _ => None,
            },
            Expr::UnaryOp { op: UnaryOperator::Minus, expr } => match strip_nested(expr) {
                Expr::Value(v) => match &v.value {
                    Value::Number(s, _) if s == "9223372036854775808" => Some(i64::MIN),
                    _ => int_lit(expr)?.checked_neg(),
                },
                _ => int_lit(expr)?.checked_neg(),
            },
            Expr::UnaryOp { op: UnaryOperator::Plus, expr } => int_lit(expr),
            _ => None,
        }
    }
    fn visit(e: &Expr, col: &str, lo: &mut Option<i64>, hi: &mut Option<i64>, empty: &mut bool) {
        let mut set_lo = |v: i64| *lo = Some(lo.map_or(v, |cur| cur.max(v)));
        let mut set_hi = |v: i64| *hi = Some(hi.map_or(v, |cur| cur.min(v)));
        match strip_nested(e) {
            Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                visit(left, col, lo, hi, empty);
                visit(right, col, lo, hi, empty);
            }
            Expr::BinaryOp { left, op, right } => {
                if matches_col(left, col) {
                    if let Some(v) = int_lit(right) {
                        match op {
                            BinaryOperator::Eq => {
                                set_lo(v);
                                set_hi(v);
                            }
                            BinaryOperator::LtEq => set_hi(v),
                            BinaryOperator::Lt => match v.checked_sub(1) {
                                Some(u) => set_hi(u),
                                None => *empty = true,
                            },
                            BinaryOperator::GtEq => set_lo(v),
                            BinaryOperator::Gt => match v.checked_add(1) {
                                Some(u) => set_lo(u),
                                None => *empty = true,
                            },
                            _ => {}
                        }
                    }
                } else if matches_col(right, col) {
                    if let Some(v) = int_lit(left) {
                        match op {
                            BinaryOperator::Eq => {
                                set_lo(v);
                                set_hi(v);
                            }
                            BinaryOperator::GtEq => set_hi(v),
                            BinaryOperator::Gt => match v.checked_sub(1) {
                                Some(u) => set_hi(u),
                                None => *empty = true,
                            },
                            BinaryOperator::LtEq => set_lo(v),
                            BinaryOperator::Lt => match v.checked_add(1) {
                                Some(u) => set_lo(u),
                                None => *empty = true,
                            },
                            _ => {}
                        }
                    }
                }
            }
            Expr::Between { expr, negated: false, low, high } if matches_col(expr, col) => {
                if let Some(a) = int_lit(low) {
                    set_lo(a);
                }
                if let Some(b) = int_lit(high) {
                    set_hi(b);
                }
            }
            _ => {}
        }
    }
    let (mut lo, mut hi, mut empty) = (None, None, false);
    for c in conjs {
        visit(c, key_col, &mut lo, &mut hi, &mut empty);
    }
    if empty || matches!((lo, hi), (Some(a), Some(b)) if a > b) {
        return None;
    }
    Some((lo, hi))
}

fn merge_key_bounds(
    a: Option<(Option<i64>, Option<i64>)>,
    b: Option<(Option<i64>, Option<i64>)>,
) -> Option<(Option<i64>, Option<i64>)> {
    let ((al, ah), (bl, bh)) = (a?, b?);
    let lo = match (al, bl) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (x, y) => x.or(y),
    };
    let hi = match (ah, bh) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    };
    if matches!((lo, hi), (Some(x), Some(y)) if x > y) {
        None
    } else {
        Some((lo, hi))
    }
}

fn clamp_kr(kr: Kr, bounds: Option<(Option<i64>, Option<i64>)>) -> Kr {
    let Some((lo, hi)) = bounds else {
        return Kr::Empty;
    };
    match kr {
        Kr::Known(mut a, mut b) => {
            if let Some(l) = lo {
                a = a.max(l);
            }
            if let Some(h) = hi {
                b = b.min(h);
            }
            if a > b {
                Kr::Empty
            } else {
                Kr::Known(a, b)
            }
        }
        other => other,
    }
}

/// Whether an index leads with `col` on the side's table (its MIN/MAX is
/// then a lookup, not a scan). Unknown is `false`.
pub(crate) async fn key_indexed(side: &Side, col: &str) -> bool {
    let t = side.table.rsplit('.').next().unwrap_or(&side.table).trim_matches(|c| c == '"' || c == '`').to_string();
    match side.dialect {
        Dialect::Pg => {
            let src = if is_serial_capped() {
                crate::source::postgres::PgSource::connect(&side.url, 1).await
            } else {
                crate::source::postgres::PgSource::connect_shared(&side.url).await
            };
            let Ok(src) = src else { return false };
            sqlx::query_scalar::<_, bool>(
                // A valid, whole-table btree led by the column: what a range
                // read can use (not a partial, invalid or hash index).
                "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid \
                   AND a.attnum = i.indkey[0] JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am m ON m.oid = c.relam \
                   WHERE i.indrelid = $1::regclass AND a.attname = $2 AND i.indisvalid AND i.indpred IS NULL \
                   AND m.amname = 'btree')",
            )
            .bind(quote(Dialect::Pg, &side.table))
            .bind(col)
            .fetch_one(src.pool())
            .await
            .unwrap_or(false)
        }
        Dialect::My => {
            let src = if is_serial_capped() {
                crate::source::mysql::MySqlSource::connect(&side.url, 1).await
            } else {
                crate::source::mysql::MySqlSource::connect_shared(&side.url).await
            };
            let Ok(src) = src else { return false };
            sqlx::query_scalar::<_, i64>(
                // A whole-column BTREE led by it (not a prefix or a hash one).
                "SELECT COUNT(*) FROM information_schema.STATISTICS \
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ? AND SEQ_IN_INDEX = 1 \
                 AND SUB_PART IS NULL AND INDEX_TYPE = 'BTREE'",
            )
            .bind(&t)
            .bind(col)
            .fetch_one(src.pool())
            .await
            .is_ok_and(|n| n > 0)
        }
        Dialect::Other => false,
    }
}

async fn key_range(side: &Side, col: &str) -> Result<Kr> {
    Ok(key_range_of(
        side.dialect,
        side.name.clone(),
        side.url.clone(),
        side.table.clone(),
        col.to_string(),
        sql_deadline(),
    )
    .await?
    .0)
}

/// [`key_range`] on owned names, so it can run as its own task, with the
/// per-page-range answers when the range was asked in parts.
/// B225: `dl` is passed explicitly because `tokio::spawn` does not inherit
/// `SQL_DEADLINE` task-locals.
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn key_range_of(
    dialect: Dialect,
    name: String,
    url: String,
    table: String,
    col: String,
    dl: Option<std::time::Instant>,
) -> Result<(Kr, Vec<Part>)> {
    // A server that answered the first connect but has no room for the
    // probe's others yet is waited for, up to `ACQUIRE_WAIT`, then named
    // (W1 round P, L4).
    let t0 = std::time::Instant::now();
    let mut noted = false;
    let mut conns = serial_cap().map_or(KEY_RANGE_PARTS, |c| c.clamp(1, KEY_RANGE_PARTS));
    loop {
        match key_range_once(dialect, name.clone(), url.clone(), table.clone(), col.clone(), conns, dl).await {
            Err(e) if e.to_string().contains(KR_POOL_WAIT) && t0.elapsed() < crate::source::ACQUIRE_WAIT => {
                // Fewer connections next time: a probe that asks for eight
                // where the server (or the role) has room for fewer kept
                // opening the ones it could not get (sqlx retries the connect
                // until its own wait ends) while its parts already held the
                // others: with two sides probed at once it never finished
                // (round P p2, e2e_sql_pool_wait). Its parts share what it gets.
                conns = (conns / 2).max(1);
                // With a jitter, so statements that gave back at once do not
                // all ask again at once.
                let jitter = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos()) % 1500;
                tokio::time::sleep(std::time::Duration::from_millis(500 + u64::from(jitter))).await;
                if !noted {
                    noted = true;
                    crate::progress::note(&format!(
                        "sql: key range of {name}: its server has no connection free yet; waiting (up to {} s)",
                        crate::source::ACQUIRE_WAIT.as_secs()
                    ));
                }
            }
            Err(e) if e.to_string().contains(KR_POOL_WAIT) => {
                return Err(Error::Transfer(format!(
                    "sql: key range of {name}: no connection to its server within {} s: the server kept \
                     refusing new connections (its max_connections, or the role's CONNECTION LIMIT, in use) \
                     or this process was too busy to open one; run fewer statements at once or raise the \
                     server's limit",
                    t0.elapsed().as_secs()
                )))
            }
            r => return r,
        }
    }
}

/// Marks a key-range probe that found no connection within the pool's wait.
const KR_POOL_WAIT: &str = "no connection within the pool's wait";

async fn key_range_once(
    dialect: Dialect,
    name: String,
    url: String,
    table: String,
    col: String,
    conns: usize,
    dl: Option<std::time::Instant>,
) -> Result<(Kr, Vec<Part>)> {
    let mut parts_out: Vec<Part> = Vec::new();
    struct S<'a> {
        dialect: Dialect,
        name: &'a str,
        url: &'a str,
        table: &'a str,
    }
    let side = S { dialect, name: &name, url: &url, table: &table };
    let col = col.as_str();
    if side.dialect == Dialect::Other {
        if mem::is_mem(side.url) {
            if let Some(kr) = mem::key_range(side.url, side.table, col) {
                return Ok((kr, Vec::new()));
            }
        }
        if crate::ice_read::is_iceberg_url(side.url) {
            return Ok(match crate::ice_read::key_range(side.url, side.table, col).await? {
                Some((Some(a), Some(b))) if a <= b => (Kr::Known(a, b), Vec::new()),
                Some((None, None)) => (Kr::Empty, Vec::new()),
                _ => (Kr::Unknown, Vec::new()),
            });
        }
        return Ok((Kr::Unknown, Vec::new()));
    }
    let sql = format!(
        "SELECT CAST(MIN({c}) AS {t}), CAST(MAX({c}) AS {t}) FROM {tb}",
        c = quote(side.dialect, col),
        t = if side.dialect == Dialect::Pg { "BIGINT" } else { "SIGNED" },
        tb = quote(side.dialect, &side.table)
    );
    let row: (Option<i64>, Option<i64>) = match side.dialect {
        Dialect::Pg => {
            let want = conns.clamp(1, KEY_RANGE_PARTS);
            let busy = || Error::Transfer(format!("sql: key range of {}: {KR_POOL_WAIT}", side.name));
            // Probe `pg_index` on 1 single connection FIRST (reusing the warm
            // shared control pool when not under a tight role cap) — never dial
            // 8 parallel SCRAM-SHA-256 connections for an indexed key!
            let src1 = if is_serial_capped() {
                match crate::source::postgres::PgSource::connect(&side.url, 1).await {
                    Err(Error::Connect(m)) if m.contains(crate::source::postgres::NO_CONNECTION) => return Err(busy()),
                    r => r?,
                }
            } else {
                match crate::source::postgres::PgSource::connect_shared(&side.url).await {
                    Err(Error::Connect(m)) if m.contains(crate::source::postgres::NO_CONNECTION) => return Err(busy()),
                    r => r?,
                }
            }
            .with_source_deadline(dl);
            let tb = quote(Dialect::Pg, &side.table);
            let probe: Option<(bool, i32, i64)> = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid \
                   AND a.attnum = i.indkey[0] WHERE i.indrelid = $1::regclass AND a.attname = $2), \
                 current_setting('server_version_num')::int4, \
                 (pg_relation_size($1::regclass) / current_setting('block_size')::int8)::int8",
            )
            .bind(&tb)
            .bind(col)
            .fetch_optional(src1.pool())
            .await
            .ok()
            .flatten();
            match probe {
                Some((false, ver, pages)) if ver >= 140_000 && pages >= 1024 && !is_serial_capped() => {
                    let (clean_url, snap) = split_pg_snap_url(side.url);
                    let n = KEY_RANGE_PARTS as i64;
                    let bounds: Vec<(i64, Option<i64>)> = (0..n).map(|i| (pages * i / n, (i < n - 1).then(|| pages * (i + 1) / n))).collect();
                    let parts = bounds.iter().map(|&(a, b)| {
                        let upper = b.map(|b| format!(" AND ctid < '({b},0)'::tid")).unwrap_or_default();
                        let q = format!("{sql} WHERE ctid >= '({a},0)'::tid{upper}");
                        let u = clean_url.clone();
                        let sn = snap.clone();
                        async move {
                            let (mut ws, from_pool) = crate::wire::walsender::Walsender::connect_read_pooled(&u)
                                .await
                                .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
                            async fn run_pg_minmax(
                                ws: &mut crate::wire::walsender::Walsender,
                                q: &str,
                                sn: &Option<String>,
                                dl: Option<std::time::Instant>,
                            ) -> Result<Vec<Vec<Option<String>>>> {
                                let rem_ms = match dl {
                                    Some(d) => Some(crate::read::remaining_timeout_ms(d)?),
                                    None => None,
                                };
                                let need_tx = sn.is_some() || rem_ms.is_some();
                                let full_q = if need_tx {
                                    let mut s = match sn {
                                        Some(snap) => format!(
                                            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{}'",
                                            snap.replace('\'', "''")
                                        ),
                                        None => "BEGIN READ ONLY".to_string(),
                                    };
                                    if let Some(ms) = rem_ms {
                                        s.push_str("; ");
                                        s.push_str(&crate::source::postgres::pg_local_timeout_sql(ms));
                                    }
                                    s.push_str("; ");
                                    s.push_str(q);
                                    s
                                } else {
                                    q.to_string()
                                };
                                let rows = ws.simple_query(&full_q).await?;
                                if need_tx {
                                    let _ = ws.simple_query("COMMIT").await;
                                }
                                Ok(rows)
                            }
                            let rows = match run_pg_minmax(&mut ws, &q, &sn, dl).await {
                                Ok(r) => r,
                                Err(_) if from_pool => {
                                    let mut fresh = crate::wire::walsender::Walsender::connect_read(&u)
                                        .await
                                        .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
                                    let _ = fresh.simple_query("SET jit = off").await;
                                    ws = fresh;
                                    run_pg_minmax(&mut ws, &q, &sn, dl)
                                        .await
                                        .map_err(|e| sqlx::Error::Protocol(e.to_string()))?
                                }
                                Err(e) => return Err(sqlx::Error::Protocol(e.to_string())),
                            };
                            ws.return_read_pooled(&u);
                            let r = rows.last();
                            let lo = r.and_then(|v| v.first()).and_then(|o| o.as_deref()).and_then(|s| s.parse::<i64>().ok());
                            let hi = r.and_then(|v| v.get(1)).and_then(|o| o.as_deref()).and_then(|s| s.parse::<i64>().ok());
                            Ok::<(Option<i64>, Option<i64>), sqlx::Error>((lo, hi))
                        }
                    });
                    futures::future::try_join_all(parts).await.map(|rs| {
                        for (&pg, &(a, b)) in bounds.iter().zip(&rs) {
                            parts_out.push(Part { pages: pg, keys: a.zip(b) });
                        }
                        rs.into_iter().fold((None, None), |(lo, hi): (Option<i64>, Option<i64>), (a, b)| {
                            (lo.into_iter().chain(a).min(), hi.into_iter().chain(b).max())
                        })
                    })
                }
                Some((false, ver, pages)) if ver >= 140_000 && pages >= 1024 => {
                    let src = match crate::source::postgres::PgSource::connect(&side.url, want).await {
                        Err(Error::Connect(m)) if m.contains(crate::source::postgres::NO_CONNECTION) => return Err(busy()),
                        r => r?,
                    }
                    .with_source_deadline(dl);
                    let pool = src.pool();
                    {
                        let mut held = Vec::with_capacity(want);
                        for _ in 0..want {
                            match tokio::time::timeout(std::time::Duration::from_secs(3), pool.acquire()).await {
                                Ok(Ok(c)) => held.push(c),
                                _ => break,
                            }
                        }
                        if held.len() < want {
                            drop(held);
                            pool.close().await;
                            return Err(busy());
                        }
                    }
                    let n = KEY_RANGE_PARTS as i64;
                    let bounds: Vec<(i64, Option<i64>)> = (0..n).map(|i| (pages * i / n, (i < n - 1).then(|| pages * (i + 1) / n))).collect();
                    let parts = bounds.iter().map(|&(a, b)| {
                        let upper = b.map(|b| format!(" AND ctid < '({b},0)'::tid")).unwrap_or_default();
                        let q = format!("{sql} WHERE ctid >= '({a},0)'::tid{upper}");
                        let src = &src;
                        async move { src.fetch_one_pinned::<(Option<i64>, Option<i64>)>(&q).await }
                    });
                    futures::future::try_join_all(parts).await.map(|rs| {
                        for (&pg, &(a, b)) in bounds.iter().zip(&rs) {
                            parts_out.push(Part { pages: pg, keys: a.zip(b) });
                        }
                        rs.into_iter().fold((None, None), |(lo, hi): (Option<i64>, Option<i64>), (a, b)| {
                            (lo.into_iter().chain(a).min(), hi.into_iter().chain(b).max())
                        })
                    })
                }
                _ => src1.fetch_one_pinned(&sql).await,
            }
        }
        Dialect::My => {
            if dl.is_some() {
                let src = crate::source::mysql::MySqlSource::connect(&side.url, 1).await?;
                let mut conn = src
                    .pool()
                    .acquire()
                    .await
                    .map_err(|e| Error::Transfer(format!("sql: key range of {}: {e}", side.name)))?;
                let md = crate::source::mysql::probe_mysql_is_mariadb(&mut conn).await;
                let set = crate::source::mysql::apply_mysql_sqlx_timeout(&mut conn, md, dl).await?;
                let res = sqlx::query_as(&sql).fetch_one(&mut *conn).await;
                if set {
                    use sqlx::Executor as _;
                    let _ = conn
                        .execute(crate::source::mysql::mysql_restore_timeout_sql(md))
                        .await;
                }
                res
            } else {
                let src = if is_serial_capped() {
                    crate::source::mysql::MySqlSource::connect(&side.url, 1).await?
                } else {
                    crate::source::mysql::MySqlSource::connect_shared(&side.url).await?
                };
                sqlx::query_as(&sql).fetch_one(src.pool()).await
            }
        }
        Dialect::Other => unreachable!("answered above"),
    }
    .map_err(|e| match e {
        // The server stayed full (`too many clients`, which the pool retries
        // without saying so) or the process gave the connect no turn, for the
        // whole wait (W1 round P, L4: concurrent statements read
        // "pool timed out while waiting for an open connection" after 30 s).
        sqlx::Error::PoolTimedOut => Error::Transfer(format!("sql: key range of {}: {KR_POOL_WAIT}", side.name)),
        e => crate::read::map_source_timeout_err(
            Error::Transfer(format!("sql: key range of {}: {e}", side.name)),
            dl,
        ),
    })?;
    Ok((
        match row {
            (Some(a), Some(b)) => Kr::Known(a, b),
            _ => Kr::Empty,
        },
        parts_out,
    ))
}

/// The bitmap over keys [a, b] of a direct array based at `base` (a key past
/// its end is absent): eight slots per byte, in one pass over the slice.
fn bits_direct(arr: &[u8], base: i64, a: i64, b: i64) -> Vec<u8> {
    let n = (b as i128 - a as i128 + 1) as usize;
    let mut bits = vec![0u8; n.div_ceil(8)];
    let off = a as i128 - base as i128;
    for (j, byte) in bits.iter_mut().enumerate() {
        let mut v = 0u8;
        for t in 0..8 {
            let i = j * 8 + t;
            let at = off + i as i128;
            if i < n && at >= 0 && (at as usize) < arr.len() && arr[at as usize] != u8::MAX {
                v |= 1 << t;
            }
        }
        *byte = v;
    }
    bits
}

/// The bitmap over keys [a, b] of the keys `has` holds.
fn bits_of(a: i64, b: i64, has: impl Fn(i64) -> bool) -> Vec<u8> {
    let span = (b as i128 - a as i128 + 1) as usize;
    let mut bits = vec![0u8; span.div_ceil(8)];
    for i in 0..span {
        if has(a + i as i64) {
            bits[i / 8] |= 1 << (i % 8);
        }
    }
    bits
}

/// The runtime key filter over keys [a, b], from its bitmap.
fn key_filter_sql(col: &str, a: i64, b: i64, bits: &[u8]) -> String {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD.encode(&bits);
    let q = quote(Dialect::Pg, col);
    format!("CASE WHEN {q} BETWEEN {a} AND {b} THEN get_bit(decode('{b64}', 'base64'), ({q} - ({a}))::int4) = 1 ELSE false END")
}

/// A batch's exact decimal aggregate arguments, each evaluated a column at a
/// time (`eval_exact`) instead of a tree walk per row; `None` for the rest,
/// which go the row way. A column that errs (an overflow, maybe in a row the
/// filter or the join drops) is left to the row way too, so a query fails
/// exactly where it did.
/// Pre-bound per-batch aggregate argument reader. Direct columns borrow the
/// underlying Arrow slice without cloning or calling the recursive `eval()`,
/// and pooled exact expressions reuse shared subexpressions via `ExactPool`.
enum FastArg<'a> {
    None,
    ColI16(&'a [i16], Option<&'a [u8]>),
    ColI32(&'a [i32], Option<&'a [u8]>),
    ColI64(&'a [i64], Option<&'a [u8]>),
    ColF32(&'a [f32], Option<&'a [u8]>),
    ColF64(&'a [f64], Option<&'a [u8]>),
    ColDec128(&'a [i128], Option<&'a [u8]>),
    /// Index into the batch's `ExactPool` (zero-copy + CSE).
    PoolDec(usize),
    Eval,
}

impl<'a> FastArg<'a> {
    /// Bind direct column slices without borrowing `aggs` (for callers that
    /// mutate `self` while iterating rows, such as `View::apply_batch`).
    pub(crate) fn bind_direct(aggs: &[Agg], b: &'a ArrowBatch) -> Vec<Self> {
        let mut out = Vec::with_capacity(aggs.len());
        for a in aggs {
            if a.txt.is_some() || matches!(a.arg, Some(VExpr::CaseB { .. })) {
                out.push(Self::None);
                continue;
            }
            let fa = match &a.arg {
                None => Self::None,
                Some(VExpr::Col(i, _)) => match &b.cols[*i] {
                    FinishedCol::I16 { validity, data } => Self::ColI16(data, validity.as_deref()),
                    FinishedCol::I32 { validity, data } => Self::ColI32(data, validity.as_deref()),
                    FinishedCol::I64 { validity, data } => Self::ColI64(data, validity.as_deref()),
                    FinishedCol::F32 { validity, data } => Self::ColF32(data, validity.as_deref()),
                    FinishedCol::F64 { validity, data } => Self::ColF64(data, validity.as_deref()),
                    FinishedCol::Dec128 { validity, data } => Self::ColDec128(data, validity.as_deref()),
                    _ => Self::Eval,
                },
                Some(_) => Self::Eval,
            };
            out.push(fa);
        }
        out
    }

    fn bind_all<'p>(aggs: &'p [Agg], b: &'a ArrowBatch, allow_pre_dec: bool) -> (ExactPool<'p, 'a>, Vec<Self>) {
        let mut pool = ExactPool::new();
        let mut out = Vec::with_capacity(aggs.len());
        for a in aggs {
            if a.txt.is_some() || matches!(a.arg, Some(VExpr::CaseB { .. })) {
                out.push(Self::None);
                continue;
            }
            let fa = match &a.arg {
                None => Self::None,
                Some(VExpr::Col(i, _)) => match &b.cols[*i] {
                    FinishedCol::I16 { validity, data } => Self::ColI16(data, validity.as_deref()),
                    FinishedCol::I32 { validity, data } => Self::ColI32(data, validity.as_deref()),
                    FinishedCol::I64 { validity, data } => Self::ColI64(data, validity.as_deref()),
                    FinishedCol::F32 { validity, data } => Self::ColF32(data, validity.as_deref()),
                    FinishedCol::F64 { validity, data } => Self::ColF64(data, validity.as_deref()),
                    FinishedCol::Dec128 { validity, data } => Self::ColDec128(data, validity.as_deref()),
                    _ => Self::Eval,
                },
                Some(e) => {
                    if allow_pre_dec && matches!(a.ty, Some(Ty::Dec(_))) {
                        if let Ok(Some(idx)) = pool.eval(e, b) {
                            Self::PoolDec(idx)
                        } else {
                            Self::Eval
                        }
                    } else {
                        Self::Eval
                    }
                }
            };
            out.push(fa);
        }
        (pool, out)
    }

    #[inline(always)]
    fn at(&self, a: &Agg, b: &ArrowBatch, pool: &ExactPool<'_, '_>, r: usize) -> Result<Num> {
        #[inline(always)]
        fn ok_bit(bm: Option<&[u8]>, r: usize) -> bool {
            bm.is_none_or(|m| m[r >> 3] & (1 << (r & 7)) != 0)
        }
        Ok(match self {
            Self::None => Num::Null,
            Self::ColI64(d, bm) => if ok_bit(*bm, r) { Num::Int(d[r]) } else { Num::Null },
            Self::ColI32(d, bm) => if ok_bit(*bm, r) { Num::Int(i64::from(d[r])) } else { Num::Null },
            Self::ColI16(d, bm) => if ok_bit(*bm, r) { Num::Int(i64::from(d[r])) } else { Num::Null },
            Self::ColDec128(d, bm) => if ok_bit(*bm, r) { Num::Dec(d[r]) } else { Num::Null },
            Self::ColF64(d, bm) => if ok_bit(*bm, r) { Num::Float(d[r]) } else { Num::Null },
            Self::ColF32(d, bm) => if ok_bit(*bm, r) { Num::Float(f64::from(d[r])) } else { Num::Null },
            Self::PoolDec(idx) => {
                let (d, bm) = &pool.cols[*idx];
                if ok_bit(bm.as_deref(), r) { Num::Dec(d[r]) } else { Num::Null }
            }
            Self::Eval => match a.arg.as_ref() {
                Some(e) => eval(e, b, r)?,
                None => Num::Null,
            },
        })
    }
}

/// Cached Pass-1 lookup result for the multi-table star-join path so Pass 2
/// never repeats `key_at` or `look(key)` on single-group PK matches.
#[derive(Clone, Copy)]
enum Pass1Hit {
    One(u32),
    ManyKey(i64),
}

/// Fold one probe batch into the accumulators through `look`.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
fn fold_selected_rows(
    aggs: &[Agg],
    fast_args: &[FastArg<'_>],
    epool: &ExactPool<'_, '_>,
    b: &ArrowBatch,
    rows_one: &[u32],
    gids_one: &[u32],
    accs: &mut [Acc],
    hit: &mut [bool],
) -> Result<()> {
    let na = aggs.len();
    let ng = hit.len();
    if rows_one.len() == b.rows {
        // Dense hit update fused into CountStar when small group count, else direct.
        if ng <= 65_536 && gids_one.len() >= 64 && aggs.iter().any(|a| matches!(a.f, AggFn::CountStar)) {
            let mut local_cnt = vec![0u64; ng];
            for &g in gids_one {
                local_cnt[g as usize] += 1;
            }
            for (gi, &c) in local_cnt.iter().enumerate() {
                if c > 0 {
                    hit[gi] = true;
                }
            }
            fold_col_grouped_with_cnt(aggs, fast_args, epool, b, gids_one, accs, Some(&local_cnt))?;
        } else {
            for &g in gids_one {
                hit[g as usize] = true;
            }
            fold_col_grouped(aggs, fast_args, epool, b, gids_one, accs)?;
        }
        return Ok(());
    }
    let use_dense = ng <= 65_536 && gids_one.len() >= 64;
    let mut local_cnt: Option<Vec<u64>> = if use_dense {
        let mut lc = vec![0u64; ng];
        for &g in gids_one {
            lc[g as usize] += 1;
        }
        for (gi, &c) in lc.iter().enumerate() {
            if c > 0 {
                hit[gi] = true;
            }
        }
        Some(lc)
    } else {
        for &g in gids_one {
            hit[g as usize] = true;
        }
        None
    };
    for (i, (a, fa)) in aggs.iter().zip(fast_args).enumerate() {
        match a.f {
            AggFn::CountStar => {
                if let Some(lc) = local_cnt.as_ref() {
                    for (gi, &c) in lc.iter().enumerate() {
                        if c > 0 {
                            let slot = &mut accs[gi * na + i];
                            match slot {
                                Acc::N(prev) => *prev += c,
                                _ => *slot = Acc::N(c),
                            }
                        }
                    }
                } else {
                    for &g in gids_one {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::N(c) => *c += 1,
                            _ => *slot = Acc::N(1),
                        }
                    }
                }
                continue;
            }
            AggFn::Sum => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    if let Some(lc) = local_cnt.as_ref() {
                        let mut lsum = vec![0i128; ng];
                        let mut ovf = false;
                        for (&r, &g) in rows_one.iter().zip(gids_one.iter()) {
                            let gi = g as usize;
                            let (ns, o) = lsum[gi].overflowing_add(d[r as usize]);
                            lsum[gi] = ns;
                            ovf |= o;
                        }
                        if !ovf {
                            for (gi, &c) in lc.iter().enumerate() {
                                if c > 0 {
                                    let slot = &mut accs[gi * na + i];
                                    match slot {
                                        Acc::D(s) => *s = s.checked_add(lsum[gi]).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                                        Acc::None => *slot = Acc::D(lsum[gi]),
                                        _ => return Err(bad("aggregate type invariant")),
                                    }
                                }
                            }
                            continue;
                        }
                    }
                    for (&r, &g) in rows_one.iter().zip(gids_one.iter()) {
                        let x = d[r as usize];
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::D(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                            Acc::None => *slot = Acc::D(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    for (&r, &g) in rows_one.iter().zip(gids_one.iter()) {
                        let x = d[r as usize];
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::I(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                            Acc::None => *slot = Acc::I(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
            }
            _ => {}
        }
        for (&r, &g) in rows_one.iter().zip(gids_one.iter()) {
            let v = fa.at(a, b, epool, r as usize)?;
            fold(&mut accs[g as usize * na + i], a.f, a.ty, v)?;
        }
    }
    Ok(())
}

fn fold_probe<'m>(
    p: &Plan,
    ptys: &[Option<Ty>],
    pkey: usize,
    b: &mut ArrowBatch,
    look: impl Fn(i64) -> Look<'m>,
    direct_map: Option<&BuildMap>,
    ngroups: usize,
    accs: &mut Vec<Acc>,
    hit: &mut Vec<bool>,
    sx: Option<(&star::Star, &[star::DimMap], &[Vec<(u8, Vec<u8>)>])>,
    gflags: Option<&[u64]>,
    mut cg: Option<&mut Groups>,
    star_cg_map: Option<&mut Vec<u32>>,
) -> Result<u64> {
    let na = p.aggs.len();
    let deadline = sql_deadline();
    let mut deadline_ticks: u32 = 0;
    let ps = p.agg_side;
    let pgroup = sx.is_some_and(|x| !x.0.pgroup.is_empty());
    let has_local = !p.sides[ps].local.is_empty() || !p.sides[ps].semis.is_empty();
    // Sized by the build's groups, or (probe-side GROUP BY) grown per
    // combined group below.
    if !pgroup {
        if accs.len() < ngroups * na {
            accs.resize(ngroups * na, Acc::None);
        }
        if hit.len() < ngroups {
            hit.resize(ngroups, false);
        }
    }
    let mut matched = 0u64;

    // Fast single-pass inner-join lane: no probe-side star work, no cross-table OR,
    // no text MIN/MAX, no build-side CASE. One KeyCol load and one `look(key)`
    // lookup per row, zero `sel` vector allocation, zero direct-column cloning.
    // Build-only star plans (e.g. TPC-H Q3, Q10) have already baked their dimensions
    // into `BuildMap`, so `probe_star_noop` lets them use this fast lane too.
    let probe_star_noop = sx.is_none_or(|(st, _, _)| {
        st.pfields.is_empty()
            && st.pkids.is_empty()
            && st.local_p.is_empty()
            && st.plookups.is_empty()
            && st.cross.is_empty()
            && st.pgroup.is_empty()
            && st.pflags.is_empty()
    });
    if probe_star_noop
        && p.orx.is_empty()
        && p.aggs.iter().all(|a| a.txt.is_none() && !matches!(a.arg, Some(VExpr::CaseB { .. })))
    {
        let b: &ArrowBatch = b;
        let (epool, fast_args) = FastArg::bind_all(&p.aggs, b, false);
        let mut vals: Vec<Num> = Vec::with_capacity(na);
        // Columnar 2-phase fast lane: tight lookup pass -> per-aggregate columnar fold!
        let mut rows_one: Vec<u32> = Vec::with_capacity(b.rows);
        let mut gids_one: Vec<u32> = Vec::with_capacity(b.rows);
        if !has_local {
            match &b.cols[pkey] {
                FinishedCol::I64 { validity: None, data } => {
                    let unique_km = direct_map.filter(|m| m.multi.is_none()).map(|m| &m.map);
                    if let Some(pg) = b.pre_gids.as_deref().filter(|pg| pg.len() == b.rows && unique_km.is_some()) {
                        for (r, &g) in pg.iter().enumerate() {
                            rows_one.push(r as u32);
                            gids_one.push(u32::from(g));
                        }
                    } else {
                    match unique_km {
                        Some(KeyMap::Direct4(base, nkeys, bytes)) => {
                            let lo = *base;
                            let nk = *nkeys as u64;
                            for (r, &key) in data.iter().enumerate() {
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key >= lo && d < nk {
                                    let idx = d as usize;
                                    let g = (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                                    if g != 0x0F {
                                        rows_one.push(r as u32);
                                        gids_one.push(u32::from(g));
                                    }
                                }
                            }
                        }
                        Some(KeyMap::Direct8(base, bytes)) => {
                            let lo = *base;
                            let nk = bytes.len() as u64;
                            for (r, &key) in data.iter().enumerate() {
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key >= lo && d < nk {
                                    let g = bytes[d as usize];
                                    if g != u8::MAX {
                                        rows_one.push(r as u32);
                                        gids_one.push(u32::from(g));
                                    }
                                }
                            }
                        }
                        Some(KeyMap::Direct16(base, words)) => {
                            let lo = *base;
                            let nk = words.len() as u64;
                            for (r, &key) in data.iter().enumerate() {
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key >= lo && d < nk {
                                    let g = words[d as usize];
                                    if g != u16::MAX {
                                        rows_one.push(r as u32);
                                        gids_one.push(u32::from(g));
                                    }
                                }
                            }
                        }
                        _ => for (r, &key) in data.iter().enumerate() {
                        match look(key) {
                            Look::Miss => {}
                            Look::One(g) => {
                                rows_one.push(r as u32);
                                gids_one.push(g);
                            }
                            Look::Many(gs) => {
                                matched += gs.len() as u64;
                                vals.clear();
                                for (a, fa) in p.aggs.iter().zip(&fast_args) {
                                    vals.push(fa.at(a, b, &epool, r)?);
                                }
                                for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                                    let gi = g as usize;
                                    hit[gi] = true;
                                    let base = gi * na;
                                    for (i, a) in p.aggs.iter().enumerate() {
                                        fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                                    }
                                }
                            }
                        }
                    }
                    }
                    }
                }
                FinishedCol::I32 { validity: None, data } => {
                    for (r, &key) in data.iter().enumerate() {
                        match look(i64::from(key)) {
                            Look::Miss => {}
                            Look::One(g) => {
                                rows_one.push(r as u32);
                                gids_one.push(g);
                            }
                            Look::Many(gs) => {
                                matched += gs.len() as u64;
                                vals.clear();
                                for (a, fa) in p.aggs.iter().zip(&fast_args) {
                                    vals.push(fa.at(a, b, &epool, r)?);
                                }
                                for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                                    let gi = g as usize;
                                    hit[gi] = true;
                                    let base = gi * na;
                                    for (i, a) in p.aggs.iter().enumerate() {
                                        fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {
                    let key_col = KeyCol::new(&b.cols[pkey]);
                    for r in 0..b.rows {
                        let Some(key) = key_col.get(r)? else { continue };
                        match look(key) {
                            Look::Miss => {}
                            Look::One(g) => {
                                rows_one.push(r as u32);
                                gids_one.push(g);
                            }
                            Look::Many(gs) => {
                                matched += gs.len() as u64;
                                vals.clear();
                                for (a, fa) in p.aggs.iter().zip(&fast_args) {
                                    vals.push(fa.at(a, b, &epool, r)?);
                                }
                                for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                                    let gi = g as usize;
                                    hit[gi] = true;
                                    let base = gi * na;
                                    for (i, a) in p.aggs.iter().enumerate() {
                                        fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } else {
            let key_col = KeyCol::new(&b.cols[pkey]);
            for r in 0..b.rows {
                if !local_ok(&p.sides[ps], ptys, b, r) {
                    continue;
                }
                let Some(key) = key_col.get(r)? else { continue };
                match look(key) {
                    Look::Miss => {}
                    Look::One(g) => {
                        rows_one.push(r as u32);
                        gids_one.push(g);
                    }
                    Look::Many(gs) => {
                        matched += gs.len() as u64;
                        vals.clear();
                        for (a, fa) in p.aggs.iter().zip(&fast_args) {
                            vals.push(fa.at(a, b, &epool, r)?);
                        }
                        for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                            let gi = g as usize;
                            hit[gi] = true;
                            let base = gi * na;
                            for (i, a) in p.aggs.iter().enumerate() {
                                fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                            }
                        }
                    }
                }
            }
        }
        if !rows_one.is_empty() {
            matched += rows_one.len() as u64;
            fold_selected_rows(&p.aggs, &fast_args, &epool, b, &rows_one, &gids_one, accs, hit)?;
        }
        return Ok(matched);
    }

    // Compact Star-Join Fast Lane (`B5` 1B x 1M x 100K, `B8` 1B x 100M x 1M x 100K):
    // When probe-side dimensions map FK -> compact payload_id and the combined
    // Cartesian cardinality `ngroups * prod(dim_payloads) <= 65_536`, bypass per-row
    // byte serialization (`pv`/`pvs`/`pvo`), `group_fields`, and `Groups::id` hashing
    // completely: map `(build_gid, pid_0, ..)` via a flat L1 array and fold columnarly!
    if pgroup
        && p.orx.is_empty()
        && p.aggs.iter().all(|a| a.txt.is_none() && !matches!(a.arg, Some(VExpr::CaseB { .. })))
    {
        if let (Some((st, maps, _)), Some(cg_ref)) = (sx, cg.as_deref_mut()) {
            let compact_ok = st.pfields.is_empty()
                && st.local_p.is_empty()
                && st.plookups.is_empty()
                && st.cross.is_empty()
                && st.pflags.is_empty()
                && !st.pkids.is_empty()
                && st.pkids.len() <= 4
                && st.pkids.iter().all(|&kid| !st.dims[kid].key_first && st.dims[kid].key2.is_none())
                && ngroups > 0;
            let total_combos = if compact_ok {
                st.pkids.iter().try_fold(ngroups, |acc, &kid| {
                    let c = maps[kid].payload_count();
                    (c > 0).then(|| acc.checked_mul(c)).flatten()
                })
            } else {
                None
            };
            if let Some(total_combos) = total_combos.filter(|&tot| tot <= 262_144) {
                let mut local_map: Vec<u32> = Vec::new();
                let flat_to_cg: &mut Vec<u32> = match star_cg_map {
                    Some(v) => v,
                    None => &mut local_map,
                };
                if flat_to_cg.len() != total_combos {
                    flat_to_cg.clear();
                    flat_to_cg.resize(total_combos, u32::MAX);
                }
                let mut counts = [1usize; 4];
                let ndims = st.pkids.len();
                for (j, &kid) in st.pkids.iter().enumerate() {
                    counts[j] = maps[kid].payload_count();
                }

                let mut tmp_pv: Vec<u8> = Vec::new();
                let mut tmp_ck: Vec<u8> = Vec::new();

                #[inline(never)]
                fn resolve_combo(
                    flat: usize,
                    g: u32,
                    pids: &[u32],
                    st: &star::Star,
                    maps: &[star::DimMap],
                    cg_ref: &mut Groups,
                    flat_to_cg: &mut [u32],
                    accs: &mut Vec<Acc>,
                    hit: &mut Vec<bool>,
                    na: usize,
                    tmp_pv: &mut Vec<u8>,
                    tmp_ck: &mut Vec<u8>,
                ) -> Result<u32> {
                    tmp_pv.clear();
                    for (j, &kid) in st.pkids.iter().enumerate() {
                        tmp_pv.extend_from_slice(maps[kid].payload(pids[j]));
                    }
                    let tmp_pf = group_fields(tmp_pv);
                    tmp_ck.clear();
                    tmp_ck.extend_from_slice(&g.to_le_bytes());
                    for &pi in &st.pgroup {
                        let (t, v) = tmp_pf[pi];
                        tmp_ck.push(t);
                        if t != 0 {
                            tmp_ck.extend_from_slice(&(v.len() as u32).to_le_bytes());
                            tmp_ck.extend_from_slice(v);
                        }
                    }
                    let prev_len = cg_ref.keys.len();
                    let prev_mb = cg_ref.bytes >> 20;
                    let id = cg_ref.id(tmp_ck)?;
                    flat_to_cg[flat] = id;
                    let c = id as usize;
                    if accs.len() < (c + 1) * na {
                        accs.resize((c + 1) * na, Acc::None);
                    }
                    if hit.len() <= c {
                        hit.resize(c + 1, false);
                    }
                    // B231: Check group memory budget mid-probe on either count (every 1024 new
                    // groups) or bytes (every +1 MiB), whichever comes first.
                    if cg_ref.keys.len() > prev_len
                        && ((cg_ref.keys.len() & 1023) == 0 || (cg_ref.bytes >> 20) > prev_mb)
                    {
                        groups_check(cg_ref, accs.len(), hit.len())?;
                    }
                    Ok(id)
                }

                let b: &ArrowBatch = b;
                let (epool, fast_args) = FastArg::bind_all(&p.aggs, b, false);

                // Ultra-fast Single-Pass L1-Stack Accumulator for compact star joins (`total_combos <= 512`,
                // e.g. B5 40 combos, B8 160 combos) with CountStar + 1..=2 non-null Sum(Dec128) aggs:
                // zero `rows_one` / `gids_one` allocations, zero second pass, 64-bit L1-resident adds!
                if !has_local && total_combos <= 512 && (ndims == 1 || ndims == 2) {
                    let unique_km = direct_map.filter(|m| m.multi.is_none()).map(|m| &m.map);
                    let mut sum_slices: [Option<(&[i128], usize)>; 2] = [None, None];
                    let mut n_sums = 0usize;
                    let mut cnt_idx: Option<usize> = None;
                    let mut aggs_ok = true;
                    for (ai, (a, fa)) in p.aggs.iter().zip(&fast_args).enumerate() {
                        match (a.f, fa) {
                            (AggFn::CountStar, _) if cnt_idx.is_none() => cnt_idx = Some(ai),
                            (AggFn::Sum, FastArg::ColDec128(d, None)) if n_sums < 2 => {
                                sum_slices[n_sums] = Some((*d, ai));
                                n_sums += 1;
                            }
                            _ => {
                                aggs_ok = false;
                                break;
                            }
                        }
                    }
                    if aggs_ok && n_sums >= 1 {
                        let s0_d = sum_slices[0].unwrap().0;
                        let s1_opt = sum_slices[1].map(|x| x.0);
                        let mut f_cnt = [0u32; 512];
                        let mut f_s0 = [0i64; 512];
                        let mut f_s1 = [0i64; 512];
                        let mut f_ovf0: Option<Vec<i128>> = None;
                        let mut f_ovf1: Option<Vec<i128>> = None;
                        let mut l1_matched = 0u64;
                        let mut ran_l1 = false;
                        const SAFE_LIM: u128 = 1u128 << 44;

                        macro_rules! l1_acc_row {
                            ($flat:expr, $r:expr) => {{
                                let fl = $flat;
                                f_cnt[fl] += 1;
                                l1_matched += 1;
                                let v0 = s0_d[$r];
                                if v0.unsigned_abs() <= SAFE_LIM {
                                    f_s0[fl] += v0 as i64;
                                } else {
                                    let ov = f_ovf0.get_or_insert_with(|| vec![0i128; total_combos]);
                                    ov[fl] = ov[fl].checked_add(v0).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                                }
                                if let Some(s1_d) = s1_opt {
                                    let v1 = s1_d[$r];
                                    if v1.unsigned_abs() <= SAFE_LIM {
                                        f_s1[fl] += v1 as i64;
                                    } else {
                                        let ov = f_ovf1.get_or_insert_with(|| vec![0i128; total_combos]);
                                        ov[fl] = ov[fl].checked_add(v1).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                                    }
                                }
                            }};
                        }

                        if ndims == 1 {
                            let k0 = st.pkids[0];
                            if let (
                                FinishedCol::I64 { validity: None, data: pk_d },
                                FinishedCol::I64 { validity: None, data: fk0_d },
                                Some((lo0, d0)),
                            ) = (&b.cols[pkey], &b.cols[st.dims[k0].fk], maps[k0].direct_u8())
                            {
                                let c0 = counts[0];
                                let len0 = d0.len() as u64;
                                if let Some(pg) = b.pre_gids.as_deref().filter(|pg| pg.len() == b.rows && unique_km.is_some()) {
                                    for r in 0..b.rows {
                                        let g = pg[r] as usize;
                                        let f0 = fk0_d[r];
                                        let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                        if f0 < lo0 || i0 >= len0 { continue; }
                                        let p0 = d0[i0 as usize];
                                        if p0 == u8::MAX { continue; }
                                        l1_acc_row!(g * c0 + (p0 as usize), r);
                                    }
                                    ran_l1 = true;
                                } else {
                                match unique_km {
                                    Some(KeyMap::Direct4(base, nkeys, bytes)) => {
                                        let lo = *base;
                                        let nk = *nkeys as u64;
                                        for r in 0..b.rows {
                                            let key = pk_d[r];
                                            let d = (key as u64).wrapping_sub(lo as u64);
                                            if key < lo || d >= nk { continue; }
                                            let idx = d as usize;
                                            let g = (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                                            if g == 0x0F { continue; }
                                            let f0 = fk0_d[r];
                                            let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                            if f0 < lo0 || i0 >= len0 { continue; }
                                            let p0 = d0[i0 as usize];
                                            if p0 == u8::MAX { continue; }
                                            l1_acc_row!((g as usize) * c0 + (p0 as usize), r);
                                        }
                                        ran_l1 = true;
                                    }
                                    Some(KeyMap::Direct8(base, bytes)) => {
                                        let lo = *base;
                                        let nk = bytes.len() as u64;
                                        for r in 0..b.rows {
                                            let key = pk_d[r];
                                            let d = (key as u64).wrapping_sub(lo as u64);
                                            if key < lo || d >= nk { continue; }
                                            let g = bytes[d as usize];
                                            if g == u8::MAX { continue; }
                                            let f0 = fk0_d[r];
                                            let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                            if f0 < lo0 || i0 >= len0 { continue; }
                                            let p0 = d0[i0 as usize];
                                            if p0 == u8::MAX { continue; }
                                            l1_acc_row!((g as usize) * c0 + (p0 as usize), r);
                                        }
                                        ran_l1 = true;
                                    }
                                    _ => {}
                                }
                                }
                            }
                        } else if ndims == 2 {
                            let k0 = st.pkids[0];
                            let k1 = st.pkids[1];
                            if let (
                                FinishedCol::I64 { validity: None, data: pk_d },
                                FinishedCol::I64 { validity: None, data: fk0_d },
                                FinishedCol::I64 { validity: None, data: fk1_d },
                                Some((lo0, d0)),
                                Some((lo1, d1)),
                            ) = (
                                &b.cols[pkey],
                                &b.cols[st.dims[k0].fk],
                                &b.cols[st.dims[k1].fk],
                                maps[k0].direct_u8(),
                                maps[k1].direct_u8(),
                            ) {
                                let c0 = counts[0];
                                let c1 = counts[1];
                                let len0 = d0.len() as u64;
                                let len1 = d1.len() as u64;
                                if let Some(pg) = b.pre_gids.as_deref().filter(|pg| pg.len() == b.rows && unique_km.is_some()) {
                                    for r in 0..b.rows {
                                        let g = pg[r] as usize;
                                        let f0 = fk0_d[r];
                                        let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                        if f0 < lo0 || i0 >= len0 { continue; }
                                        let p0 = d0[i0 as usize];
                                        if p0 == u8::MAX { continue; }
                                        let f1 = fk1_d[r];
                                        let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                        if f1 < lo1 || i1 >= len1 { continue; }
                                        let p1 = d1[i1 as usize];
                                        if p1 == u8::MAX { continue; }
                                        l1_acc_row!((g * c0 + (p0 as usize)) * c1 + (p1 as usize), r);
                                    }
                                    ran_l1 = true;
                                } else {
                                match unique_km {
                                    Some(KeyMap::Direct4(base, nkeys, bytes)) => {
                                        let lo = *base;
                                        let nk = *nkeys as u64;
                                        for r in 0..b.rows {
                                            let key = pk_d[r];
                                            let d = (key as u64).wrapping_sub(lo as u64);
                                            if key < lo || d >= nk { continue; }
                                            let idx = d as usize;
                                            let g = (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                                            if g == 0x0F { continue; }
                                            let f0 = fk0_d[r];
                                            let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                            if f0 < lo0 || i0 >= len0 { continue; }
                                            let p0 = d0[i0 as usize];
                                            if p0 == u8::MAX { continue; }
                                            let f1 = fk1_d[r];
                                            let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                            if f1 < lo1 || i1 >= len1 { continue; }
                                            let p1 = d1[i1 as usize];
                                            if p1 == u8::MAX { continue; }
                                            l1_acc_row!(((g as usize) * c0 + (p0 as usize)) * c1 + (p1 as usize), r);
                                        }
                                        ran_l1 = true;
                                    }
                                    Some(KeyMap::Direct8(base, bytes)) => {
                                        let lo = *base;
                                        let nk = bytes.len() as u64;
                                        for r in 0..b.rows {
                                            let key = pk_d[r];
                                            let d = (key as u64).wrapping_sub(lo as u64);
                                            if key < lo || d >= nk { continue; }
                                            let g = bytes[d as usize];
                                            if g == u8::MAX { continue; }
                                            let f0 = fk0_d[r];
                                            let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                            if f0 < lo0 || i0 >= len0 { continue; }
                                            let p0 = d0[i0 as usize];
                                            if p0 == u8::MAX { continue; }
                                            let f1 = fk1_d[r];
                                            let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                            if f1 < lo1 || i1 >= len1 { continue; }
                                            let p1 = d1[i1 as usize];
                                            if p1 == u8::MAX { continue; }
                                            l1_acc_row!(((g as usize) * c0 + (p0 as usize)) * c1 + (p1 as usize), r);
                                        }
                                        ran_l1 = true;
                                    }
                                    _ => {}
                                }
                                }
                            }
                        }

                        if ran_l1 {
                            let c0 = counts[0];
                            let c1 = counts[1];
                            let ai0 = sum_slices[0].unwrap().1;
                            let ai1_opt = sum_slices[1].map(|x| x.1);
                            for flat in 0..total_combos {
                                let cnt = f_cnt[flat];
                                if cnt == 0 {
                                    continue;
                                }
                                let mut cgi = flat_to_cg[flat];
                                if cgi == u32::MAX {
                                    if ndims == 1 {
                                        let g = (flat / c0) as u32;
                                        let p0 = (flat % c0) as u32;
                                        cgi = resolve_combo(
                                            flat, g, &[p0], st, maps, cg_ref, flat_to_cg,
                                            accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                        )?;
                                    } else {
                                        let p1 = (flat % c1) as u32;
                                        let rem = flat / c1;
                                        let p0 = (rem % c0) as u32;
                                        let g = (rem / c0) as u32;
                                        cgi = resolve_combo(
                                            flat, g, &[p0, p1], st, maps, cg_ref, flat_to_cg,
                                            accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                        )?;
                                    }
                                }
                                let gi = cgi as usize;
                                hit[gi] = true;
                                let base_a = gi * na;
                                if let Some(ci) = cnt_idx {
                                    accs[base_a + ci] = match accs[base_a + ci] {
                                        Acc::N(prev) => Acc::N(prev + u64::from(cnt)),
                                        _ => Acc::N(u64::from(cnt)),
                                    };
                                }
                                let add0 = i128::from(f_s0[flat]) + f_ovf0.as_ref().map_or(0, |v| v[flat]);
                                accs[base_a + ai0] = match accs[base_a + ai0] {
                                    Acc::D(prev) => Acc::D(prev.checked_add(add0).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?),
                                    Acc::None => Acc::D(add0),
                                    _ => return Err(bad("aggregate type invariant")),
                                };
                                if let Some(ai1) = ai1_opt {
                                    let add1 = i128::from(f_s1[flat]) + f_ovf1.as_ref().map_or(0, |v| v[flat]);
                                    accs[base_a + ai1] = match accs[base_a + ai1] {
                                        Acc::D(prev) => Acc::D(prev.checked_add(add1).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?),
                                        Acc::None => Acc::D(add1),
                                        _ => return Err(bad("aggregate type invariant")),
                                    };
                                }
                            }
                            return Ok(l1_matched);
                        }
                    }
                }

                let mut vals: Vec<Num> = Vec::with_capacity(na);
                let mut rows_one: Vec<u32> = Vec::with_capacity(b.rows);
                let mut gids_one: Vec<u32> = Vec::with_capacity(b.rows);

                let specialized_done = if !has_local && ndims == 1 {
                    let k0 = st.pkids[0];
                    let fk0_col = st.dims[k0].fk;
                    if let (
                        FinishedCol::I64 { validity: None, data: pk_d },
                        FinishedCol::I64 { validity: None, data: fk0_d },
                        Some((lo0, d0)),
                    ) = (&b.cols[pkey], &b.cols[fk0_col], maps[k0].direct_u8())
                    {
                        let c0 = counts[0];
                        let len0 = d0.len() as u64;
                        let unique_km = direct_map.filter(|m| m.multi.is_none()).map(|m| &m.map);
                        if let Some(KeyMap::Direct4(base, nkeys, bytes)) = unique_km {
                            let lo = *base;
                            let nk = *nkeys as u64;
                            for r in 0..b.rows {
                                let key = pk_d[r];
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key < lo || d >= nk { continue; }
                                let idx = d as usize;
                                let g = (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                                if g == 0x0F { continue; }
                                let f0 = fk0_d[r];
                                if f0 < lo0 { continue; }
                                let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                if i0 >= len0 { continue; }
                                let p0 = d0[i0 as usize];
                                if p0 == u8::MAX { continue; }
                                let flat = (g as usize) * c0 + (p0 as usize);
                                let mut cgi = flat_to_cg[flat];
                                if cgi == u32::MAX {
                                    cgi = resolve_combo(
                                        flat, u32::from(g), &[u32::from(p0)], st, maps, cg_ref, flat_to_cg,
                                        accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                    )?;
                                }
                                rows_one.push(r as u32);
                                gids_one.push(cgi);
                            }
                        } else if let Some(KeyMap::Direct8(base, bytes)) = unique_km {
                            let lo = *base;
                            let nk = bytes.len() as u64;
                            for r in 0..b.rows {
                                let key = pk_d[r];
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key < lo || d >= nk { continue; }
                                let g = bytes[d as usize];
                                if g == u8::MAX { continue; }
                                let f0 = fk0_d[r];
                                if f0 < lo0 { continue; }
                                let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                if i0 >= len0 { continue; }
                                let p0 = d0[i0 as usize];
                                if p0 == u8::MAX { continue; }
                                let flat = (g as usize) * c0 + (p0 as usize);
                                let mut cgi = flat_to_cg[flat];
                                if cgi == u32::MAX {
                                    cgi = resolve_combo(
                                        flat, u32::from(g), &[u32::from(p0)], st, maps, cg_ref, flat_to_cg,
                                        accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                    )?;
                                }
                                rows_one.push(r as u32);
                                gids_one.push(cgi);
                            }
                        } else {
                        for r in 0..b.rows {
                            let key = pk_d[r];
                            match look(key) {
                                Look::Miss => {}
                                Look::One(g) => {
                                    let f0 = fk0_d[r];
                                    if f0 < lo0 {
                                        continue;
                                    }
                                    let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                    if i0 >= len0 {
                                        continue;
                                    }
                                    let p0 = d0[i0 as usize];
                                    if p0 == u8::MAX {
                                        continue;
                                    }
                                    let flat = (g as usize) * c0 + (p0 as usize);
                                    let mut cgi = flat_to_cg[flat];
                                    if cgi == u32::MAX {
                                        cgi = resolve_combo(
                                            flat, g, &[u32::from(p0)], st, maps, cg_ref, flat_to_cg,
                                            accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                        )?;
                                    }
                                    rows_one.push(r as u32);
                                    gids_one.push(cgi);
                                }
                                Look::Many(gs) => {
                                    let f0 = fk0_d[r];
                                    if f0 < lo0 {
                                        continue;
                                    }
                                    let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                    if i0 >= len0 {
                                        continue;
                                    }
                                    let p0 = d0[i0 as usize];
                                    if p0 == u8::MAX {
                                        continue;
                                    }
                                    matched += gs.len() as u64;
                                    vals.clear();
                                    for (a, fa) in p.aggs.iter().zip(&fast_args) {
                                        vals.push(fa.at(a, b, &epool, r)?);
                                    }
                                    for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                                        let flat = (g as usize) * c0 + (p0 as usize);
                                        let mut cgi = flat_to_cg[flat];
                                        if cgi == u32::MAX {
                                            cgi = resolve_combo(
                                                flat, g, &[u32::from(p0)], st, maps, cg_ref, flat_to_cg,
                                                accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                            )?;
                                        }
                                        let gi = cgi as usize;
                                        hit[gi] = true;
                                        let base = gi * na;
                                        for (i, a) in p.aggs.iter().enumerate() {
                                            fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                                        }
                                    }
                                }
                            }
                        }
                        }
                        true
                    } else {
                        false
                    }
                } else if !has_local && ndims == 2 {
                    let k0 = st.pkids[0];
                    let k1 = st.pkids[1];
                    let fk0_col = st.dims[k0].fk;
                    let fk1_col = st.dims[k1].fk;
                    if let (
                        FinishedCol::I64 { validity: None, data: pk_d },
                        FinishedCol::I64 { validity: None, data: fk0_d },
                        FinishedCol::I64 { validity: None, data: fk1_d },
                        Some((lo0, d0)),
                        Some((lo1, d1)),
                    ) = (
                        &b.cols[pkey],
                        &b.cols[fk0_col],
                        &b.cols[fk1_col],
                        maps[k0].direct_u8(),
                        maps[k1].direct_u8(),
                    ) {
                        let c0 = counts[0];
                        let c1 = counts[1];
                        let len0 = d0.len() as u64;
                        let len1 = d1.len() as u64;
                        let unique_km = direct_map.filter(|m| m.multi.is_none()).map(|m| &m.map);
                        if let Some(KeyMap::Direct4(base, nkeys, bytes)) = unique_km {
                            let lo = *base;
                            let nk = *nkeys as u64;
                            for r in 0..b.rows {
                                let key = pk_d[r];
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key < lo || d >= nk { continue; }
                                let idx = d as usize;
                                let g = (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                                if g == 0x0F { continue; }
                                let f0 = fk0_d[r];
                                if f0 < lo0 { continue; }
                                let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                if i0 >= len0 { continue; }
                                let p0 = d0[i0 as usize];
                                if p0 == u8::MAX { continue; }
                                let f1 = fk1_d[r];
                                if f1 < lo1 { continue; }
                                let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                if i1 >= len1 { continue; }
                                let p1 = d1[i1 as usize];
                                if p1 == u8::MAX { continue; }
                                let flat = ((g as usize) * c0 + (p0 as usize)) * c1 + (p1 as usize);
                                let mut cgi = flat_to_cg[flat];
                                if cgi == u32::MAX {
                                    cgi = resolve_combo(
                                        flat, u32::from(g), &[u32::from(p0), u32::from(p1)], st, maps, cg_ref, flat_to_cg,
                                        accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                    )?;
                                }
                                rows_one.push(r as u32);
                                gids_one.push(cgi);
                            }
                        } else if let Some(KeyMap::Direct8(base, bytes)) = unique_km {
                            let lo = *base;
                            let nk = bytes.len() as u64;
                            for r in 0..b.rows {
                                let key = pk_d[r];
                                let d = (key as u64).wrapping_sub(lo as u64);
                                if key < lo || d >= nk { continue; }
                                let g = bytes[d as usize];
                                if g == u8::MAX { continue; }
                                let f0 = fk0_d[r];
                                if f0 < lo0 { continue; }
                                let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                if i0 >= len0 { continue; }
                                let p0 = d0[i0 as usize];
                                if p0 == u8::MAX { continue; }
                                let f1 = fk1_d[r];
                                if f1 < lo1 { continue; }
                                let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                if i1 >= len1 { continue; }
                                let p1 = d1[i1 as usize];
                                if p1 == u8::MAX { continue; }
                                let flat = ((g as usize) * c0 + (p0 as usize)) * c1 + (p1 as usize);
                                let mut cgi = flat_to_cg[flat];
                                if cgi == u32::MAX {
                                    cgi = resolve_combo(
                                        flat, u32::from(g), &[u32::from(p0), u32::from(p1)], st, maps, cg_ref, flat_to_cg,
                                        accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                    )?;
                                }
                                rows_one.push(r as u32);
                                gids_one.push(cgi);
                            }
                        } else {
                        for r in 0..b.rows {
                            let key = pk_d[r];
                            match look(key) {
                                Look::Miss => {}
                                Look::One(g) => {
                                    let f0 = fk0_d[r];
                                    if f0 < lo0 {
                                        continue;
                                    }
                                    let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                    if i0 >= len0 {
                                        continue;
                                    }
                                    let p0 = d0[i0 as usize];
                                    if p0 == u8::MAX {
                                        continue;
                                    }
                                    let f1 = fk1_d[r];
                                    if f1 < lo1 {
                                        continue;
                                    }
                                    let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                    if i1 >= len1 {
                                        continue;
                                    }
                                    let p1 = d1[i1 as usize];
                                    if p1 == u8::MAX {
                                        continue;
                                    }
                                    let flat = ((g as usize) * c0 + (p0 as usize)) * c1 + (p1 as usize);
                                    let mut cgi = flat_to_cg[flat];
                                    if cgi == u32::MAX {
                                        cgi = resolve_combo(
                                            flat, g, &[u32::from(p0), u32::from(p1)], st, maps, cg_ref, flat_to_cg,
                                            accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                        )?;
                                    }
                                    rows_one.push(r as u32);
                                    gids_one.push(cgi);
                                }
                                Look::Many(gs) => {
                                    let f0 = fk0_d[r];
                                    if f0 < lo0 {
                                        continue;
                                    }
                                    let i0 = (f0 as u64).wrapping_sub(lo0 as u64);
                                    if i0 >= len0 {
                                        continue;
                                    }
                                    let p0 = d0[i0 as usize];
                                    if p0 == u8::MAX {
                                        continue;
                                    }
                                    let f1 = fk1_d[r];
                                    if f1 < lo1 {
                                        continue;
                                    }
                                    let i1 = (f1 as u64).wrapping_sub(lo1 as u64);
                                    if i1 >= len1 {
                                        continue;
                                    }
                                    let p1 = d1[i1 as usize];
                                    if p1 == u8::MAX {
                                        continue;
                                    }
                                    matched += gs.len() as u64;
                                    vals.clear();
                                    for (a, fa) in p.aggs.iter().zip(&fast_args) {
                                        vals.push(fa.at(a, b, &epool, r)?);
                                    }
                                    for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                                        let flat = ((g as usize) * c0 + (p0 as usize)) * c1 + (p1 as usize);
                                        let mut cgi = flat_to_cg[flat];
                                        if cgi == u32::MAX {
                                            cgi = resolve_combo(
                                                flat, g, &[u32::from(p0), u32::from(p1)], st, maps, cg_ref, flat_to_cg,
                                                accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                            )?;
                                        }
                                        let gi = cgi as usize;
                                        hit[gi] = true;
                                        let base = gi * na;
                                        for (i, a) in p.aggs.iter().enumerate() {
                                            fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                                        }
                                    }
                                }
                            }
                        }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };

                if !specialized_done {
                    let key_col = KeyCol::new(&b.cols[pkey]);
                    let mut fk_cols: Vec<KeyCol<'_>> = Vec::with_capacity(ndims);
                    for &kid in &st.pkids {
                        fk_cols.push(KeyCol::new(&b.cols[st.dims[kid].fk]));
                    }
                    let mut pids = [0u32; 4];
                    'row: for r in 0..b.rows {
                        if has_local && !local_ok(&p.sides[ps], ptys, b, r) {
                            continue;
                        }
                        let Some(key) = key_col.get(r)? else { continue };
                        let lk = look(key);
                        if matches!(lk, Look::Miss) {
                            continue;
                        }
                        for j in 0..ndims {
                            let Some(fk) = fk_cols[j].get(r)? else { continue 'row };
                            let Some(pid) = maps[st.pkids[j]].get_id(fk) else { continue 'row };
                            pids[j] = pid;
                        }
                        match lk {
                            Look::Miss => unreachable!(),
                            Look::One(g) => {
                                let mut flat = g as usize;
                                for j in 0..ndims {
                                    flat = flat * counts[j] + pids[j] as usize;
                                }
                                let mut cgi = flat_to_cg[flat];
                                if cgi == u32::MAX {
                                    cgi = resolve_combo(
                                        flat, g, &pids[..ndims], st, maps, cg_ref, flat_to_cg,
                                        accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                    )?;
                                }
                                rows_one.push(r as u32);
                                gids_one.push(cgi);
                            }
                            Look::Many(gs) => {
                                matched += gs.len() as u64;
                                vals.clear();
                                for (a, fa) in p.aggs.iter().zip(&fast_args) {
                                    vals.push(fa.at(a, b, &epool, r)?);
                                }
                                for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
                                    let mut flat = g as usize;
                                    for j in 0..ndims {
                                        flat = flat * counts[j] + pids[j] as usize;
                                    }
                                    let mut cgi = flat_to_cg[flat];
                                    if cgi == u32::MAX {
                                        cgi = resolve_combo(
                                            flat, g, &pids[..ndims], st, maps, cg_ref, flat_to_cg,
                                            accs, hit, na, &mut tmp_pv, &mut tmp_ck,
                                        )?;
                                    }
                                    let gi = cgi as usize;
                                    hit[gi] = true;
                                    let base = gi * na;
                                    for (i, a) in p.aggs.iter().enumerate() {
                                        fold(&mut accs[base + i], a.f, a.ty, vals[i])?;
                                    }
                                }
                            }
                        }
                    }
                }

                if !rows_one.is_empty() {
                    matched += rows_one.len() as u64;
                    fold_selected_rows(&p.aggs, &fast_args, &epool, b, &rows_one, &gids_one, accs, hit)?;
                }
                return Ok(matched);
            }
        }
    }

    let mut ck = Vec::new();
    let mut pv = Vec::new();
    // The rows the fold takes, in one pass: past the local conjuncts, the
    // build's keys (one load, before any dimension is looked at) and a star
    // plan's dimensions. Each taken row's dimension fields are kept (`pvs`,
    // at `pvo`), so no row is looked up twice: the lookup columns and the
    // fold below read them (TPC-H Q8/Q9 looked every row of 60M up once per
    // lookup column and again in the fold).
    let mut sel: Vec<u32> = Vec::new();
    let mut hits: Vec<Pass1Hit> = Vec::new();
    let mut pvs: Vec<u8> = Vec::new();
    let mut pvo: Vec<u32> = vec![0];
    {
        let b: &ArrowBatch = b;
        let key_col = KeyCol::new(&b.cols[pkey]);
        let star_cols = sx.map(|(st, maps, _)| star::ProbeDimCols::new(st, maps, b));
        for r in 0..b.rows {
            if has_local && !local_ok(&p.sides[ps], ptys, b, r) {
                continue;
            }
            let Some(key) = key_col.get(r)? else { continue };
            let h = match look(key) {
                Look::Miss => continue,
                Look::One(g) => Pass1Hit::One(g),
                Look::Many(_) => Pass1Hit::ManyKey(key),
            };
            if let (Some((st, maps, _)), Some(sc)) = (sx, star_cols.as_ref()) {
                if !star::probe_row_bound(st, maps, b, sc, r, &mut pv)? {
                    continue;
                }
                pvs.extend_from_slice(&pv);
                pvo.push(u32::try_from(pvs.len()).map_err(|_| bad("a probe batch's dimension fields past 4 GiB"))?);
            }
            sel.push(r as u32);
            hits.push(h);
        }
    }
    let pv_of = |i: usize| -> &[u8] {
        if pvo.len() > 1 {
            &pvs[pvo[i] as usize..pvo[i + 1] as usize]
        } else {
            &[]
        }
    };
    // Dimensions' values the aggregates read: into the batch's lookup
    // columns, for the taken rows (in place; no row allocates).
    if let Some((st, _, _)) = sx.filter(|x| !x.0.plookups.is_empty()) {
        let n = b.rows;
        for &(at, pi, kind) in &st.plookups {
            let mut valid = vec![false; n];
            let mut i128s = Vec::new();
            let mut f64s = Vec::new();
            let mut i64s = Vec::new();
            match kind {
                ArrowKind::Decimal { .. } => i128s = vec![0i128; n],
                ArrowKind::Float32 | ArrowKind::Float64 => f64s = vec![0f64; n],
                ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 => i64s = vec![0i64; n],
                k => return Err(unsupported(format!("an aggregate reading a dimension's {k:?} column"))),
            }
            for (i, &r) in sel.iter().enumerate() {
                let r = r as usize;
                let Some((t, v)) = nth_field(pv_of(i), pi) else { continue };
                if t == 0 {
                    continue;
                }
                valid[r] = true;
                match kind {
                    ArrowKind::Decimal { .. } => i128s[r] = i128::from_le_bytes(v.try_into().unwrap_or([0; 16])),
                    ArrowKind::Float32 | ArrowKind::Float64 => f64s[r] = f64::from_le_bytes(v.try_into().unwrap_or([0; 8])),
                    _ => i64s[r] = i64::from_le_bytes(v.try_into().unwrap_or([0; 8])),
                }
            }
            let validity = bitmap(&valid);
            b.cols[at] = match kind {
                ArrowKind::Decimal { .. } => FinishedCol::Dec128 { validity, data: i128s },
                ArrowKind::Float32 | ArrowKind::Float64 => FinishedCol::F64 { validity, data: f64s },
                _ => FinishedCol::I64 { validity, data: i64s },
            };
        }
    }
    let b: &ArrowBatch = b;
    // The arguments a column at a time over the batch, unless few rows are
    // taken (then each taken row's alone). Direct columns borrow in place.
    let dense = sel.len() * 8 >= b.rows;
    let (epool, fast_args) = FastArg::bind_all(&p.aggs, b, dense);
    let mut vals: Vec<Num> = Vec::with_capacity(na);
    let mut pf_buf: Vec<(u8, &[u8])> = Vec::with_capacity(8);
    let need_pf = sx.is_some_and(|(st, _, _)| !st.cross.is_empty() || pgroup || !st.pflags.is_empty());
    // 256-slot direct-mapped L1 combined-group cache for `pgroup` queries (e.g. TPC-H Q7/Q8/Q9).
    let mut cg_cache: Vec<(u32, [u8; 24], u8, u32)> = vec![(u32::MAX, [0u8; 24], 0, u32::MAX); 256];
    for (i, &r) in sel.iter().enumerate() {
        let r = r as usize;
        let pv = pv_of(i);
        // An OR over both tables: the branches this probe row holds.
        let pm: u64 = if p.orx.is_empty() {
            0
        } else {
            let m = p.orx.iter().enumerate().filter(|(_, x)| x.1.as_ref().is_none_or(|pe| peval(pe, b, r, ptys) == Some(true))).fold(0u64, |m, (i, _)| m | (1 << i));
            if m == 0 {
                continue;
            }
            m
        };
        let one;
        let gs: &[u32] = match hits[i] {
            Pass1Hit::One(g) => {
                one = [g];
                &one
            }
            Pass1Hit::ManyKey(key) => match look(key) {
                Look::Miss => continue,
                Look::One(g) => {
                    one = [g];
                    &one
                }
                Look::Many(s) => s,
            },
        };
        matched += gs.len() as u64;
        // The aggregate arguments once per probe row, folded per match.
        vals.clear();
        for (a, fa) in p.aggs.iter().zip(&fast_args) {
            // A CASE over the build table is valued per matched group below.
            // A text MIN/MAX reads its column at the fold below.
            vals.push(if matches!(a.arg, Some(VExpr::CaseB { .. })) || a.txt.is_some() { Num::Null } else { fa.at(a, b, &epool, r)? });
        }
        let pf: Option<&[(u8, &[u8])]> = if need_pf {
            group_fields_into(pv, &mut pf_buf);
            Some(pf_buf.as_slice())
        } else {
            None
        };
        for &g in gs {
            if let Some(dl) = deadline {
                deadline_ticks = deadline_ticks.wrapping_add(1);
                if (deadline_ticks & 4095) == 0 && std::time::Instant::now() >= dl {
                    return Err(crate::read::sql_timeout_error(
                        "exceeded execution time limit during join evaluation",
                    ));
                }
            }
            // A branch whose build condition (bit) and probe condition both hold.
            if !p.orx.is_empty() {
                let bm = gflags.map_or(0, |f| f[g as usize]);
                let ok = p.orx.iter().enumerate().any(|(i, x)| pm & (1 << i) != 0 && x.0.is_none_or(|bit| bm & (1 << bit) != 0));
                if !ok {
                    matched -= 1;
                    continue;
                }
            }
            if let (Some((st, _, gc)), Some(pf)) = (sx, pf) {
                if !st.cross.is_empty() && !star::cross_ok(st, gc, g, pf) {
                    matched -= 1;
                    continue;
                }
            }
            // The accumulators' group: the build's, or with probe-side GROUP
            // BY fields the (build group, those fields) pair's.
            let gi = match (pgroup, sx, pf, cg.as_deref_mut()) {
                (true, Some((st, _, _)), Some(pf), Some(cg)) => {
                    ck.clear();
                    ck.extend_from_slice(&g.to_le_bytes());
                    for &i in &st.pgroup {
                        let (t, v) = pf[i];
                        ck.push(t);
                        if t != 0 {
                            ck.extend_from_slice(&(v.len() as u32).to_le_bytes());
                            ck.extend_from_slice(v);
                        }
                    }
                    let prev_len = cg.keys.len();
                    let prev_mb = cg.bytes >> 20;
                    let tail = &ck[4..];
                    let c = if tail.len() <= 24 {
                        let slot = ((g as usize).wrapping_mul(31)
                            ^ (tail.first().copied().unwrap_or(0) as usize)
                            ^ ((tail.last().copied().unwrap_or(0) as usize) << 3)
                            ^ ((tail.get(tail.len() >> 1).copied().unwrap_or(0) as usize) << 1)
                            ^ tail.len())
                            & 255;
                        let entry = &mut cg_cache[slot];
                        if entry.3 != u32::MAX
                            && entry.0 == g
                            && entry.2 as usize == tail.len()
                            && &entry.1[..tail.len()] == tail
                        {
                            entry.3 as usize
                        } else {
                            let id = cg.id(&ck)?;
                            entry.0 = g;
                            entry.1[..tail.len()].copy_from_slice(tail);
                            entry.2 = tail.len() as u8;
                            entry.3 = id;
                            id as usize
                        }
                    } else {
                        cg.id(&ck)? as usize
                    };
                    if accs.len() < (c + 1) * na {
                        accs.resize((c + 1) * na, Acc::None);
                    }
                    if hit.len() <= c {
                        hit.resize(c + 1, false);
                    }
                    // B231: Check group memory budget mid-probe whenever new groups
                    // accumulate (every 1024 new groups or every +1 MiB of key bytes,
                    // whichever comes first) so large text/JSON keys or many-to-many joins
                    // cannot blow past a 256 MB cage within a single batch.
                    if cg.keys.len() > prev_len
                        && ((cg.keys.len() & 1023) == 0 || (cg.bytes >> 20) > prev_mb)
                    {
                        groups_check(cg, accs.len(), hit.len())?;
                    }
                    c
                }
                _ => g as usize,
            };
            hit[gi] = true;
            let base = gi * na;
            for (i, a) in p.aggs.iter().enumerate() {
                let v = match &a.arg {
                    Some(VExpr::CaseB { arms, els, side }) => {
                        // The build group's flags, or a probe dimension's
                        // (the field its payload carries).
                        let m = match (*side >= 2, sx, pf) {
                            (true, Some((st, _, _)), Some(pf)) => {
                                let at = st.pflags.iter().find(|x| x.0 == side - 2).ok_or_else(|| bad("a CASE's dimension without its flags"))?.1;
                                i64::from_le_bytes(pf[at].1.try_into().map_err(|_| bad("a flag field"))?) as u64
                            }
                            _ => gflags.ok_or_else(|| bad("a CASE over the build table without its flags"))?[g as usize],
                        };
                        match arms.iter().find(|x| m & (1 << x.0) != 0).map(|x| &x.1).or(els.as_deref()) {
                            Some(x) => coerce(eval(x, b, r)?, type_of(x)?, a.ty.unwrap_or(Ty::Int))?,
                            None => Num::Null,
                        }
                    }
                    _ => vals[i],
                };
                match a.txt {
                    Some(pad) => fold_text(&mut accs[base + i], a.f, pad, text_at(a, b, r)?)?,
                    None => fold(&mut accs[base + i], a.f, a.ty, v)?,
                }
            }
        }
    }
    // Text MIN/MAX values grow as the probe folds (the build's groups were
    // priced when built): past the group budget the statement is answered
    // in parts like any other groups past theirs.
    if p.aggs.iter().any(|a| a.txt.is_some()) {
        let held = text_bytes() + (accs.len() * std::mem::size_of::<Acc>()) as u64;
        if held > group_budget() {
            return Err(bad(format!("text MIN/MAX of {} groups ({held} B): {GROUPS_OVER} ({} B)", hit.len(), group_budget())));
        }
        shared_sql_track_group(held)?;
    }
    Ok(matched)
}

/// The probe of a join over Postgres page ranges whose key ranges are known
/// (idea 1c): each part is scanned with the key filter of its own key range
/// only, and a part starts the moment the build has passed its last key, so
/// the server scans while the build still reads.
struct Early {
    parts: Vec<Part>,
    /// Parts by the key their range ends at.
    order: Vec<usize>,
    next: usize,
    live: Vec<Rows>,
    probed: u64,
    matched: u64,
}

impl Early {
    fn new(parts: Vec<Part>) -> Early {
        let mut order: Vec<usize> = (0..parts.len()).collect();
        order.sort_by_key(|&i| parts[i].keys.map_or(i64::MIN, |k| k.1));
        Early { parts, order, next: 0, live: Vec::new(), probed: 0, matched: 0 }
    }

    /// Start every part whose keys within [lo, hi] all lie at or below `upto`.
    async fn start(&mut self, side: &Side, col: &str, lo: i64, hi: i64, upto: i64, bits: &dyn Fn(i64, i64) -> Vec<u8>) -> Result<()> {
        while self.next < self.order.len() {
            let part = self.parts[self.order[self.next]].clone();
            let Some((a, b)) = part.keys.map(|(x, y)| (x.max(lo), y.min(hi))).filter(|(x, y)| x <= y) else {
                self.next += 1;
                continue;
            };
            if b > upto {
                break;
            }
            self.next += 1;
            let upper = part.pages.1.map(|u| format!(" AND ctid < '({u},0)'::tid")).unwrap_or_default();
            let push = format!("ctid >= '({},0)'::tid{upper} AND ({})", part.pages.0, key_filter_sql(col, a, b, &bits(a, b)));
            self.live.push(open_filtered(side, Some(format!("{col} BETWEEN {a} AND {b}")), Some(1), Some(push)).await?);
            if dbg() {
                eprintln!("[sql]   part [{a}..{b}] scanning, cpu={:.2}s", cpu_s());
            }
        }
        Ok(())
    }

    /// Fold whatever the live parts have ready; `wait` = until all are done.
    #[allow(clippy::too_many_arguments)]
    async fn drain<'m>(
        &mut self,
        p: &Plan,
        ptys: &[Option<Ty>],
        pkey: usize,
        look: &dyn Fn(i64) -> Look<'m>,
        ngroups: usize,
        accs: &mut Vec<Acc>,
        hit: &mut Vec<bool>,
        wait: bool,
    ) -> Result<()> {
        loop {
            let mut moved = false;
            let mut i = 0;
            while i < self.live.len() {
                match self.live[i].try_recv()? {
                    Some(Some(mut b)) => {
                        self.probed += b.rows as u64;
                        self.matched += fold_probe(p, ptys, pkey, &mut b, look, None, ngroups, accs, hit, None, None, None, None)?;
                        moved = true;
                    }
                    Some(None) => {
                        self.live.swap_remove(i);
                        moved = true;
                        continue;
                    }
                    None => {}
                }
                i += 1;
            }
            if !wait || self.live.is_empty() {
                return Ok(());
            }
            if !moved {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        }
    }
}

async fn open(side: &Side, extra: Option<String>, parallel: Option<usize>) -> Result<Rows> {
    open_filtered(side, extra, parallel, None).await
}

/// A side's batches as the plan reads them: the server's columns, and the
/// virtual ones (`Side::virt`) computed into their read positions.
struct Rows {
    h: ReadHandle,
    slots: Option<Vec<Slot>>,
}

#[derive(Clone, Copy)]
enum Slot {
    /// The source batch's column `i`.
    Src(usize),
    /// The civil year of the source batch's column `i` (a date, or a
    /// timestamp in microseconds when `true`).
    Year(usize, bool),
    /// A dimension's value the probe fills (NULL here).
    Lookup,
    /// `SUBSTRING` of the source batch's text column `i`.
    Substr(usize, i64, Option<i64>),
    /// EXTRACT (`false`) or date_trunc (`true`) of the source batch's date
    /// or timestamp (`ts`) column `i`.
    Part(usize, bool, DPart, bool),
}

/// Year of a day count from 1970-01-01 (Hinnant's civil_from_days).
fn year_of_days(z: i64) -> i32 {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2)) as i32
}

fn year_col(c: &FinishedCol, ts: bool) -> FinishedCol {
    match (c, ts) {
        (FinishedCol::I32 { validity, data }, false) => FinishedCol::I32 { validity: validity.clone(), data: data.iter().map(|&d| year_of_days(i64::from(d))).collect() },
        (FinishedCol::I64 { validity, data }, true) => {
            FinishedCol::I32 { validity: validity.clone(), data: data.iter().map(|&u| year_of_days(u.div_euclid(86_400_000_000))).collect() }
        }
        (other, _) => {
            // Not a date: every value NULL (the planner allows dates only).
            let n = match other {
                FinishedCol::I32 { data, .. } => data.len(),
                FinishedCol::I64 { data, .. } => data.len(),
                _ => 0,
            };
            FinishedCol::I32 { validity: Some(vec![0; n.div_ceil(8)]), data: vec![0; n] }
        }
    }
}

/// SQL `SUBSTRING(t FROM from FOR len)` of each value: characters, 1-based;
/// a start before 1 eats into the length, as the standard has it.
fn substr_col(c: &FinishedCol, from: i64, len: Option<i64>) -> FinishedCol {
    let FinishedCol::Utf8 { validity, offsets, data } = c else {
        let n = match c {
            FinishedCol::I32 { data, .. } => data.len(),
            FinishedCol::I64 { data, .. } => data.len(),
            _ => 0,
        };
        return FinishedCol::Utf8 { validity: Some(vec![0; n.div_ceil(8)]), offsets: vec![0; n + 1], data: Vec::new() };
    };
    let mut out = Vec::with_capacity(data.len() / 2);
    let mut offs = Vec::with_capacity(offsets.len());
    offs.push(0i32);
    let (skip, take) = substr_bounds(from, len);
    for w in offsets.windows(2) {
        let t = std::str::from_utf8(&data[w[0] as usize..w[1] as usize]).unwrap_or("");
        let mut it = t.char_indices().skip(skip);
        if let Some((a, _)) = it.next() {
            let b = match take {
                Some(0) => a,
                Some(n) => t[a..].char_indices().nth(n).map_or(t.len(), |(i, _)| a + i),
                None => t.len(),
            };
            out.extend_from_slice(&t.as_bytes()[a..b]);
        }
        offs.push(out.len() as i32);
    }
    FinishedCol::Utf8 { validity: validity.clone(), offsets: offs, data: out }
}

/// Characters skipped and taken (`None`: to the end) by `SUBSTRING(… FROM
/// from FOR len)`.
fn substr_bounds(from: i64, len: Option<i64>) -> (usize, Option<usize>) {
    let skip = usize::try_from(from - 1).unwrap_or(0);
    let take = len.map(|l| usize::try_from(l + from.min(1) - 1).unwrap_or(0));
    (skip, take)
}

impl Rows {
    fn of(h: ReadHandle, side: &Side) -> Rows {
        Self::of_reordered(h, side, None)
    }

    fn of_reordered(h: ReadHandle, side: &Side, orig_to_wire: Option<&[usize]>) -> Rows {
        if side.virt.is_empty() && side.lookups.is_empty() && orig_to_wire.is_none() {
            return Rows { h, slots: None };
        }
        let virt_of = |c: usize| side.virt.iter().find(|v| v.0 == c).map(|v| (v.1, v.2));
        let lookup = |c: usize| side.lookups.iter().any(|v| v.0 == c);
        let src: Vec<usize> = side.read.iter().copied().filter(|&c| virt_of(c).is_none() && !lookup(c)).collect();
        let wire_at = |orig: usize| orig_to_wire.map_or(orig, |m| m[orig]);
        let slots = side
            .read
            .iter()
            .map(|&c| match virt_of(c) {
                None if lookup(c) => Slot::Lookup,
                None => Slot::Src(wire_at(src.iter().position(|&x| x == c).expect("a source column"))),
                Some((base, how)) => {
                    let at = wire_at(src.iter().position(|&x| x == base).expect("a virtual column's base is read"));
                    match how {
                        Virt::Year => Slot::Year(at, matches!(side.schema[base].kind, ArrowKind::TimestampUtc | ArrowKind::TimestampNaive)),
                        Virt::Substr(from, len) => Slot::Substr(at, from, len),
                        Virt::Part(p) | Virt::Trunc(p) => Slot::Part(
                            at,
                            matches!(side.schema[base].kind, ArrowKind::TimestampUtc | ArrowKind::TimestampNaive),
                            p,
                            matches!(how, Virt::Trunc(_)),
                        ),
                    }
                }
            })
            .collect();
        Rows { h, slots: Some(slots) }
    }

    fn aug(&self, b: ArrowBatch) -> ArrowBatch {
        let Some(sl) = &self.slots else { return b };
        let years: Vec<Option<FinishedCol>> = sl.iter().map(|s| match *s {
            Slot::Year(i, ts) => Some(year_col(&b.cols[i], ts)),
            Slot::Substr(i, from, len) => Some(substr_col(&b.cols[i], from, len)),
            Slot::Part(i, ts, p, trunc) => Some(dpart_col(&b.cols[i], ts, p, trunc)),
            Slot::Lookup => Some(FinishedCol::I64 { validity: Some(vec![0; b.rows.div_ceil(8)]), data: vec![0; b.rows] }),
            Slot::Src(_) => None,
        }).collect();
        let mut src: Vec<Option<FinishedCol>> = b.cols.into_iter().map(Some).collect();
        let cols = sl
            .iter()
            .zip(years)
            .map(|(s, y)| match *s {
                Slot::Src(i) => src[i].take().unwrap_or_else(|| FinishedCol::I32 { validity: None, data: Vec::new() }),
                Slot::Year(..) | Slot::Lookup | Slot::Substr(..) | Slot::Part(..) => y.expect("computed"),
            })
            .collect();
        ArrowBatch { rows: b.rows, cols, pre_gids: b.pre_gids }
    }

    /// (Measured: the time a side's rows are waited for.)
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn recv(&mut self) -> Result<Option<ArrowBatch>> {
        Ok(self.h.recv().await?.map(|b| self.aug(b)))
    }

    fn try_recv(&mut self) -> Result<Option<Option<ArrowBatch>>> {
        Ok(self.h.try_recv()?.map(|o| o.map(|b| self.aug(b))))
    }

    fn cancel(&mut self) {
        self.h.cancel()
    }

    fn recycle(&self, b: ArrowBatch) {
        if self.slots.is_none() {
            self.h.recycle(b);
        }
    }
}

/// [`open`] with a trusted server-side filter (`push_where`: the join's key
/// filter) on every span, one span per pipe.
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn open_filtered(side: &Side, extra: Option<String>, parallel: Option<usize>, push: Option<String>) -> Result<Rows> {
    open_gated(side, extra, parallel, push, Vec::new()).await
}

/// [`open_filtered`] with row gates the decoder applies ([`KeyGate`]).
async fn open_gated(side: &Side, extra: Option<String>, parallel: Option<usize>, push: Option<String>, gates: Vec<Arc<KeyGate>>) -> Result<Rows> {
    open_gated_hint(side, extra, parallel, push, gates, None).await
}

/// [`open_gated`] with an optional `(key_col, lo, hi)` span-splitting hint so
/// MySQL skips unfiltered `MIN/MAX` and dead spans outside `[lo..hi]`.
async fn open_gated_hint(
    side: &Side,
    extra: Option<String>,
    parallel: Option<usize>,
    push: Option<String>,
    gates: Vec<Arc<KeyGate>>,
    key_range_hint: Option<(String, i64, i64)>,
) -> Result<Rows> {
    open_gated_hint_ex(side, extra, parallel, push, gates, key_range_hint, false, 0).await
}

#[allow(clippy::too_many_arguments)]
async fn open_gated_hint_ex(
    side: &Side,
    extra: Option<String>,
    parallel: Option<usize>,
    push: Option<String>,
    gates: Vec<Arc<KeyGate>>,
    key_range_hint: Option<(String, i64, i64)>,
    slow_start_first_file: bool,
    consumer_reserve: u64,
) -> Result<Rows> {
    // A source with few connections free: at most the statement's cap.
    let parallel = match (serial_cap(), side.dialect) {
        (Some(c), Dialect::Pg | Dialect::My) => Some(parallel.map_or(c, |p| p.min(c)).max(1)),
        _ => parallel,
    };
    let mut conj = side.conj.clone();
    conj.extend(extra);
    // One pipe on an unpinned source: one span too, or the read would hold a
    // second connection to export a snapshot for its spans (p5).
    let one = serial_cap() == Some(1) && !side.url.contains("__apitap_snapshot=");
    let max_spans = if one {
        Some(1)
    } else if push.is_some() {
        parallel
    } else if side.dialect == Dialect::My && key_range_hint.is_some() {
        // 1 prepared statement per pipe over the known `[lo..hi]` key range
        // instead of 4x tiny sub-spans (cuts MySQL prepare/execute round-trips).
        parallel
    } else {
        None
    };
    let mut cols_opt: Option<Vec<String>> = (!side.whole).then(|| {
        side.read
            .iter()
            .filter(|&&c| !side.virt.iter().any(|v| v.0 == c) && !side.lookups.iter().any(|v| v.0 == c))
            .map(|&c| side.schema[c].name.clone())
            .collect()
    });
    // Place gated wire columns FIRST (sorted by tightest gate density ascending)
    // so both PG `gate_skips` and MySQL `my_wire_gates_pass` reject 80-99.99% of
    // rows at wire column 0 without scanning past NUMERIC/CHAR payload fields.
    let mut gates = gates;
    let mut orig_to_wire: Option<Vec<usize>> = None;
    if let Some(cols) = cols_opt.as_mut() {
        if matches!(side.dialect, Dialect::Pg | Dialect::My)
            && side.computed.is_empty()
            && !gates.is_empty()
            && cols.len() > 1
            && gates.iter().all(|g| g.col < cols.len())
        {
            let mut order: Vec<usize> = (0..cols.len()).collect();
            let col_dens = |orig: usize| -> f64 {
                gates
                    .iter()
                    .filter(|g| g.col == orig)
                    .map(|g| g.density())
                    .fold(2.0_f64, f64::min)
            };
            order.sort_by(|&a, &b| col_dens(a).total_cmp(&col_dens(b)));
            if order.iter().enumerate().any(|(i, &orig)| i != orig) {
                let mut map = vec![0usize; cols.len()];
                for (new_pos, &orig) in order.iter().enumerate() {
                    map[orig] = new_pos;
                }
                let reordered: Vec<String> = order.iter().map(|&orig| cols[orig].clone()).collect();
                *cols = reordered;
                gates = gates.iter().map(|g| Arc::new(g.with_col(map[g.col]))).collect();
                orig_to_wire = Some(map);
            }
        }
    }
    let batch_bytes = (!gates.is_empty() && gate_density(&gates) <= 0.25).then_some(1 << 20);
    let opts = ReadOptions {
        max_spans,
        push_where: push,
        parallel,
        batch_bytes,
        columns: cols_opt,
        where_sql: (!conj.is_empty()).then(|| conj.iter().map(|c| format!("({c})")).collect::<Vec<_>>().join(" AND ")),
        computed: side.computed.clone(),
        gates,
        key_range_hint,
        consumer_reserve,
        slow_start_first_file,
        source_deadline: sql_deadline(),
        ..Default::default()
    };
    Ok(Rows::of_reordered(
        crate::read::read_start(&side.url, &side.table, &opts).await?,
        side,
        orig_to_wire.as_deref(),
    ))
}

/// Pipes a probe read takes at `cores`: twice the cores (a probe is
/// decode-bound), unless the server filters the side by its own WHERE and
/// little is held: then the read waits on the server's scan, not on the
/// decode (TPC-H Q19 decoded 2.6M of the 60M rows its server scanned, at 4 s
/// of CPU in a 19 s wall), and more scans run beside each other. So too when
/// the decoder's gates drop most rows (TPC-H Q5 decoded 364K of 60M and
/// waited 29 s on two scans). The memory
/// left still bounds it (`read_pipes_for`); a large map keeps the kernel's
/// socket memory in mind (five pipes beside 57 MiB were OOM-killed).
fn probe_pipe_cap(cores: f64, side: &Side, held: u64, density: f64) -> usize {
    // At least four when the decode is light (a gate to an eighth) or the
    // map small: under a core such a probe waits on the server more than it
    // decodes (TPC-H Q12 at 0.5 core: 25% CPU at 2 pipes, 14.7 s → 11.7 s
    // at 4; Q10 30.1 → 23.3 s). A heavy decode beside a large map keeps two:
    // the T2 join (a quarter through, 64 MiB held) peaked at 243 MB of 256
    // at four.
    // 40 MiB: the statement's pinned Postgres snapshots hold their
    // connections from the start (~7 MiB resident), and at 32 a light read
    // beside them (TPC-H Q22's orders keys, 34 MiB held) fell to two pipes,
    // 15 s → 26 s. Far under the 64 MiB that peaked at 243 MB with four.
    // A stage table (no server) keeps 32: more pipes over local rows bought
    // TPC-H Q20 nothing and held 14-29 MB more.
    // The thresholds below are fractions of the limit (32 / 40 / 48 / 96 MiB
    // at 256 MiB: `ledger::held_thresholds`).
    let [t32, t40, t48, t96, _] = ledger::held_thresholds();
    let light = if side.dialect == Dialect::Other { t32 } else { t40 };
    let floor = if density <= 1.0 / 8.0 || held <= light { PROBE_MIN_PIPES } else { 2 };
    let cap = ((cores.ceil() as usize) * 2).max(floor);
    if (!side.conj.is_empty() && held <= t48) || (density <= 0.25 && held <= t96) {
        cap.max(SERVER_SCAN_PIPES)
    } else if density <= 0.35 && held <= t96 {
        // Selective wire gate: the decode is small and the pipes' memory flat.
        cap.max(GATED_SCAN_PIPES)
    } else {
        cap
    }
}

/// The fewest pipes a probe's CPU cap allows ([`probe_pipe_cap`]); the
/// memory left still bounds it, except for a gated probe (below).
const PROBE_MIN_PIPES: usize = 4;

/// Scans a probe gated to an eighth of its keys runs at once
/// ([`probe_pipe_cap`]).
const GATED_SCAN_PIPES: usize = 6;

/// The share of the key range the tightest gate lets through (1: none).
fn gate_density(gates: &[Arc<KeyGate>]) -> f64 {
    gates.iter().map(|g| g.density()).fold(1.0, f64::min)
}

/// A gate selective enough that its probe waits on the server's scan, not
/// on the decode ([`probe_pipe_cap`]): it lets a sixteenth of the keys or
/// fewer through. TPC-H Q7's lets a quarter through, decodes 18M rows, and at
/// eight pipes only took more memory (248 MB of a 256 MB cage).
fn selective(gates: &[Arc<KeyGate>]) -> bool {
    gates.iter().any(|g| g.density() <= 1.0 / 16.0)
}

/// Scans a filtered probe side runs at once ([`probe_pipe_cap`]).
const SERVER_SCAN_PIPES: usize = 8;

/// A probe read started beside the build (`join_pass`): its handle, the
/// batches taken from it meanwhile and their bytes, and the room for them.
struct Pre {
    rows: Rows,
    buf: Vec<ArrowBatch>,
    bytes: u64,
    room: u64,
    done: bool,
}

/// Memory a probe read started beside the build may hold (an eighth of the
/// limit), or `None` below 1 GiB: a small cage has no room for the batches
/// and a second set of pipes beside the build (a 256 MB one peaks past 200
/// MB with them one after the other), so it reads as it did.
fn pre_room() -> Option<u64> {
    if std::env::var("APITAP_SQL_PREFETCH").is_ok_and(|v| v == "0") || opt_in("APITAP_SQL_KEY_FILTER") || serial_cap().is_some() {
        return None;
    }
    let m = crate::pipeline::mem_limit_bytes().unwrap_or(8 << 30);
    (m >= 1 << 30).then_some(m / 8)
}

/// The probe side's filter for a pass over [lo, hi]: the key range, and on
/// Postgres the pages the range lies in.
fn probe_extra(p: &Plan, ps: usize, between_of: &dyn Fn(usize, i64, i64) -> Option<String>, parts: &std::sync::Mutex<Option<Vec<Part>>>, lo: i64, hi: i64) -> Option<String> {
    let narrow = match parts.lock().unwrap_or_else(|e| e.into_inner()).as_deref() {
        Some(parts) if p.sides[ps].dialect == Dialect::Pg => ctid_span(parts, lo, hi),
        _ => None,
    };
    match (between_of(ps, lo, hi), narrow) {
        (Some(b), Some(n)) => Some(format!("{b} AND {n}")),
        (b, None) => b,
        (None, n) => n,
    }
}

// A gate costs at most `ledger::gate_max_bytes()` (a sixteenth of the
// limit: 16 MiB, 134M keys, at 256 MiB).

/// Side `side`'s read position `pos` as a column of its server read, when a
/// gate can be placed on it: an integer column the server sends (not a
/// virtual or lookup one) of a Postgres side read by columns.
fn gate_col(side: &Side, pos: usize) -> Option<usize> {
    if (!matches!(side.dialect, Dialect::Pg | Dialect::My) && !crate::ice_read::is_iceberg_url(&side.url))
        || side.whole
        || !side.computed.is_empty()
        || std::env::var("APITAP_SQL_GATE").is_ok_and(|v| v == "0")
    {
        return None;
    }
    let local = |x: usize| side.virt.iter().any(|v| v.0 == x) || side.lookups.iter().any(|v| v.0 == x);
    let c = *side.read.get(pos)?;
    if local(c) || !matches!(side.schema[c].kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64) {
        return None;
    }
    let idx = side.read.iter().filter(|&&x| !local(x)).position(|&x| x == c)?;
    Some(idx)
}

/// A gate on `side`'s read position `pos` letting through `n` keys of
/// [lo, hi] (`fill` sets them): `None` when no gate can be placed, the range
/// is too wide, or half the keys or more pass (a gate that drops little
/// only costs its checks).
fn gate_of(side: &Side, pos: usize, lo: i64, hi: i64, n: u64, fill: impl FnOnce(&mut KeyGate)) -> Option<Arc<KeyGate>> {
    let col = gate_col(side, pos)?;
    let span = u64::try_from(hi as i128 - lo as i128 + 1).ok()?;
    if KeyGate::bytes_for(span) > ledger::gate_max_bytes() || n.saturating_mul(2) >= span {
        return None;
    }
    let mut g = KeyGate::new(col, lo, hi)?;
    fill(&mut g);
    Some(Arc::new(g))
}

/// Gates for a read of `side` from the dimensions its columns must be in:
/// (read position, dimension map) pairs.
fn dim_gates(side: &Side, of: &[(usize, &star::DimMap)]) -> Vec<Arc<KeyGate>> {
    of.iter()
        .filter_map(|&(pos, m)| {
            let (lo, hi) = m.key_span()?;
            gate_of(side, pos, lo, hi, m.key_count(), |g| m.for_each_key(|k| g.set(k)))
        })
        .collect()
}

/// Ultra-sparse `IN (<= 256 keys)` SQL clauses for `side` from small loaded
/// dimension maps (`of`: `(read position, DimMap)` pairs).
fn dim_sparse_in_clauses(side: &Side, of: &[(usize, &star::DimMap)]) -> Vec<String> {
    if !semi::sparse_in_enabled() || !matches!(side.dialect, Dialect::Pg | Dialect::My) || side.whole {
        return Vec::new();
    }
    let mut out = Vec::new();
    for &(pos, m) in of {
        let cnt = m.key_count();
        if cnt == 0 || cnt > semi::SPARSE_IN_MAX_KEYS as u64 {
            continue;
        }
        let Some(&c) = side.read.get(pos) else { continue };
        if side.virt.iter().any(|v| v.0 == c)
            || side.lookups.iter().any(|v| v.0 == c)
            || !matches!(side.schema[c].kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64)
        {
            continue;
        }
        let mut ks = Vec::with_capacity(cnt as usize);
        m.for_each_key(|k| ks.push(k));
        if let Some(sql) = semi::format_sparse_in(side.dialect, &side.schema[c].name, ks) {
            out.push(sql);
        }
    }
    out
}

/// A heavy pushdown, off unless asked for (`=1`): the source database is
/// only asked to scan and send — the expression pushdown (idea 6) and the
/// join's key bitmap (idea 9) hand it the engine's work, so a measured run
/// would credit the server's cores to apitap. Both stay as opt-ins for a
/// deployment whose database has cores to spare.
fn opt_in(var: &str) -> bool {
    std::env::var(var).is_ok_and(|v| v == "1")
}

fn dbg() -> bool {
    std::env::var("APITAP_DEBUG").is_ok()
}

/// This process's CPU seconds so far (user + system), for the debug lines.
fn cpu_s() -> f64 {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let rest = &s[s.rfind(')')? + 2..];
            let f: Vec<&str> = rest.split_whitespace().collect();
            Some((f.get(11)?.parse::<f64>().ok()? + f.get(12)?.parse::<f64>().ok()?) / 100.0)
        })
        .unwrap_or(0.0)
}

/// Run `query` and land its answer in `dst_url` as `table`, through the
/// ordinary transfer: the destination's types, staging, atomic swap and lock.
pub async fn run_into(
    query: &str,
    sources: &HashMap<String, String>,
    dst_url: &str,
    table: &str,
    opts: &crate::TransferOptions,
) -> Result<crate::TransferReport> {
    run_into_with_timeout(query, sources, dst_url, table, opts, None).await
}

/// [`run_into`] with an optional execution timeout enforced on source
/// databases (B225) and cooperatively during CPU-bound joins (B230).
pub async fn run_into_with_timeout(
    query: &str,
    sources: &HashMap<String, String>,
    dst_url: &str,
    table: &str,
    opts: &crate::TransferOptions,
    timeout: Option<std::time::Duration>,
) -> Result<crate::TransferReport> {
    if opts.mode != crate::Mode::Replace {
        return Err(bad("apitap.sql(dest=...) lands with mode='replace' (the answer is recomputed whole)"));
    }
    let deadline = timeout.map(|d| std::time::Instant::now() + d);
    // The answer as it comes: a stage table past its budget lands a chunk at
    // a time (an answer of millions of rows held whole was OOM-killed in a
    // 256 MB cage before a destination saw a row).
    let a = statement_scope_with_deadline(deadline, async {
        let (srcs, held) = pin_statement(query, sources).await?;
        let a = match dry_pass(query, &srcs).await {
            Ok(()) => stage::run_answer(query, &srcs).await,
            Err(e) => Err(e),
        };
        for h in held {
            h.close().await;
        }
        a
    })
    .await;
    let reg = match a? {
        Answer::Rows(r) => crate::source::sqlresult::register(r),
        Answer::Table(t) => crate::source::sqlresult::register_table(t),
    };
    let r = crate::transfer(&reg.url, dst_url, table, opts).await;
    drop(reg);
    r
}

/// SQL for `e` over side `s`'s columns, when Postgres evaluates it exactly as
/// apitap would: integer and decimal `+ - *` (numeric keeps every digit; its
/// product scale is the sum of the scales, as `type_of` has it). `None` for
/// anything else.
fn pg_sql(side: &Side, e: &VExpr) -> Option<String> {
    Some(match e {
        VExpr::Col(i, k) if matches!(k, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 | ArrowKind::Decimal { .. }) => {
            quote(Dialect::Pg, &side.schema[side.read[*i]].name)
        }
        VExpr::Int(v) => format!("{v}::numeric"),
        VExpr::Dec(v, sc) => {
            let neg = *v < 0;
            let d = v.unsigned_abs().to_string();
            let sc = *sc as usize;
            let d = if d.len() <= sc { format!("{}{d}", "0".repeat(sc + 1 - d.len())) } else { d };
            let (w, f) = d.split_at(d.len() - sc);
            format!("{}{w}{}{f}::numeric", if neg { "-" } else { "" }, if sc > 0 { "." } else { "" })
        }
        VExpr::Neg(x) => format!("(-({}))", pg_sql(side, x)?),
        VExpr::Bin(l, op, r) if matches!(op, '+' | '-' | '*') => format!("(({}) {op} ({}))", pg_sql(side, l)?, pg_sql(side, r)?),
        _ => return None,
    })
}

/// Idea 6 for the probe side of a join over Postgres: every aggregate
/// argument is computed by the server and shipped as one `int8` already
/// scaled to the aggregate's decimal scale, instead of the numeric columns it
/// is built from. The probe then reads the key plus one 8-byte integer per
/// aggregate; `numeric` is neither framed nor decoded here. The server
/// refuses a value past `int8` (`bigint out of range`), and `run` then runs
/// the query again without this. `false` = the plan is unchanged.
fn pushdown_args(p: &mut Plan) -> bool {
    opt_in("APITAP_SQL_PUSH_ARGS") && rewrite_args(p)
}

/// The rewrite [`pushdown_args`] makes when asked for.
fn rewrite_args(p: &mut Plan) -> bool {
    let Some(k) = p.keys else { return false };
    // Branch conditions read the probe's columns by position: kept as read.
    if !p.orx.is_empty() {
        return false;
    }
    let s = p.agg_side;
    if s == p.group_side || p.sides[s].dialect != Dialect::Pg || !p.sides[s].local.is_empty() {
        return false;
    }
    let side = &p.sides[s];
    let mut sqls = Vec::new();
    for a in &p.aggs {
        let sql = a.arg.as_ref().map(|e| pg_sql(side, e));
        match (sql, a.ty) {
            (None, _) => sqls.push(None),
            (Some(Some(x)), Some(Ty::Int)) => sqls.push(Some((x, 0i8))),
            (Some(Some(x)), Some(Ty::Dec(sc))) => sqls.push(Some((format!("({x}) * 1{}::numeric", "0".repeat(sc as usize)), sc))),
            _ => return false,
        }
    }
    let ki = k.iter().position(|x| x.0 == s).expect("both sides keyed");
    let key_col = p.sides[s].read[k[ki].1];
    let side = &mut p.sides[s];
    side.read = vec![key_col];
    side.computed.clear();
    for (i, (a, sq)) in p.aggs.iter_mut().zip(sqls).enumerate() {
        let Some((sql, sc)) = sq else { continue };
        let name = format!("_apitap_a{i}");
        side.schema.push(ArrowField { name: name.clone(), kind: ArrowKind::Int64, nullable: true, rewritten: false, padded: false, ci: false, ai: false, locale: None, nulls_low: false, origin: None, tord: Default::default() });
        side.read.push(side.schema.len() - 1);
        side.computed.push((name, sql));
        let col = VExpr::Col(side.read.len() - 1, ArrowKind::Int64);
        a.arg = Some(if a.ty == Some(Ty::Int) { col } else { VExpr::Scaled(Box::new(col), sc) });
    }
    let mut k2 = k;
    k2[ki].1 = 0;
    p.keys = Some(k2);
    true
}

/// Run `query` against `sources` (name → URL).
pub async fn run(query: &str, sources: &HashMap<String, String>) -> Result<SqlResult> {
    run_with_timeout(query, sources, None).await
}

/// [`run`] with an optional execution timeout enforced on source databases
/// (B225) and cooperatively during CPU-bound joins (B230).
pub async fn run_with_timeout(
    query: &str,
    sources: &HashMap<String, String>,
    timeout: Option<std::time::Duration>,
) -> Result<SqlResult> {
    let deadline = timeout.map(|d| std::time::Instant::now() + d);
    // One snapshot per Postgres server for the whole statement: its stages,
    // a LEFT JOIN's two halves, the parts of a GROUP BY past its budget and
    // a run again all read the same rows (each pinned its own before, so an
    // UPDATE between two of them could count a row twice or not at all).
    // `pin_snapshots` leaves a URL that carries one as it is. MySQL sources
    // have no exported snapshot: each statement there reads its own.
    statement_scope_with_deadline(deadline, async {
        let (srcs, held) = pin_statement(query, sources).await?;
        let r = match dry_pass(query, &srcs).await {
            Ok(()) => stage::run(query, &srcs).await,
            Err(e) => Err(e),
        };
        for h in held {
            h.close().await;
        }
        r
    })
    .await
}

/// [`run`] as a read stream: a large answer (past the stage budget, on disk)
/// goes out a chunk at a time instead of whole in memory (`apitap.sql()`'s
/// Arrow stream). The snapshots close once the answer is computed; its rows
/// are already the stage's.
pub async fn run_stream(query: &str, sources: &HashMap<String, String>) -> Result<ReadHandle> {
    run_stream_with_timeout(query, sources, None).await
}

/// [`run_stream`] with an optional execution timeout enforced on source
/// databases (B225) and cooperatively during CPU-bound joins (B230).
pub async fn run_stream_with_timeout(
    query: &str,
    sources: &HashMap<String, String>,
    timeout: Option<std::time::Duration>,
) -> Result<ReadHandle> {
    let deadline = timeout.map(|d| std::time::Instant::now() + d);
    let r = statement_scope_with_deadline(deadline, async {
        let (srcs, held) = pin_statement(query, sources).await?;
        let r = match dry_pass(query, &srcs).await {
            Ok(()) => stage::run_answer(query, &srcs).await,
            Err(e) => Err(e),
        };
        for h in held {
            h.close().await;
        }
        r
    })
    .await;
    match r? {
        Answer::Rows(r) => Ok(ReadHandle::ready(r.schema, vec![r.batch])),
        // In memory (under the stage budget): handed on as it is, no copy.
        Answer::Table(t) if t.in_memory() => {
            let schema = t.schema.clone();
            Ok(ReadHandle::ready(schema, vec![t.into_batch()?]))
        }
        Answer::Table(t) => t.into_stream(),
    }
}

/// The Postgres sources the query names (`name.` in its text), each pinned
/// to a snapshot held until the statement ends.
async fn pin_statement(query: &str, sources: &HashMap<String, String>) -> Result<(HashMap<String, String>, Vec<crate::source::postgres::HeldSnapshot>)> {
    let mut srcs = sources.clone();
    let mut held: Vec<crate::source::postgres::HeldSnapshot> = Vec::new();
    if std::env::var("APITAP_SQL_SNAPSHOT").is_ok_and(|v| v == "0") {
        return Ok((srcs, held));
    }
    // The sources the statement's tables name (`<source>.<table>`, at any
    // depth), not every source whose name appears in its text: `a.x` may be
    // an alias's column. Unparsable: none pinned, the parse error comes next.
    let mut named: std::collections::HashSet<String> = std::collections::HashSet::new();
    // How many tables of each source the statement reads (a source read
    // twice needs its reads on one snapshot).
    let mut reads: HashMap<String, usize> = HashMap::new();
    if let Ok(stmts) = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, query) {
        let _ = sqlparser::ast::visit_relations(&stmts, |r| {
            if r.0.len() >= 2 {
                if let Some(ObjectNamePart::Identifier(i)) = r.0.first() {
                    named.insert(i.value.to_ascii_lowercase());
                    *reads.entry(i.value.to_ascii_lowercase()).or_insert(0) += 1;
                }
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    let mut pinned: Vec<(String, String)> = Vec::new();
    for (name, url) in sources {
        let pg = url.starts_with("postgres://") || url.starts_with("postgresql://");
        if !pg || url.contains("__apitap_snapshot=") || !named.contains(&name.to_ascii_lowercase()) {
            continue;
        }
        // One connection free for this role or database (W1 round P, p5): a
        // source the statement reads once needs no shared snapshot (its one
        // read, one span at one pipe, is one statement); one it reads more
        // than once does, and the holder would take the only connection.
        let free = if pinned.iter().any(|(u, _)| u == url) { None } else { headroom(url).await };
        if free.is_some_and(|h| h < 2) {
            let _ = crate::source::postgres::PgSource::evict_idle_for_url(url).await;
            if reads.get(&name.to_ascii_lowercase()).copied().unwrap_or(0) < 2 {
                // Unpinned: the statement's first plan reads this answer
                // (`headroom_once`) instead of asking again.
                headroom_keep(url, free);
                continue;
            }
            for h in held {
                h.close().await;
            }
            return Err(bad(format!(
                "source {name} has one connection free for this role and database, and the statement reads it more than \
                 once: its reads must see one snapshot, which needs one connection to hold it and one to read. Raise the \
                 role's CONNECTION LIMIT (or the server's max_connections) by one, or run fewer statements at once"
            )));
        }
        let to = match pinned.iter().find(|(u, _)| u == url) {
            Some((_, t)) => t.clone(),
            None => match crate::source::postgres::HeldSnapshot::open_with_cache(url, free.is_none_or(|f| f >= 16)).await {
                Ok(h) => {
                    let t = format!("{url}{}__apitap_snapshot={}", if url.contains('?') { '&' } else { '?' }, h.id);
                    held.push(h);
                    pinned.push((url.clone(), t.clone()));
                    // The holder now takes one of the connections the probe
                    // counted free: what a probe after it would have answered.
                    headroom_keep(&t, free.map(|f| f - 1));
                    t
                }
                Err(e) => {
                    for h in held {
                        h.close().await;
                    }
                    return Err(e);
                }
            },
        };
        srcs.insert(name.clone(), to);
    }
    if dbg() && !held.is_empty() {
        eprintln!("[sql] {} snapshot(s) pinned for the statement", held.len());
    }
    Ok((srcs, held))
}

tokio::task_local! {
    /// The connection headroom `pin_statement` asked each Postgres source
    /// for, by the URL the statement's plan reads it under (W1 round P,
    /// p19): handed to the statement's first plan (`headroom_once`) instead
    /// of a second identical round trip — 50 ms each on a WAN. Taken once:
    /// a later stage of the statement asks the server again.
    static STMT_HEADROOM: std::cell::RefCell<Vec<(String, i64)>>;
}

tokio::task_local! {
    /// The statement's schema and row-estimate answers by (URL, table)
    /// (p21): the dry pass ([`SQL_DRY`]) and the run ask each once. The
    /// schema carries whether its collations were asked.
    static STMT_PLAN: std::cell::RefCell<StmtPlan>;
    /// p21: the statement's dry pass — every stage planned (each class
    /// check run) over empty stage answers, no row read, before the run
    /// reads anything: a class refusal never comes after a data read.
    pub(crate) static SQL_DRY: ();
}

#[derive(Default)]
struct StmtPlan {
    schemas: HashMap<(String, String), (Vec<ArrowField>, bool)>,
    rows: HashMap<(String, String), Option<f64>>,
    /// A plan of this statement has started reading ([`execute`]).
    read: bool,
}

tokio::task_local! {
    /// B225: Execution deadline for the active `sql_run_with_timeout` statement.
    /// `None` for untimed queries, bulk transfers, CDC, and Resync.
    static SQL_DEADLINE: Option<std::time::Instant>;
}

fn sql_deadline() -> Option<std::time::Instant> {
    SQL_DEADLINE.try_with(|d| *d).ok().flatten()
}

/// B231: Process-wide shared SQL memory budget across concurrent `sql::run*`
/// statements. Disabled (`0`) by default in `apitap-lib` so `apitap.sql()` Python
/// callers keep unchanged per-statement limits; the VPC agent enables it on startup.
/// Even when enabled, the combined cap ONLY enforces refusals / shrinks `build_budget`
/// while MORE THAN ONE `statement_scope_with_deadline` statement is active concurrently;
/// a single statement running alone keeps exact per-statement limits (0.75.14 parity).
static SHARED_SQL_BUDGET_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static SHARED_SQL_USED_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static ACTIVE_SQL_STATEMENTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Enable (`Some(bytes)` with `bytes > 0`) or disable (`None` / `Some(0)`) the
/// process-wide shared SQL memory budget across concurrent `sql::run*` statements.
/// Disabled by default in `apitap-lib`.
pub fn set_sql_shared_budget_bytes(bytes: Option<u64>) {
    SHARED_SQL_BUDGET_BYTES.store(bytes.unwrap_or(0), std::sync::atomic::Ordering::Release);
}

/// Effective shared SQL memory budget, if enabled (`None` = disabled by default).
pub fn sql_shared_budget_bytes() -> Option<u64> {
    let v = SHARED_SQL_BUDGET_BYTES.load(std::sync::atomic::Ordering::Acquire);
    if v > 0 {
        return Some(v);
    }
    std::env::var("APITAP_SQL_SHARED_BUDGET_BYTES")
        .ok()
        .and_then(|s| crate::logbased::run::parse_size(&s))
        .filter(|b| *b > 0)
}

/// Current live bytes accounted across active `sql::run*` statements while the
/// shared SQL memory budget is enabled. Always returns to 0 once queries finish,
/// error, cancel, or unwind on panic.
pub fn sql_shared_used_bytes() -> u64 {
    SHARED_SQL_USED_BYTES.load(std::sync::atomic::Ordering::Acquire)
}

fn shared_sql_concurrent_active() -> bool {
    ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire) > 1
}

struct SharedSqlLease {
    build: std::sync::atomic::AtomicU64,
    group: std::sync::atomic::AtomicU64,
}

impl SharedSqlLease {
    fn new() -> Self {
        ACTIVE_SQL_STATEMENTS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self {
            build: std::sync::atomic::AtomicU64::new(0),
            group: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn held(&self) -> u64 {
        self.build
            .load(std::sync::atomic::Ordering::Acquire)
            .saturating_add(self.group.load(std::sync::atomic::Ordering::Acquire))
    }

    /// Update this statement's tracked bytes in `SHARED_SQL_USED_BYTES`.
    /// Always accounts live bytes while the shared budget is enabled (so a second
    /// arriving query immediately sees the first query's footprint), but ONLY
    /// refuses when MORE THAN ONE SQL statement is active concurrently (`active > 1`).
    fn update_slot(&self, slot: &std::sync::atomic::AtomicU64, new_val: u64, cap: u64) -> Result<()> {
        let old = slot.load(std::sync::atomic::Ordering::Acquire);
        if new_val == old {
            return Ok(());
        }
        if new_val > old {
            let delta = new_val - old;
            let prev = SHARED_SQL_USED_BYTES.fetch_add(delta, std::sync::atomic::Ordering::AcqRel);
            let total = prev.saturating_add(delta).saturating_add(mem::stage_held());
            if shared_sql_concurrent_active() && total > cap {
                let _ = SHARED_SQL_USED_BYTES.fetch_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |v| Some(v.saturating_sub(delta)),
                );
                return Err(bad(format!(
                    "concurrent SQL queries exceeded shared memory budget ({total} B > {cap} B)"
                )));
            }
            slot.store(new_val, std::sync::atomic::Ordering::Release);
        } else {
            let delta = old - new_val;
            let _ = SHARED_SQL_USED_BYTES.fetch_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |v| Some(v.saturating_sub(delta)),
            );
            slot.store(new_val, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }

    fn release_slot(&self, slot: &std::sync::atomic::AtomicU64) {
        let old = slot.swap(0, std::sync::atomic::Ordering::AcqRel);
        if old > 0 {
            let _ = SHARED_SQL_USED_BYTES.fetch_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |v| Some(v.saturating_sub(old)),
            );
        }
    }

    fn release_all(&self) {
        self.release_slot(&self.build);
        self.release_slot(&self.group);
    }
}

impl Drop for SharedSqlLease {
    fn drop(&mut self) {
        self.release_all();
        ACTIVE_SQL_STATEMENTS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

tokio::task_local! {
    static SQL_LEASE: SharedSqlLease;
}

/// RAII guard placed inside `run_engine` so build + group bytes are always
/// released when an attempt finishes, fails (e.g. `GROUPS_OVER` before
/// `partitioned()` retry), moves between CTE stages, cancels, or panics.
struct SharedSqlEngineGuard;

impl Drop for SharedSqlEngineGuard {
    fn drop(&mut self) {
        shared_sql_release_both();
    }
}

fn shared_sql_track_group(bytes: u64) -> Result<()> {
    let Some(cap) = sql_shared_budget_bytes() else {
        return Ok(());
    };
    match SQL_LEASE.try_with(|lease| lease.update_slot(&lease.group, bytes, cap)) {
        Ok(res) => res,
        Err(_) => {
            if shared_sql_concurrent_active() {
                let total = bytes.saturating_add(sql_shared_used_bytes()).saturating_add(mem::stage_held());
                if total > cap {
                    return Err(bad(format!(
                        "concurrent SQL queries exceeded shared memory budget ({total} B > {cap} B)"
                    )));
                }
            }
            Ok(())
        }
    }
}

fn shared_sql_track_build(bytes: u64) -> Result<()> {
    let Some(cap) = sql_shared_budget_bytes() else {
        return Ok(());
    };
    match SQL_LEASE.try_with(|lease| lease.update_slot(&lease.build, bytes, cap)) {
        Ok(res) => res,
        Err(_) => {
            if shared_sql_concurrent_active() {
                let total = bytes.saturating_add(sql_shared_used_bytes()).saturating_add(mem::stage_held());
                if total > cap {
                    return Err(bad(format!(
                        "concurrent SQL queries exceeded shared memory budget ({total} B > {cap} B)"
                    )));
                }
            }
            Ok(())
        }
    }
}

fn shared_sql_release_build() {
    let _ = SQL_LEASE.try_with(|lease| lease.release_slot(&lease.build));
}

fn shared_sql_release_group() {
    let _ = SQL_LEASE.try_with(|lease| lease.release_slot(&lease.group));
}

fn shared_sql_release_both() {
    let _ = SQL_LEASE.try_with(|lease| lease.release_all());
}

fn shared_sql_other_used() -> u64 {
    let own = SQL_LEASE.try_with(|lease| lease.held()).unwrap_or(0);
    sql_shared_used_bytes()
        .saturating_sub(own)
        .saturating_add(mem::stage_held())
}

/// Run one statement with its own [`STMT_HEADROOM`], [`STMT_PLAN`], [`SQL_DEADLINE`],
/// and RAII [`SQL_LEASE`] (B231).
async fn statement_scope_with_deadline<T>(
    deadline: Option<std::time::Instant>,
    f: impl std::future::Future<Output = T>,
) -> T {
    SQL_LEASE
        .scope(
            SharedSqlLease::new(),
            SQL_DEADLINE.scope(
                deadline,
                STMT_PLAN.scope(
                    std::cell::RefCell::new(StmtPlan::default()),
                    STMT_HEADROOM.scope(std::cell::RefCell::new(Vec::new()), f),
                ),
            ),
        )
        .await
}

/// p21: plan every stage of `query` over empty stage answers (no row
/// read), and hand back a class refusal (`type_refusal`) if one fires; any
/// other outcome of the dry pass is the run's to meet.
///
/// Its contract (architect, p21 B1-B5): it opens no destination, slot,
/// publication, lease, snapshot or file — it ends in `run_engine_scoped`
/// right after planning, before the headroom question and every read
/// (`execute` asserts it in debug builds); the only connection it may open
/// is the planning one, for the schema/collation/estimate questions the run
/// would ask anyway (cached in [`STMT_PLAN`], so the run does not ask
/// again), and it closes that before it returns. A panic or any error that
/// is not a class refusal falls through to the real run.
async fn dry_pass(query: &str, srcs: &HashMap<String, String>) -> Result<()> {
    use futures::FutureExt;
    // A statement with no stage plans every class check before its one read
    // already (`plan_with` runs before `execute`): nothing to plan ahead.
    if !has_stages(query) {
        return Ok(());
    }
    let t = std::time::Instant::now();
    let r = std::panic::AssertUnwindSafe(SQL_DRY.scope((), stage::run_answer(query, srcs))).catch_unwind().await;
    if dbg() {
        eprintln!("[sql] dry pass: {:.3} ms (planning probes included)", t.elapsed().as_secs_f64() * 1e3);
    }
    match r {
        Ok(Err(e)) if e.to_string().contains(TYPE_REFUSED) => Err(e),
        _ => Ok(()),
    }
}

/// Whether `query` has a stage that runs before another plans: a CTE, a
/// subquery (IN / EXISTS / scalar) or a derived table (p22: the dry pass is
/// skipped for the rest). An unparsable statement has none (its run fails
/// on the parse, before any read).
fn has_stages(query: &str) -> bool {
    let Ok(stmts) = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, query) else {
        return false;
    };
    let tree = format!("{stmts:?}");
    tree.contains("with: Some(") || tree.contains("Subquery") || tree.contains("Derived {") || tree.contains("Exists {")
}

/// [`sql_schema`] asked once a statement (p21); asked again only when this
/// query needs the collations an earlier ask skipped.
async fn sql_schema_once(url: &str, table: &str, query: &str) -> Result<Vec<ArrowField>> {
    let key = (url.to_string(), table.to_string());
    let pg = url.starts_with("postgres://") || url.starts_with("postgresql://");
    let hit = STMT_PLAN.try_with(|m| m.borrow().schemas.get(&key).cloned()).ok().flatten();
    if let Some((s, probed)) = hit {
        if probed || !pg || !collation_probe_needed(&s, query) {
            return Ok(s);
        }
    }
    let s = sql_schema(url, table, query).await?;
    let probed = pg && collation_probe_needed(&s, query);
    let _ = STMT_PLAN.try_with(|m| m.borrow_mut().schemas.insert(key, (s.clone(), probed)));
    Ok(s)
}

/// [`row_estimate`] asked once a statement (p21).
async fn row_estimate_once(url: &str, table: &str) -> Option<f64> {
    let key = (url.to_string(), table.to_string());
    if let Ok(Some(r)) = STMT_PLAN.try_with(|m| m.borrow().rows.get(&key).copied()) {
        return r;
    }
    let r = row_estimate(url, table).await;
    let _ = STMT_PLAN.try_with(|m| m.borrow_mut().rows.insert(key, r));
    r
}

fn headroom_keep(url: &str, free: Option<i64>) {
    if let Some(f) = free {
        let _ = STMT_HEADROOM.try_with(|m| m.borrow_mut().push((url.to_string(), f)));
    }
}

/// The source's headroom: `pin_statement`'s answer if this statement has
/// one for `url` not yet used, else asked of the server now.
async fn headroom_once(url: &str) -> Option<i64> {
    let kept = STMT_HEADROOM
        .try_with(|m| {
            let mut m = m.borrow_mut();
            let i = m.iter().position(|x| x.0 == url)?;
            Some(m.swap_remove(i).1)
        })
        .ok()
        .flatten();
    if let Some(h) = kept {
        if dbg() {
            eprintln!("[sql] headroom: {h} connection(s) free on a source (asked once for the statement)");
        }
        return Some(h);
    }
    let h = headroom(url).await;
    if dbg() {
        if let Some(h) = h {
            eprintln!("[sql] headroom: {h} connection(s) free on a source (asked)");
        }
    }
    h
}

/// One SELECT the engine answers in one pass (`stage` splits the others).
pub(crate) async fn run_one(query: &str, sources: &HashMap<String, String>) -> Result<SqlResult> {
    run_one_out(query, sources).await?.into_result()
}

/// An answer: rows here, or a stage table a query answered in parts
/// wrote (on disk past its budget) for a later stage to read.
pub(crate) enum Answer {
    Rows(SqlResult),
    Table(mem::MemTable),
}

impl Answer {
    pub(crate) fn schema(&self) -> &[ArrowField] {
        match self {
            Answer::Rows(r) => &r.schema,
            Answer::Table(t) => &t.schema,
        }
    }

    pub(crate) fn schema_mut(&mut self) -> &mut Vec<ArrowField> {
        match self {
            Answer::Rows(r) => &mut r.schema,
            Answer::Table(t) => &mut t.schema,
        }
    }

    pub(crate) fn into_result(self) -> Result<SqlResult> {
        match self {
            Answer::Rows(r) => Ok(r),
            Answer::Table(t) => {
                let schema = t.schema.clone();
                Ok(SqlResult { schema, batch: t.into_batch()? })
            }
        }
    }

    pub(crate) fn into_table(self) -> Result<mem::MemTable> {
        match self {
            Answer::Rows(r) => mem::MemTable::new(r.schema, r.batch),
            Answer::Table(t) => Ok(t),
        }
    }

    /// Each batch in order, one at a time.
    pub(crate) fn for_each(self, f: &mut dyn FnMut(ArrowBatch) -> Result<()>) -> Result<()> {
        match self {
            Answer::Rows(r) => f(r.batch),
            Answer::Table(t) => t.for_each(f),
        }
    }

    /// No rows, the columns' shapes: what `for_each` skips for an empty
    /// stage table (`None` when there are rows).
    pub(crate) fn empty_batch(&self) -> Option<ArrowBatch> {
        match self {
            Answer::Rows(r) if r.batch.rows == 0 => Some(ArrowBatch { rows: 0, cols: r.batch.cols.clone(), pre_gids: None }),
            Answer::Rows(_) => None,
            Answer::Table(t) => t.empty_batch(),
        }
    }
}

/// A build [`join_pass`] made under [`partitioned`], kept for the next part:
/// the build side's statement is the same in every part when the part's
/// column is the probe side's (TPC-H Q16 10g seed read part_10g, 7.6 s, in each
/// of its 16 parts). Keyed by [`build_sig`]; one entry, the last build.
struct CachedBuild {
    sig: String,
    map: std::rc::Rc<BuildMap>,
    groups: Groups,
    lo: i64,
    hi: i64,
}

tokio::task_local! {
    /// Under a plain SELECT's rewrite as GROUP BY every output (`stage`):
    /// the groups are not folded by collation ([`collated`]).
    pub(crate) static GROUPS_EXACT: ();
}

tokio::task_local! {
    /// Under that rewrite with a LIMIT and no ORDER BY: the rows the answer
    /// needs. A one-table read stops when it has them.
    pub(crate) static ROWS_ENOUGH: usize;
}

tokio::task_local! {
    /// (kept past the join: under `partitioned`; the entry), scoped by
    /// [`run_one_out`]: a first run that broke the group budget hands its
    /// build to the parts, a run that did not drops it when its join ends,
    /// before its groups finalize.
    static BUILD_CACHE: std::cell::RefCell<(bool, Option<CachedBuild>)>;
}

/// A URL without the snapshot [`pin_snapshots`] gave it: each part pins its
/// own, and the build is the same table's.
pub(super) fn url_sig(u: &str) -> &str {
    u.split_once("__apitap_snapshot=").map_or(u, |(a, _)| a)
}

/// What a join's build reads and keeps, over keys [lo, hi]: two builds with
/// the same signature hold the same map and groups. A star plan only with no
/// dimensions to read (the shape a GROUP BY on probe-side columns takes,
/// TPC-H Q16's ps_suppkey) and its build layout in the signature. `None`: a
/// star plan's dimensions or late reads, a GROUP BY on the join key (the
/// groups are the pass's), or a subquery whose keys have no signature.
fn build_sig(p: &Plan, k: &[(usize, usize); 2], names: &[String], lo: i64, hi: i64) -> Option<String> {
    if p.key_groups || p.star.as_ref().is_some_and(|st| !st.dims.is_empty() || !st.late.is_empty()) {
        return None;
    }
    let star = p.star.as_ref().map(|st| format!("{:?}|{:?}|{:?}|{:?}|{:?}", st.bfields, st.bkids, st.keep, st.gpos, st.pgroup));
    let s = &p.sides[p.group_side];
    let mut out = format!(
        "{}|{}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{}|{:?}|{:?}|{star:?}|{lo}|{hi}",
        url_sig(&s.url),
        s.table,
        s.read,
        s.conj,
        s.local,
        s.flags,
        s.virt,
        s.computed,
        p.groups,
        s.whole,
        k,
        names
    );
    for sm in &s.semis {
        out.push('[');
        out.push_str(&semi::sig(sm)?);
        out.push(']');
    }
    Some(out)
}

tokio::task_local! {
    /// Under [`run_one_out`]: the stage table key-range passes write their
    /// final rows to as each ends (`execute`), when no ORDER BY or LIMIT
    /// needs them together.
    static PASS_SINK: std::cell::RefCell<Option<mem::Writer>>;
}

/// [`run_one`], an answer written in parts (passes, partitions) left as
/// their stage table.
tokio::task_local! {
    /// This statement's mark: a compare evaluated here met text that is not
    /// ASCII under a MySQL pre-0900 `_ci` collation ([`Coll::legacy`]),
    /// where a row has no error path. Every such compare carries a clone
    /// into whatever task evaluates it (`PExpr::Legacy`); the statement is
    /// refused when it ends. Its own: a statement beside it is not touched.
    static STMT_LEGACY: std::sync::Arc<std::sync::atomic::AtomicBool>;
}

pub(crate) async fn run_one_out(query: &str, sources: &HashMap<String, String>) -> Result<Answer> {
    let mark = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let r = STMT_LEGACY.scope(mark.clone(), run_one_out_inner(query, sources)).await;
    if mark.load(std::sync::atomic::Ordering::Relaxed) {
        return Err(bad(
            "a value or literal that is not ASCII was compared under a MySQL collation from before 0900 (general_ci, \
             unicode_ci, latin1_swedish_ci, …): apitap applies only ASCII exactly under those collations' weights, so \
             the answer could differ from MySQL's. Compare under utf8mb4_0900_ai_ci or utf8mb4_bin in the source (a view \
             with CONVERT(col USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)",
        ));
    }
    r
}

async fn run_one_out_inner(query: &str, sources: &HashMap<String, String>) -> Result<Answer> {
    // The subqueries' key sets live as long as the plan that read them; held
    // here they outlive a run that broke the group budget, and its parts
    // take them instead of reading them again (TPC-H Q13 10g seed: the anti
    // join's 69M orders keys, read by the first run and again by the parts).
    let go = BUILD_CACHE.scope(std::cell::RefCell::new((false, None)), run_one_keyed(query, sources));
    if semi::KEY_CACHE.try_with(|_| ()).is_ok() {
        go.await
    } else {
        semi::KEY_CACHE.scope(std::cell::RefCell::new(HashMap::new()), go).await
    }
}

async fn run_one_keyed(query: &str, sources: &HashMap<String, String>) -> Result<Answer> {
    let (r, w) = PASS_SINK
        .scope(std::cell::RefCell::new(None), async {
            let r = run_engine(query, sources).await;
            (r, PASS_SINK.with(|w| w.borrow_mut().take()))
        })
        .await;
    let r = match (r, w) {
        (Ok(r), Some(mut w)) => {
            w.push(r.batch)?;
            let t = w.finish()?;
            if dbg() {
                eprintln!("[sql] passes streamed to a stage table: {} rows", t.rows());
            }
            return Ok(Answer::Table(t));
        }
        (r, _) => r,
    };
    match r {
        Err(e) if e.to_string().contains(GROUPS_OVER) => {
            if dbg() {
                eprintln!("[sql] {e}; the query runs again in partitions of a GROUP BY column");
            }
            partitioned(query, sources, e).await
        }
        r => r.map(Answer::Rows),
    }
}

/// Marks the error a GROUP BY raises past [`group_budget`]: `run_one` answers
/// the query again in parts instead.
const GROUPS_OVER: &str = "groups past their memory budget";

/// A streaming top-N's price (round P p14), from the group key's columns
/// (`kinds`, as `encode_group` lays them out: an integer, float or date 13
/// bytes, a decimal 21, a bool 6, text its bytes and 5, guessed at 32 bytes),
/// its accumulators (`na`) and its ORDER BY keys (`order_text`: a text key
/// each), for `n` rows kept: (the kept rows' bytes as `groups_bytes` counts
/// them, the resident bytes at a cut's peak).
///
/// The peak, per kept row: the 2n candidate groups (key, its end offset, its
/// index slot at 7/8 load, its accumulators), the n rows' copy, and the cut's
/// sort over the 2n (row and index lists, a 32-byte value per ORDER BY key,
/// and a text key's copy of its bytes). Calibrated against the cgroup's anon
/// at a fixed pipe count (1 GiB cage, 8 pipes, 4M rows shaped like QA's
/// qa_tn, LIMIT 10 .. 400K): 469 B a kept row ordered by text and an
/// integer, 414 B by two integers; p13 priced ~1220 B (three times the
/// guessed key, doubled) and refused a LIMIT 200K that p12 answered exactly
/// at 256 MiB (QA, p13).
fn topn_price(kinds: &[Option<ArrowKind>], na: usize, order_text: &[bool], n: u64) -> (u64, u64, u64) {
    let key: u64 = kinds
        .iter()
        .map(|k| match k {
            Some(ArrowKind::Utf8 | ArrowKind::Binary) => 5 + 32,
            Some(ArrowKind::Decimal { .. }) => 21,
            Some(ArrowKind::Bool) => 6,
            _ => 13,
        })
        .sum();
    let acc = (na * std::mem::size_of::<Acc>()) as u64;
    // As `groups_bytes` counts a group: its key and 24, its index entry, its
    // accumulators.
    let counted = key + 24 + 5 + acc;
    // p16: the kept set is reserved up front for 2n (`Groups::with_capacity`)
    // and its n-row spare reused at every cut, so nothing reallocates after
    // the start and glibc keeps no freed blocks (QA N1 on p15: +37 MiB of
    // kept free heap in one run of three, 241 of 256 MiB). A group: its key,
    // its end offset, its index slot and control byte at up to twice the
    // slots (hashbrown rounds to a power of two past 7/8), its accumulators.
    let resident = key + 4 + 12 + acc;
    let sort: u64 = 16 + order_text.iter().map(|&t| if t { 32 + 48 } else { 32 }).sum::<u64>();
    let per = 3 * resident + 2 * sort;
    (counted.saturating_mul(n), per.saturating_mul(n.max(64)), key)
}

/// A streaming top-N's share of the cage and what it leaves the read's
/// pipes: (7/8 of the limit `m` past the process's anonymous `floor`, that
/// less the kept rows' `peak`). The transaction cap's rule (round P p14).
fn topn_room(m: u64, floor: u64, peak: u64) -> (u64, u64) {
    let share = m.saturating_sub(floor) / 8 * 7;
    (share, share.saturating_sub(peak))
}

/// The read pipes `room` holds beside a streaming top-N (round P p17): the
/// read's price per pipe (`READ_PIPE`), without its process reserve
/// (`READ_RESERVE`), which the measured anonymous floor in `topn_room`
/// already is. Charged twice, one pipe cost 38 MiB against ~10 measured
/// (1 GiB cage, 8 pipes: ~8.5 MiB a pipe), and p16 refused QA's N1 500K and
/// N5 300K at 256 MiB, which peak at ~80% of it.
fn topn_pipes(room: u64) -> usize {
    crate::read_impl::read_pipes_for(room + crate::pipeline::READ_RESERVE)
}

/// The rows a streaming top-N reserves for at first (round P p16/p18): the
/// LIMIT, or the server's row estimate a quarter over and a little when that
/// is smaller. No estimate, or none worth the name (a never-analyzed table:
/// Postgres reltuples -1 or 0, NaN): the LIMIT.
fn topn_n_eff(n: usize, est: Option<f64>) -> usize {
    match est {
        Some(r) if r.is_finite() && r > 0.0 => n.min((r * 1.25) as usize + 1024),
        _ => n,
    }
    .max(64)
}

/// The refusal when the rows passed a stale estimate and the full LIMIT does
/// not fit (p18): it names the estimate, not the LIMIT, as the cause.
fn topn_stale(n: usize, rows_est: Option<f64>, table: &str, seen: usize, peak_full: u64, share: u64) -> String {
    format!(
        "ORDER BY … LIMIT {n}: the server estimates {} rows for {table}, and it holds more ({seen} read so far): keeping \
         the first {n} rows as the read streams needs about {} MiB at its peak, past this statement's share of the memory \
         limit ({} MiB). Run ANALYZE on {table} (MySQL: ANALYZE TABLE) so the plan sees its size, or ask for fewer rows",
        rows_est.map_or(-1, |r| r.round() as i64),
        peak_full >> 20,
        share >> 20
    )
}

/// A growth the kept set may still need: reserved for `n_eff` rows from the
/// server's estimate (`rows_est`), with the full LIMIT admitted (`full_ok`:
/// its price fit beside the pipes the read took) or not.
struct TopGrow {
    n_eff: usize,
    key: usize,
    full_ok: bool,
    tb_full: u64,
    peak_full: u64,
    share: u64,
    rows_est: Option<f64>,
}

/// The rows passed the estimate (p18): when the full LIMIT was admitted,
/// the kept set grows once to its reservation for n (one priced step), and
/// the counted cap becomes n's; else the refusal says the estimate was wrong,
/// not the LIMIT.
#[allow(clippy::too_many_arguments)]
fn topn_grow(
    p: &Plan,
    n: usize,
    g: &TopGrow,
    seen: usize,
    groups: &mut Groups,
    accs: &mut Vec<Acc>,
    spare: &mut Groups,
    spare_accs: &mut Vec<Acc>,
) -> Result<u64> {
    let na = p.aggs.len();
    let side = &p.sides[p.group_side];
    if !g.full_ok {
        return Err(bad(topn_stale(n, g.rows_est, &side.table, seen, g.peak_full, g.share)));
    }
    let c = 2 * n.max(64) + 1;
    groups.reserve_to(c, g.key);
    accs.reserve(c * na - accs.len().min(c * na));
    *spare = Groups::with_capacity(n.max(64), g.key);
    *spare_accs = Vec::with_capacity(n.max(64) * na);
    if dbg() {
        eprintln!("[sql] top {n}: {seen} rows passed the estimate ({} rows): kept set grown once to {n}", g.rows_est.map_or(-1, |r| r.round() as i64));
    }
    Ok(g.tb_full)
}

/// A streaming top-N's cut (round P p16): the first n rows by the ORDER BY
/// stay, in `groups`/`accs`, whose reserved room is kept; `spare` (reserved
/// for n) carries them across. Nothing is allocated past the sort's own
/// lists, so the run's memory is what the plan priced, every run.
fn topn_cut(p: &Plan, groups: &mut Groups, accs: &mut Vec<Acc>, spare: &mut Groups, spare_accs: &mut Vec<Acc>) -> Result<()> {
    let na = p.aggs.len();
    let rows = order_rows(p, groups, accs, None, true)?;
    spare.clear();
    spare_accs.clear();
    for r in rows {
        spare.id(&groups.keys[r])?;
        spare_accs.extend_from_slice(&accs[r * na..(r + 1) * na]);
    }
    groups.clear();
    shared_sql_release_group();
    accs.clear();
    for i in 0..spare.keys.len() {
        groups.id(&spare.keys[i])?;
    }
    accs.extend_from_slice(spare_accs);
    Ok(())
}

/// The bytes a GROUP BY's groups may hold (keys, index, accumulators):
/// `APITAP_SQL_GROUP_BYTES` (a test lever), else an eighth of the memory
/// limit (unchanged when alone or when shared budget is off in `apitap-lib`),
/// else 512 MiB.
fn group_budget() -> u64 {
    if let Some(b) = std::env::var("APITAP_SQL_GROUP_BYTES")
        .ok()
        .and_then(|v| crate::logbased::run::parse_size(&v))
        .filter(|b| *b > 0)
    {
        return b;
    }
    let base = crate::pipeline::mem_limit_bytes().map_or(512 << 20, |m| m / 8);
    if shared_sql_concurrent_active() {
        if let Some(cap) = sql_shared_budget_bytes() {
            return base.min(cap);
        }
    }
    base
}

fn groups_bytes(g: &Groups, accs: usize, hit: usize) -> u64 {
    g.bytes + g.ids.capacity() as u64 * 5 + (accs * std::mem::size_of::<Acc>()) as u64 + hit as u64 + text_bytes()
}

fn groups_check(g: &Groups, accs: usize, hit: usize) -> Result<()> {
    let b = groups_bytes(g, accs, hit);
    let budget = group_budget();
    if b > budget {
        return Err(bad(format!("{} groups ({b} B): {GROUPS_OVER} ({budget} B)", g.keys.len())));
    }
    shared_sql_track_group(b)?;
    Ok(())
}

/// The parts path's test of a GROUP BY column ([`partitioned`]): group `g`
/// is a column of integers. One function for the parts path and for the
/// top-N up-front refusal ([`topn_upfront`]), which must refuse only what
/// the parts path cannot take (round P, p13).
fn part_group(p: &Plan, g: usize) -> bool {
    let kind = match &p.star {
        Some(st) => st.gkind.get(g).copied(),
        None => {
            let gs = &p.sides[p.group_side];
            p.groups.get(g).and_then(|&r| gs.read.get(r)).and_then(|&c| gs.schema.get(c)).map(|f| f.kind)
        }
    };
    matches!(kind, Some(ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64))
}

/// The most parts [`parts`] splits a statement into.
const PARTS_MAX: u32 = 64;

/// A query whose groups outgrew [`group_budget`], answered in N parts by a
/// GROUP BY column of integers (`ABS(col % N) = i`, NULLs in part 0): the
/// parts' groups are disjoint, so their rows are the answer's, ordered and
/// limited here. N doubles while a part is still too large. Each part reads
/// its tables again: memory bounded, at the price of N scans.
async fn partitioned(query: &str, sources: &HashMap<String, String>, first: Error) -> Result<Answer> {
    let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, query).map_err(|e| bad(format!("parse: {e}")))?;
    let [Statement::Query(q)] = stmts.as_slice() else { return Err(first) };
    let SetExpr::Select(sel) = q.body.as_ref() else { return Err(first) };
    let GroupByExpr::Expressions(gby, _) = &sel.group_by else { return Err(first) };
    let cands: Vec<Expr> = gby.iter().filter(|e| matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_))).cloned().collect();
    let names: Vec<String> = sel
        .projection
        .iter()
        .enumerate()
        .map(|(i, it)| match it {
            SelectItem::ExprWithAlias { alias, .. } => alias.value.clone(),
            SelectItem::UnnamedExpr(e) => e.to_string(),
            _ => format!("_{i}"),
        })
        .collect();
    let exprs: Vec<String> = sel
        .projection
        .iter()
        .map(|it| match it {
            SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => expr.to_string(),
            _ => String::new(),
        })
        .collect();
    // Integer columns only: a text column's `%` is the server's to coerce
    // (MySQL takes 'Brand#45' as 0, every row in part 0: TPC-H Q16 10g seed
    // spent 300 s on p_brand and p_type before ps_suppkey). The finest
    // last: a GROUP BY lists its coarse columns first, as Q16 does.
    let p = plan_probed(query, sources).await?;
    // A GROUP BY by an output's alias parts by the output's expression
    // (TPC-H Q15's `GROUP BY supplier_no`, `l_suppkey AS supplier_no`).
    let output = |c: &Expr| -> Option<usize> {
        let t = c.to_string();
        exprs.iter().position(|e| *e == t).or_else(|| names.iter().position(|n| n.eq_ignore_ascii_case(&t)))
    };
    let int_col = |c: &Expr| -> bool {
        let Some(i) = output(c) else { return false };
        let Some((_, OutCol::Group(g))) = p.out.get(i) else { return false };
        part_group(&p, *g)
    };
    let cands: Vec<Expr> = cands
        .into_iter()
        .rev()
        .filter(|c| int_col(c))
        .map(|c| match output(&c) {
            Some(i) if exprs[i] != c.to_string() => sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {})
                .try_with_sql(&exprs[i])
                .and_then(|mut x| x.parse_expr())
                .unwrap_or(c),
            _ => c,
        })
        .collect();
    let nlow = p.nlow.clone();
    let osrc: Vec<Option<String>> = p.out.iter().map(|(_, oc)| match oc { OutCol::Group(g) => p.gsrc.get(*g).cloned().flatten(), _ => None }).collect();
    drop(p);
    if dbg() {
        eprintln!("[sql] part columns: {}", cands.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", "));
    }
    let go = async {
        if BUILD_CACHE.try_with(|x| x.borrow_mut().0 = true).is_ok() {
            parts(sources, q, cands, &names, &exprs, &nlow, &osrc, first).await
        } else {
            BUILD_CACHE.scope(std::cell::RefCell::new((true, None)), parts(sources, q, cands, &names, &exprs, &nlow, &osrc, first)).await
        }
    };
    if semi::KEY_CACHE.try_with(|_| ()).is_ok() {
        go.await
    } else {
        semi::KEY_CACHE.scope(std::cell::RefCell::new(HashMap::new()), go).await
    }
}

/// [`partitioned`]'s parts, by each candidate column in turn.
async fn parts(
    sources: &HashMap<String, String>,
    q: &sqlparser::ast::Query,
    cands: Vec<Expr>,
    names: &[String],
    exprs: &[String],
    nlow: &[bool],
    osrc: &[Option<String>],
    first: Error,
) -> Result<Answer> {
    // A guarded ORDER BY … LIMIT that fell here keeps its own explanation
    // (the collation), and the refusal says what the parts did too.
    let guarded_first = match &first {
        Error::InvalidInput(m) if m.contains("does not order by bytes") => Some(m.clone()),
        _ => None,
    };
    let mut tried: Vec<(String, u32)> = Vec::new();
    let mut last = first;
    'cand: for col in cands {
        let mut n = 4u32;
        'size: while n <= PARTS_MAX {
            // The parts go to a stage table as they come (on disk past
            // its budget): the whole answer is never in memory twice.
            let mut out: Option<mem::Writer> = None;
            for i in 0..n {
                let mut q2 = q.clone();
                // With a LIMIT each part keeps its own first rows (the parts'
                // groups are disjoint, so the answer's are among them): at most
                // LIMIT × parts rows are merged below, not every group.
                if q.limit.is_none() {
                    q2.order_by = None;
                }
                let SetExpr::Select(s2) = q2.body.as_mut() else { unreachable!() };
                let part = if i == 0 { format!("(ABS({col} % {n}) = 0 OR {col} IS NULL)") } else { format!("ABS({col} % {n}) = {i}") };
                let pe = sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {})
                    .try_with_sql(&part)
                    .and_then(|mut x| x.parse_expr())
                    .map_err(|e| bad(format!("parse: {e}")))?;
                s2.selection = Some(match s2.selection.take() {
                    Some(w) => Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(w))), op: BinaryOperator::And, right: Box::new(pe) },
                    None => pe,
                });
                match run_engine(&q2.to_string(), sources).await {
                    Ok(r) => {
                        let w = out.get_or_insert_with(|| mem::Writer::new(r.schema.clone()));
                        w.push(r.batch)?;
                    }
                    Err(e) if e.to_string().contains(GROUPS_OVER) => {
                        last = e;
                        match tried.last_mut() {
                            Some(t) if t.0 == col.to_string() => t.1 = n,
                            _ => tried.push((col.to_string(), n)),
                        }
                        n *= 2;
                        continue 'size;
                    }
                    Err(e) => {
                        last = e;
                        continue 'cand;
                    }
                }
            }
            let t = out.ok_or_else(|| bad("no parts"))?.finish()?;
            if dbg() {
                eprintln!("[sql] answered in {n} parts by {col}: {} rows", t.rows());
            }
            if q.order_by.is_none() && q.limit.is_none() {
                return Ok(Answer::Table(t));
            }
            let schema = t.schema.clone();
            let mut r = SqlResult { schema, batch: t.into_batch()? };
            let (done, pending) = order::PENDING.sync_scope(std::cell::RefCell::new(order::Pending::default()), || {
                let done = order_limit(&mut r, q, names, exprs, nlow, osrc);
                (done, order::PENDING.with(|pd| std::mem::take(&mut *pd.borrow_mut())))
            });
            done?;
            order::verify(pending).await?;
            return Ok(Answer::Rows(r));
        }
    }
    match guarded_first {
        Some(g) if last.to_string().contains(GROUPS_OVER) && !tried.is_empty() => {
            let g = g.replace(&format!(" [{GROUPS_OVER}]"), "");
            let how: Vec<String> = tried.iter().map(|(c, n)| format!("by {c} into {n} parts")).collect();
            Err(Error::InvalidInput(format!(
                "{g}; and splitting {} still left a part past the budget: ask for fewer rows, a larger memory limit, or COLLATE \"C\"",
                how.join(", then ")
            )))
        }
        _ => Err(last),
    }
}

/// ORDER BY (an output's alias, its expression or its ordinal) and LIMIT
/// over rows put together from parts. NULLs last ascending, first
/// descending, as the engine orders them.
fn order_limit(r: &mut SqlResult, q: &sqlparser::ast::Query, names: &[String], exprs: &[String], nlow: &[bool], osrc: &[Option<String>]) -> Result<()> {
    use std::cmp::Ordering as O;
    let mut keys: Vec<(usize, bool)> = Vec::new();
    // Per key: NULLs first (explicit, else as the column's source sorts them).
    let mut nfirst: Vec<bool> = Vec::new();
    if let Some(ob) = &q.order_by {
        let sqlparser::ast::OrderByKind::Expressions(es) = &ob.kind else { return Err(unsupported("ORDER BY ALL")) };
        for o in es {
            let t = o.expr.to_string();
            let at = match &o.expr {
                Expr::Value(v) => match &v.value {
                    Value::Number(n, _) => n.parse::<usize>().ok().and_then(|i| i.checked_sub(1)),
                    _ => None,
                },
                _ => names.iter().position(|n| n.eq_ignore_ascii_case(&t)).or_else(|| exprs.iter().position(|x| *x == t)),
            }
            .ok_or_else(|| unsupported(format!("ORDER BY {t} over a query answered in parts")))?;
            let asc = o.options.asc != Some(false);
            keys.push((at, asc));
            nfirst.push(o.options.nulls_first.unwrap_or(if nlow.get(at).copied().unwrap_or(false) { asc } else { !asc }));
        }
    }
    let rows = r.batch.rows;
    let mut idx: Vec<usize> = (0..rows).collect();
    if !keys.is_empty() {
        let valid = |c: &FinishedCol, i: usize| -> bool {
            let v = match c {
                FinishedCol::I16 { validity, .. } | FinishedCol::I32 { validity, .. } | FinishedCol::I64 { validity, .. } | FinishedCol::F32 { validity, .. } | FinishedCol::F64 { validity, .. } | FinishedCol::Dec128 { validity, .. } | FinishedCol::Bool { validity, .. } | FinishedCol::Utf8 { validity, .. } | FinishedCol::Bin { validity, .. } => validity,
            };
            v.as_ref().is_none_or(|b| b[i / 8] & (1 << (i % 8)) != 0)
        };
        // Text by its column's collation, as the engine orders it (a MySQL
        // _ci column's 'B' after 'a', not before).
        let colls: Vec<Coll> = r.schema.iter().map(Coll::of).collect();
        let decs: Vec<bool> = r.schema.iter().map(|f| f.tord.class == crate::read::TClass::Decimal).collect();
        for &(c, _) in &keys {
            if !r.schema[c].tord.order_ok() {
                return Err(type_refusal(&r.schema[c].name, &r.schema[c].tord, TypeUse::Order));
            }
        }
        // Values only: NULLs are placed by the caller (`nfirst`).
        let cmp1 = |c: &FinishedCol, coll: Coll, dec: bool, a: usize, b: usize| -> O {
            match (valid(c, a), valid(c, b)) {
                (false, false) => return O::Equal,
                (false, true) => return O::Greater,
                (true, false) => return O::Less,
                _ => {}
            }
            match c {
                FinishedCol::I16 { data, .. } => data[a].cmp(&data[b]),
                FinishedCol::I32 { data, .. } => data[a].cmp(&data[b]),
                FinishedCol::I64 { data, .. } => data[a].cmp(&data[b]),
                // A total order: NaN beside `partial_cmp` broke the sort's;
                // NaN above every number and -0 = 0, as Postgres (p20).
                FinishedCol::F32 { data, .. } => f_cmp(f64::from(data[a]), f64::from(data[b])),
                FinishedCol::F64 { data, .. } => f_cmp(data[a], data[b]),
                FinishedCol::Dec128 { data, .. } => data[a].cmp(&data[b]),
                FinishedCol::Bool { data, .. } => (data[a / 8] >> (a % 8) & 1).cmp(&(data[b / 8] >> (b % 8) & 1)),
                FinishedCol::Utf8 { offsets, data, .. } if dec => {
                    dec_cmp_text(&data[offsets[a] as usize..offsets[a + 1] as usize], &data[offsets[b] as usize..offsets[b + 1] as usize])
                }
                FinishedCol::Utf8 { offsets, data, .. } if !coll.plain() => {
                    let (x, y) = (&data[offsets[a] as usize..offsets[a + 1] as usize], &data[offsets[b] as usize..offsets[b + 1] as usize]);
                    coll.cmp(x, y).then_with(|| x.cmp(y))
                }
                FinishedCol::Utf8 { offsets, data, .. } | FinishedCol::Bin { offsets, data, .. } => {
                    data[offsets[a] as usize..offsets[a + 1] as usize].cmp(&data[offsets[b] as usize..offsets[b + 1] as usize])
                }
            }
        };
        let cols = &r.batch.cols;
        idx.sort_by(|&a, &b| {
            for (j, &(c, asc)) in keys.iter().enumerate() {
                let o = match (valid(&cols[c], a), valid(&cols[c], b)) {
                    (false, false) => O::Equal,
                    (false, true) => if nfirst[j] { O::Less } else { O::Greater },
                    (true, false) => if nfirst[j] { O::Greater } else { O::Less },
                    _ => {
                        let o = cmp1(&cols[c], colls[c], decs[c], a, b);
                        if asc { o } else { o.reverse() }
                    }
                };
                if o != O::Equal {
                    return o;
                }
            }
            a.cmp(&b)
        });
        // A text key under a locale: every adjacent pair it decides is
        // checked over the whole sorted list, before the LIMIT cut (`order`).
        for w in idx.windows(2) {
            let Some(&(c, asc)) = keys.iter().find(|&&(c, _)| cmp1(&cols[c], colls[c], decs[c], w[0], w[1]) != O::Equal) else { continue };
            let (Some(coll), FinishedCol::Utf8 { offsets, data, .. }) = (r.schema[c].locale.as_deref(), &cols[c]) else { continue };
            if !(valid(&cols[c], w[0]) && valid(&cols[c], w[1])) {
                continue;
            }
            let at = |i: usize| &data[offsets[i] as usize..offsets[i + 1] as usize];
            let (a, b) = (colls[c].fold(at(w[0])), colls[c].fold(at(w[1])));
            if !order::pair_ok(&a, &b, order::Locale::tailored(coll)) {
                let kept = osrc.get(c).cloned().flatten().is_some_and(|u| {
                    let (x, y) = if asc { (at(w[0]), at(w[1])) } else { (at(w[1]), at(w[0])) };
                    order::PENDING.try_with(|pd| pd.borrow_mut().push(&r.schema[c].name, coll, &u, x, y)).unwrap_or(false)
                });
                if !kept {
                    return Err(order::refuse(&r.schema[c].name, &order::Locale::shown(coll), &a, &b));
                }
            }
        }
    }
    if let Some(l) = &q.limit {
        let l: usize = l.to_string().parse().map_err(|_| unsupported(format!("LIMIT {l}")))?;
        idx.truncate(l);
    }
    if !keys.is_empty() || idx.len() != rows {
        r.batch = mem::take_rows(&r.batch, &idx);
    }
    Ok(())
}

async fn run_engine(query: &str, sources: &HashMap<String, String>) -> Result<SqlResult> {
    let _lease_reset = SharedSqlEngineGuard;
    // The pairs the ORDER BY check leaves to the source's server
    // (`order::verify`): asked once the answer is sorted, before it returns.
    let (r, pending) = order::PENDING
        .scope(std::cell::RefCell::new(order::Pending::default()), async {
            let r = run_engine_inner(query, sources).await;
            (r, order::PENDING.with(|pd| std::mem::take(&mut *pd.borrow_mut())))
        })
        .await;
    let r = r?;
    order::verify(pending).await?;
    Ok(r)
}

tokio::task_local! {
    /// Native 1-pass LEFT OUTER JOIN (`stage::left_join` without COUNT(*)):
    /// preserve every build-side group (`hit[g] = true`, including NULL keys)
    /// so unmatched left groups emit COUNT=0 / SUM=NULL without a second
    /// NOT EXISTS scan.
    pub(crate) static PRESERVE_BUILD_GROUPS: ();

    /// A statement whose sources have few connections free (W1 round P, p5):
    /// the pipes each read may take. The statement then runs serially: the
    /// probe side's key range before the build read (no overlap), no
    /// prefetch, no read beside another of its own — so it cannot wait on
    /// itself for a connection.
    static SERIAL_CAP: (usize, i64);
}

fn serial_cap() -> Option<usize> {
    SERIAL_CAP.try_with(|c| c.0).ok()
}

fn preserve_build_active() -> bool {
    PRESERVE_BUILD_GROUPS.try_with(|_| ()).is_ok()
}

/// The connections free on the scarcest source when the statement started
/// serially ([`SERIAL_CAP`]).
fn serial_free() -> Option<i64> {
    SERIAL_CAP.try_with(|c| c.1).ok()
}

/// Connections the overlapped plan of a statement may hold at once on one
/// source: the snapshot holder, the key-range probe's parts, and two reads'
/// pipes (the build and the probe started beside it), each at most twice
/// the cores. Below this free, the statement runs serially ([`SERIAL_CAP`]).
fn overlapped_need() -> i64 {
    let cores = crate::pipeline::cpu_limit_cores().unwrap_or_else(|| std::thread::available_parallelism().map_or(1.0, |n| n.get() as f64));
    let pipes = ((cores.ceil() as i64) * 2).max(2).max(SERVER_SCAN_PIPES as i64);
    1 + KEY_RANGE_PARTS as i64 + 2 * pipes
}

/// Connections free on the server at `url` for this role and database now
/// (the probe's own connection counted back in), or `None` when it is not a
/// database apitap can ask. A probe that cannot connect answers 1.
async fn headroom(url: &str) -> Option<i64> {
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        let Ok(src) = planning_pg(url).await else { return Some(1) };
        let r: std::result::Result<(i64,), _> = sqlx::query_as(
            "SELECT LEAST( \
               (SELECT CASE WHEN r.rolsuper OR r.rolconnlimit < 0 THEN 1000000 ELSE r.rolconnlimit END FROM pg_roles r WHERE r.rolname = current_user) \
                 - (SELECT count(*) FROM pg_stat_activity WHERE usename = current_user AND backend_type = 'client backend'), \
               (SELECT CASE WHEN d.datconnlimit < 0 THEN 1000000 ELSE d.datconnlimit END FROM pg_database d WHERE d.datname = current_database()) \
                 - (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'client backend'), \
               current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int \
                 - (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'))::int8",
        )
        .fetch_one(src.pool())
        .await;
        let v = r.map_or(1, |x| x.0 + 1);
        if v < 16 {
            crate::source::postgres::PgSource::mark_tight_pg_url(url);
            let _ = crate::source::postgres::PgSource::evict_idle_for_url(url).await;
        } else {
            crate::source::postgres::PgSource::clear_tight_pg_url(url);
        }
        return Some(v);
    }
    if url.starts_with("mysql://") || url.starts_with("mariadb://") {
        let Ok(src) = planning_my(url).await else { return Some(1) };
        let r: std::result::Result<(i64, i64, i64, i64), _> = sqlx::query_as(
            "SELECT CAST(@@max_user_connections AS SIGNED), CAST(@@max_connections AS SIGNED), \
               CAST((SELECT COUNT(*) FROM information_schema.processlist WHERE user = SUBSTRING_INDEX(CURRENT_USER(), '@', 1)) AS SIGNED), \
               CAST((SELECT COUNT(*) FROM information_schema.processlist) AS SIGNED)",
        )
        .fetch_one(src.pool())
        .await;
        let v = match r {
            Ok((mu, mc, u, all)) => {
                let per_user = if mu > 0 { mu - u } else { i64::MAX };
                per_user.min(mc - all) + 1
            }
            Err(_) => 1,
        };
        if v < 16 {
            crate::source::mysql::MySqlSource::evict_shared(url).await;
        }
        return Some(v);
    }
    None
}

async fn run_engine_inner(query: &str, sources: &HashMap<String, String>) -> Result<SqlResult> {
    // One planning connection per source for the statement (p8), closed
    // before its reads ([`execute`]) and, whatever happened, at its end.
    // Also scope the Iceberg metadata/manifest plan cache to this statement so
    // multi-pass joins fetch each table's snapshot & Avro manifests exactly once.
    // Boxed to keep `sql::run` future layout depth well within rustc's limit.
    let fut: std::pin::Pin<Box<dyn std::future::Future<Output = Result<SqlResult>> + '_>> =
        Box::pin(PLANNING.scope(std::cell::RefCell::new(Vec::new()), async {
            let r = crate::ice_read::scope_plan_cache(run_engine_scoped(query, sources)).await;
            close_planning().await;
            for url in sources.values() {
                if (url.starts_with("postgres://") || url.starts_with("postgresql://"))
                    && crate::source::postgres::PgSource::is_tight_pg_url(url)
                {
                    let _ = crate::source::postgres::PgSource::evict_idle_for_url(url).await;
                }
            }
            r
        }));
    fut.await
}

async fn run_engine_scoped(query: &str, sources: &HashMap<String, String>) -> Result<SqlResult> {
    let t0 = std::time::Instant::now();
    let p = plan_probed(query, sources).await?;
    if SQL_DRY.try_with(|_| ()).is_ok() {
        // p21: planned, every class check run; no read. An empty answer
        // with the plan's own output schema (each column's class too).
        return result(&p, &Groups::default(), &[], None);
    }
    // Connections free on each source (W1 round P, p5): few -> serial.
    let mut urls: Vec<String> = p.sides.iter().filter(|s| matches!(s.dialect, Dialect::Pg | Dialect::My)).map(|s| s.url.clone()).collect();
    if let Some(st) = &p.star {
        urls.extend(st.dims.iter().filter(|d| matches!(d.side.dialect, Dialect::Pg | Dialect::My)).map(|d| d.side.url.clone()));
    }
    urls.sort();
    urls.dedup();
    let mut free: Option<i64> = None;
    for u in &urls {
        if let Some(h) = headroom_once(u).await {
            free = Some(free.map_or(h, |f| f.min(h)));
        }
    }
    match free.filter(|&f| f < overlapped_need()) {
        Some(f) => {
            // The snapshot holder takes one; at least one pipe.
            let cap = usize::try_from((f - 1).max(1)).unwrap_or(1);
            if dbg() {
                eprintln!("[sql] {f} connection(s) free on a source: serial, at most {cap} pipe(s) a read");
            }
            SERIAL_CAP.scope((cap, f), run_engine_planned(p, query, sources, t0)).await
        }
        None => run_engine_planned(p, query, sources, t0).await,
    }
}

async fn run_engine_planned(mut p: Plan, query: &str, sources: &HashMap<String, String>, t0: std::time::Instant) -> Result<SqlResult> {
    if !pushdown_args(&mut p) {
        return execute(p, t0).await;
    }
    match execute(p, t0).await {
        Err(e) if e.to_string().contains("out of range") => {
            if dbg() {
                eprintln!("[sql] a pushed aggregate argument overflowed int8 ({e}); running again without the pushdown");
            }
            // Passes the failed run streamed are not this run's rows.
            let _ = PASS_SINK.try_with(|w| w.borrow_mut().take());
            execute(plan_probed(query, sources).await?, t0).await
        }
        r => r,
    }
}

/// Columnar fold for global single-table aggregates (`p.groups.is_empty()`),
/// avoiding per-row dispatch and `Num` boxing on tight slice loops (e.g. TPC-H Q6).
fn fold_col_global(
    aggs: &[Agg],
    fast_args: &[FastArg<'_>],
    epool: &ExactPool<'_, '_>,
    b: &ArrowBatch,
    accs: &mut [Acc],
) -> Result<()> {
    let n = b.rows;
    let mut done_mask = 0u64;
    // Fuse Sum + Min + Max aggregates reading the exact same non-null `Dec128` slice into ONE pass!
    if aggs.len() <= 64 && n > 0 {
        for i in 0..aggs.len() {
            if (done_mask & (1u64 << i)) != 0 {
                continue;
            }
            if !matches!(aggs[i].f, AggFn::Sum | AggFn::Min | AggFn::Max) {
                continue;
            }
            let d_opt: Option<&[i128]> = match &fast_args[i] {
                FastArg::ColDec128(d, None) => Some(*d),
                FastArg::PoolDec(idx) if epool.cols[*idx].1.is_none() => Some(&epool.cols[*idx].0),
                _ => None,
            };
            let Some(d) = d_opt else { continue };
            let ptr = d.as_ptr();
            let mut sum_i = None;
            let mut min_i = None;
            let mut max_i = None;
            let mut group_cnt = 0usize;
            for j in i..aggs.len() {
                if (done_mask & (1u64 << j)) != 0 {
                    continue;
                }
                let matches_ptr = match &fast_args[j] {
                    FastArg::ColDec128(dj, None) => std::ptr::eq(dj.as_ptr(), ptr) && dj.len() == d.len(),
                    FastArg::PoolDec(idx) if epool.cols[*idx].1.is_none() => {
                        std::ptr::eq(epool.cols[*idx].0.as_ptr(), ptr) && epool.cols[*idx].0.len() == d.len()
                    }
                    _ => false,
                };
                if !matches_ptr {
                    continue;
                }
                match aggs[j].f {
                    AggFn::Sum if sum_i.is_none() => { sum_i = Some(j); group_cnt += 1; }
                    AggFn::Min if min_i.is_none() => { min_i = Some(j); group_cnt += 1; }
                    AggFn::Max if max_i.is_none() => { max_i = Some(j); group_cnt += 1; }
                    _ => {}
                }
            }
            if group_cnt >= 2 {
                let mut sum_acc = match sum_i {
                    Some(si) => match accs[si] {
                        Acc::D(s) => s,
                        Acc::None => 0,
                        _ => return Err(bad("aggregate type invariant")),
                    },
                    None => 0,
                };
                let mut mn = d[0];
                let mut mx = d[0];
                for chunk in d.chunks(256) {
                    let mut s0 = 0i128;
                    let mut s1 = 0i128;
                    let mut or_mag = 0u128;
                    let mut cmin = chunk[0];
                    let mut cmax = chunk[0];
                    let mut pairs = chunk.chunks_exact(2);
                    for p2 in &mut pairs {
                        let (a0, a1) = (p2[0], p2[1]);
                        or_mag |= ((a0 ^ (a0 >> 127)) as u128) | ((a1 ^ (a1 >> 127)) as u128);
                        s0 = s0.wrapping_add(a0);
                        s1 = s1.wrapping_add(a1);
                        if a0 < cmin { cmin = a0; }
                        if a1 < cmin { cmin = a1; }
                        if a0 > cmax { cmax = a0; }
                        if a1 > cmax { cmax = a1; }
                    }
                    for &a0 in pairs.remainder() {
                        or_mag |= (a0 ^ (a0 >> 127)) as u128;
                        s0 = s0.wrapping_add(a0);
                        if a0 < cmin { cmin = a0; }
                        if a0 > cmax { cmax = a0; }
                    }
                    if cmin < mn { mn = cmin; }
                    if cmax > mx { mx = cmax; }
                    if sum_i.is_some() {
                        if (or_mag >> 118) == 0 {
                            sum_acc = sum_acc
                                .checked_add(s0.wrapping_add(s1))
                                .ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                        } else {
                            for &x in chunk {
                                sum_acc = sum_acc
                                    .checked_add(x)
                                    .ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                            }
                        }
                    }
                }
                if let Some(si) = sum_i {
                    accs[si] = Acc::D(sum_acc);
                    done_mask |= 1u64 << si;
                }
                if let Some(mi) = min_i {
                    accs[mi] = match accs[mi] {
                        Acc::None => Acc::D(mn),
                        Acc::D(cur) => Acc::D(cur.min(mn)),
                        _ => return Err(bad("aggregate type invariant")),
                    };
                    done_mask |= 1u64 << mi;
                }
                if let Some(xi) = max_i {
                    accs[xi] = match accs[xi] {
                        Acc::None => Acc::D(mx),
                        Acc::D(cur) => Acc::D(cur.max(mx)),
                        _ => return Err(bad("aggregate type invariant")),
                    };
                    done_mask |= 1u64 << xi;
                }
            }
        }
    }
    for (i, (a, fa)) in aggs.iter().zip(fast_args).enumerate() {
        if i < 64 && (done_mask & (1u64 << i)) != 0 {
            continue;
        }
        let slot = &mut accs[i];
        match a.f {
            AggFn::CountStar => {
                *slot = match *slot {
                    Acc::N(c) => Acc::N(c + n as u64),
                    _ => Acc::N(n as u64),
                };
                continue;
            }
            AggFn::Sum => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    let mut sum = match *slot {
                        Acc::D(s) => s,
                        Acc::None => 0,
                        _ => return Err(bad("aggregate type invariant")),
                    };
                    for chunk in d.chunks(256) {
                        let mut s0 = 0i128;
                        let mut s1 = 0i128;
                        let mut s2 = 0i128;
                        let mut s3 = 0i128;
                        let mut or_mag = 0u128;
                        let mut quads = chunk.chunks_exact(4);
                        for q in &mut quads {
                            let (a0, a1, a2, a3) = (q[0], q[1], q[2], q[3]);
                            or_mag |= ((a0 ^ (a0 >> 127)) as u128)
                                | ((a1 ^ (a1 >> 127)) as u128)
                                | ((a2 ^ (a2 >> 127)) as u128)
                                | ((a3 ^ (a3 >> 127)) as u128);
                            s0 = s0.wrapping_add(a0);
                            s1 = s1.wrapping_add(a1);
                            s2 = s2.wrapping_add(a2);
                            s3 = s3.wrapping_add(a3);
                        }
                        for &a in quads.remainder() {
                            or_mag |= (a ^ (a >> 127)) as u128;
                            s0 = s0.wrapping_add(a);
                        }
                        if (or_mag >> 118) == 0 {
                            let csum = s0.wrapping_add(s1).wrapping_add(s2.wrapping_add(s3));
                            sum = sum.checked_add(csum).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                        } else {
                            for &x in chunk {
                                sum = sum.checked_add(x).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                            }
                        }
                    }
                    *slot = Acc::D(sum);
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    let mut sum = match *slot {
                        Acc::I(s) => s,
                        Acc::None => 0,
                        _ => return Err(bad("aggregate type invariant")),
                    };
                    for &x in *d {
                        sum = sum.checked_add(x).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?;
                    }
                    *slot = Acc::I(sum);
                    continue;
                }
            }
            AggFn::Avg => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    if let Acc::None | Acc::AvgD(_, _) = *slot {
                        let (mut sum, mut cnt) = match *slot {
                            Acc::AvgD(s, c) => (s, c),
                            _ => (0i128, 0u64),
                        };
                        let mut overflowed = false;
                        for &x in d {
                            if let Some(ns) = sum.checked_add(x) {
                                sum = ns;
                                cnt += 1;
                            } else {
                                overflowed = true;
                                break;
                            }
                        }
                        if !overflowed {
                            *slot = Acc::AvgD(sum, cnt);
                            continue;
                        }
                    }
                }
            }
            AggFn::Min => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            if x < best {
                                best = x;
                            }
                        }
                        *slot = match *slot {
                            Acc::None => Acc::D(best),
                            Acc::D(cur) => Acc::D(cur.min(best)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            if x < best {
                                best = x;
                            }
                        }
                        *slot = match *slot {
                            Acc::None => Acc::I(best),
                            Acc::I(cur) => Acc::I(cur.min(best)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
                if let FastArg::ColI32(d, None) = fa {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            if x < best {
                                best = x;
                            }
                        }
                        let b64 = i64::from(best);
                        *slot = match *slot {
                            Acc::None => Acc::I(b64),
                            Acc::I(cur) => Acc::I(cur.min(b64)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
                if let FastArg::ColF64(d, None) = fa {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            best = f_min(best, x);
                        }
                        *slot = match *slot {
                            Acc::None => Acc::F(best),
                            Acc::F(cur) => Acc::F(f_min(cur, best)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
            }
            AggFn::Max => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            if x > best {
                                best = x;
                            }
                        }
                        *slot = match *slot {
                            Acc::None => Acc::D(best),
                            Acc::D(cur) => Acc::D(cur.max(best)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            if x > best {
                                best = x;
                            }
                        }
                        *slot = match *slot {
                            Acc::None => Acc::I(best),
                            Acc::I(cur) => Acc::I(cur.max(best)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
                if let FastArg::ColI32(d, None) = fa {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            if x > best {
                                best = x;
                            }
                        }
                        let b64 = i64::from(best);
                        *slot = match *slot {
                            Acc::None => Acc::I(b64),
                            Acc::I(cur) => Acc::I(cur.max(b64)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
                if let FastArg::ColF64(d, None) = fa {
                    if !d.is_empty() {
                        let mut best = d[0];
                        for &x in &d[1..] {
                            best = f_max(best, x);
                        }
                        *slot = match *slot {
                            Acc::None => Acc::F(best),
                            Acc::F(cur) => Acc::F(f_max(cur, best)),
                            _ => return Err(bad("aggregate type invariant")),
                        };
                    }
                    continue;
                }
            }
            _ => {}
        }
        for r in 0..n {
            fold(slot, a.f, a.ty, fa.at(a, b, epool, r)?)?;
        }
    }
    Ok(())
}

/// Columnar fold for grouped single-table aggregates (`gids` already assigned),
/// eliminating per-row `match a.f` / `match fast_arg` / `Num` boxing (e.g. TPC-H Q1).
fn fold_col_grouped(
    aggs: &[Agg],
    fast_args: &[FastArg<'_>],
    epool: &ExactPool<'_, '_>,
    b: &ArrowBatch,
    gids: &[u32],
    accs: &mut [Acc],
) -> Result<()> {
    fold_col_grouped_with_cnt(aggs, fast_args, epool, b, gids, accs, None)
}

fn fold_col_grouped_with_cnt(
    aggs: &[Agg],
    fast_args: &[FastArg<'_>],
    epool: &ExactPool<'_, '_>,
    b: &ArrowBatch,
    gids: &[u32],
    accs: &mut [Acc],
    pre_cnt: Option<&[u64]>,
) -> Result<()> {
    let na = aggs.len();
    let ng = if na > 0 { accs.len() / na } else { 0 };
    let owned_cnt: Option<Vec<u64>> = if pre_cnt.is_none() && ng > 0 && ng <= 65_536 && gids.len() >= 64 {
        let mut lc = vec![0u64; ng];
        for &g in gids {
            lc[g as usize] += 1;
        }
        Some(lc)
    } else {
        None
    };
    let cnt_slice = pre_cnt.or(owned_cnt.as_deref());
    for (i, (a, fa)) in aggs.iter().zip(fast_args).enumerate() {
        match a.f {
            AggFn::CountStar => {
                if let Some(lc) = cnt_slice {
                    for (gi, &c) in lc.iter().enumerate() {
                        if c > 0 {
                            let slot = &mut accs[gi * na + i];
                            match slot {
                                Acc::N(prev) => *prev += c,
                                _ => *slot = Acc::N(c),
                            }
                        }
                    }
                } else {
                    for &g in gids {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::N(c) => *c += 1,
                            _ => *slot = Acc::N(1),
                        }
                    }
                }
                continue;
            }
            AggFn::Sum => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    if let Some(lc) = cnt_slice {
                        let mut lsum = vec![0i128; ng];
                        let mut ovf = false;
                        for (&g, &x) in gids.iter().zip(d.iter()) {
                            let gi = g as usize;
                            let (ns, o) = lsum[gi].overflowing_add(x);
                            lsum[gi] = ns;
                            ovf |= o;
                        }
                        if !ovf {
                            for (gi, &c) in lc.iter().enumerate() {
                                if c > 0 {
                                    let slot = &mut accs[gi * na + i];
                                    match slot {
                                        Acc::D(s) => *s = s.checked_add(lsum[gi]).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                                        Acc::None => *slot = Acc::D(lsum[gi]),
                                        _ => return Err(bad("aggregate type invariant")),
                                    }
                                }
                            }
                            continue;
                        }
                    }
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::D(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                            Acc::None => *slot = Acc::D(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::I(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                            Acc::None => *slot = Acc::I(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
                if let FastArg::ColI32(d, None) = fa {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::I(s) => *s = s.checked_add(i64::from(x)).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                            Acc::None => *slot = Acc::I(i64::from(x)),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
            }
            AggFn::Avg => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::AvgD(s, c) => {
                                if let Some(ns) = s.checked_add(x) {
                                    *s = ns;
                                    *c += 1;
                                } else {
                                    let p10 = pow10f(scale(a.ty.unwrap_or(Ty::Int)));
                                    *slot = Acc::Avg(*s as f64 / p10 + x as f64 / p10, *c + 1);
                                }
                            }
                            Acc::None => *slot = Acc::AvgD(x, 1),
                            Acc::Avg(s, c) => {
                                let p10 = pow10f(scale(a.ty.unwrap_or(Ty::Int)));
                                *s += x as f64 / p10;
                                *c += 1;
                            }
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
            }
            AggFn::Min => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::D(cur) => if x < *cur { *cur = x; },
                            Acc::None => *slot = Acc::D(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::I(cur) => if x < *cur { *cur = x; },
                            Acc::None => *slot = Acc::I(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
            }
            AggFn::Max => {
                let dec_slice: Option<(&[i128], Option<&[u8]>)> = match fa {
                    FastArg::ColDec128(d, bm) => Some((*d, *bm)),
                    FastArg::PoolDec(idx) => Some((&epool.cols[*idx].0, epool.cols[*idx].1.as_deref())),
                    _ => None,
                };
                if let Some((d, None)) = dec_slice {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::D(cur) => if x > *cur { *cur = x; },
                            Acc::None => *slot = Acc::D(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
                if let FastArg::ColI64(d, None) = fa {
                    for (&g, &x) in gids.iter().zip(d.iter()) {
                        let slot = &mut accs[g as usize * na + i];
                        match slot {
                            Acc::I(cur) => if x > *cur { *cur = x; },
                            Acc::None => *slot = Acc::I(x),
                            _ => return Err(bad("aggregate type invariant")),
                        }
                    }
                    continue;
                }
            }
            _ => {}
        }
        for (r, &g) in gids.iter().enumerate() {
            fold(&mut accs[g as usize * na + i], a.f, a.ty, fa.at(a, b, epool, r)?)?;
        }
    }
    Ok(())
}

/// [`plan`] with each table's schema probed as the planner asks for it.
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn plan_probed(query: &str, sources: &HashMap<String, String>) -> Result<Plan> {
    // Pre-warm distinct PG/MySQL shared control pools concurrently so cross-DB
    // queries overlap TCP + TLS handshakes instead of paying them serially.
    if !is_serial_capped() && sources.len() > 1 {
        let mut urls: Vec<&str> = sources
            .values()
            .map(String::as_str)
            .filter(|u| {
                u.starts_with("postgres://")
                    || u.starts_with("postgresql://")
                    || u.starts_with("mysql://")
                    || u.starts_with("mariadb://")
            })
            .collect();
        urls.sort_unstable();
        urls.dedup();
        if urls.len() > 1 {
            let _ = futures::future::join_all(urls.into_iter().map(|u| async move {
                if u.starts_with("postgres://") || u.starts_with("postgresql://") {
                    let _ = crate::source::postgres::PgSource::connect_shared(u).await;
                } else {
                    let _ = crate::source::mysql::MySqlSource::connect_shared(u).await;
                }
            }))
            .await;
        }
    }
    // The planner asks for schemas (and row estimates) synchronously; each
    // one not probed yet stops the pass, is probed, and the pass runs again.
    let mut cache: HashMap<(String, String), Vec<ArrowField>> = HashMap::new();
    let mut est: HashMap<(String, String), Option<f64>> = HashMap::new();
    loop {
        let mut missing = None;
        let mut missing_rows = None;
        let r = plan_with(
            query,
            sources,
            &mut |u, t| match cache.get(&(u.to_string(), t.to_string())) {
                Some(s) => Ok(s.clone()),
                None => {
                    missing = Some((u.to_string(), t.to_string()));
                    Err(bad("schema probe"))
                }
            },
            &mut |u, t| match est.get(&(u.to_string(), t.to_string())) {
                Some(r) => Ok(*r),
                None => {
                    missing_rows = Some((u.to_string(), t.to_string()));
                    Err(bad("rows probe"))
                }
            },
        );
        match (r, missing, missing_rows) {
            (Ok(mut p), _, _) => {
                // The dry pass needs the plan's class checks only (they ran
                // in `plan_with`); these two ask servers about the run.
                if SQL_DRY.try_with(|_| ()).is_err() {
                    tz_check(&mut p).await?;
                    topn_upfront(&p).await?;
                }
                return Ok(p);
            }
            (Err(_), Some((u, t)), _) => {
                let s = sql_schema_once(&u, &t, query).await?;
                cache.insert((u, t), s);
            }
            (Err(_), None, Some((u, t))) => {
                let r = row_estimate_once(&u, &t).await;
                est.insert((u, t), r);
            }
            (Err(e), None, None) => return Err(e),
        }
    }
}

/// A source's planning connection (W1 round P, p8): the statement's schema,
/// collation, row-estimate, headroom and time-zone questions to one server
/// ride ONE connection, closed before the statement's reads open
/// ([`close_planning`]). Each was its own connection before (+3 over p3 on a
/// 50 ms WAN: +1.2 s a statement).
#[derive(Clone)]
enum PlanSrc {
    Pg(Arc<crate::source::postgres::PgSource>, bool),
    My(Arc<crate::source::mysql::MySqlSource>, bool),
}

tokio::task_local! {
    /// The statement's planning connections by URL ([`run_engine_inner`]).
    static PLANNING: std::cell::RefCell<Vec<(String, PlanSrc)>>;
}

fn planning_cached(url: &str) -> Option<PlanSrc> {
    PLANNING.try_with(|m| m.borrow().iter().find(|x| x.0 == url).map(|x| x.1.clone())).ok().flatten()
}

fn planning_keep(url: &str, s: PlanSrc) {
    let _ = PLANNING.try_with(|m| m.borrow_mut().push((url.to_string(), s)));
}

/// Whether the current statement is running under a tight role connection cap
/// (`serial_cap().is_some()`), where shared/idle pools must be evicted.
pub(crate) fn is_serial_capped() -> bool {
    serial_cap().is_some()
}

/// The planning connection to a Postgres source (reuses process-wide shared
/// control pool unless under a tight role cap).
async fn planning_pg(url: &str) -> Result<Arc<crate::source::postgres::PgSource>> {
    if let Some(PlanSrc::Pg(s, _)) = planning_cached(url) {
        return Ok(s);
    }
    let dedicated = is_serial_capped() || crate::source::postgres::PgSource::is_tight_pg_url(url);
    let s = if dedicated {
        Arc::new(crate::source::postgres::PgSource::connect(url, 1).await?)
    } else {
        Arc::new(crate::source::postgres::PgSource::connect_shared(url).await?)
    };
    planning_keep(url, PlanSrc::Pg(s.clone(), dedicated));
    Ok(s)
}

/// [`planning_pg`] for MySQL.
async fn planning_my(url: &str) -> Result<Arc<crate::source::mysql::MySqlSource>> {
    if let Some(PlanSrc::My(s, _)) = planning_cached(url) {
        return Ok(s);
    }
    let dedicated = is_serial_capped();
    let s = if dedicated {
        Arc::new(crate::source::mysql::MySqlSource::connect(url, 1).await?)
    } else {
        Arc::new(crate::source::mysql::MySqlSource::connect_shared(url).await?)
    };
    planning_keep(url, PlanSrc::My(s.clone(), dedicated));
    Ok(s)
}

/// Close dedicated planning connections (and drain idle sockets from shared
/// pools when `is_tight_pg_url` is set, without calling `Pool::close()` on
/// shared pools). Runs at statement end outside `SERIAL_CAP.scope` (B268).
async fn close_planning() {
    let v = PLANNING.try_with(|m| std::mem::take(&mut *m.borrow_mut())).unwrap_or_default();
    for (url, s) in v {
        match s {
            PlanSrc::Pg(s, true) => s.pool().close().await,
            PlanSrc::Pg(_, false) => {
                if crate::source::postgres::PgSource::is_tight_pg_url(&url) {
                    let _ = crate::source::postgres::PgSource::evict_idle_for_url(&url).await;
                }
            }
            PlanSrc::My(s, true) => s.pool().close().await,
            PlanSrc::My(_, false) => {}
        }
    }
}

/// EXTRACT / date_trunc of a timestamp WITH time zone is computed from the
/// UTC instant apitap reads; the source's own answer is in its default time
/// zone. Answered only where that zone is UTC, else refused by name with the
/// remedy (round P p9, L13a). One question per source server.
async fn tz_check(p: &mut Plan) -> Result<()> {
    let mut need: Vec<(String, Dialect, String)> = Vec::new();
    visit_sides(p, &mut |s: &mut Side| {
        for &(_, base, how) in &s.virt {
            if !matches!(how, Virt::Substr(..)) && s.schema[base].kind == ArrowKind::TimestampUtc && matches!(s.dialect, Dialect::Pg | Dialect::My) && !need.iter().any(|n| n.0 == s.url) {
                need.push((s.url.clone(), s.dialect, format!("{}.{}", s.name, s.schema[base].name)));
            }
        }
    });
    for (url, dialect, col) in need {
        let zone: String = match dialect {
            Dialect::Pg => {
                // A session that sets no zone of its own (every apitap
                // connection pins UTC at startup, sqlx's too, so reset_val
                // read there says UTC: QA, round P p9).
                crate::wire::walsender::Walsender::default_timezone(&url)
                    .await
                    .map_err(|e| bad(format!("asking {col}'s server its default time zone: {e}")))?
            }
            _ => {
                let src = planning_my(&url).await?;
                let r: std::result::Result<(String, String), _> =
                    sqlx::query_as("SELECT CAST(@@global.time_zone AS CHAR), CAST(@@system_time_zone AS CHAR)").fetch_one(src.pool()).await;
                let (g, sys) = r.map_err(|e| bad(format!("asking {col}'s server its time zone: {e}")))?;
                if g.eq_ignore_ascii_case("SYSTEM") { sys } else { g }
            }
        };
        let utc = matches!(
            zone.to_ascii_uppercase().as_str(),
            "UTC" | "ETC/UTC" | "GMT" | "ETC/GMT" | "UCT" | "ETC/UCT" | "ZULU" | "ETC/ZULU" | "UNIVERSAL" | "ETC/UNIVERSAL" | "GMT0" | "ETC/GMT0" | "GREENWICH" | "+00:00" | "-00:00" | "Z"
        );
        if !utc {
            return Err(unsupported(format!(
                "EXTRACT or date_trunc of {col}, a timestamp with time zone, on a server whose default time zone is {zone}: \
                 the server answers it in {zone}, apitap reads the instant in UTC. Read it through a view in the source that \
                 converts it ({col_only} AT TIME ZONE '{zone}' on Postgres, CONVERT_TZ({col_only}, '+00:00', '{zone}') on \
                 MySQL; 'UTC' there for UTC buckets), or set the server's or role's default time zone to UTC",
                col_only = col.rsplit('.').next().unwrap_or(&col)
            )));
        }
    }
    Ok(())
}

/// A table's schema as apitap.sql() plans with it: the read's, and on
/// Postgres each text column's collation (W1 round P): one whose order is
/// not byte order is marked (`ArrowField::locale`: an ORDER BY on it is
/// checked, `order`), and a nondeterministic one (equality is not byte
/// equality there: `=`, GROUP BY, DISTINCT and joins would differ) is
/// refused by name when the statement names the column.
pub(crate) async fn sql_schema(url: &str, table: &str, query: &str) -> Result<Vec<ArrowField>> {
    let mut s = read_schema_waiting(url, table).await?;
    if (url.starts_with("postgres://") || url.starts_with("postgresql://")) && !collation_probe_needed(&s, query) {
        // Nothing the probe answers can reach this statement (p19: one
        // round trip a table, 50 ms each on a WAN).
        if dbg() {
            eprintln!("[sql] collation probe of {table}: skipped (no text column named)");
        }
    } else if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        if dbg() {
            eprintln!("[sql] collation probe of {table}: asked");
        }
        let c = order::pg_collations(&*planning_pg(url).await?, table).await?;
        let q = query.to_ascii_lowercase();
        let named = |col: &str| word_in(&q, &col.to_ascii_lowercase());
        if let Some((col, coll)) = c.nondet.iter().find(|(col, _)| named(col)) {
            return Err(bad(format!(
                "{table}.{col} under the nondeterministic collation {coll}: its values compare equal by the collation's rules, \
                 not by their bytes, which apitap.sql() cannot apply (CAST it to a deterministic collation in a view, e.g. \
                 {col} COLLATE \"C\")"
            )));
        }
        for f in s.iter_mut().filter(|f| matches!(f.kind, ArrowKind::Utf8)) {
            if let Some((_, coll)) = c.locale.iter().find(|(n, _)| *n == f.name) {
                f.locale = Some(coll.clone());
            }
        }
    }
    Ok(s)
}

/// Whether `word` occurs in `text` with no identifier character (ASCII
/// alphanumeric or `_`) on either side.
fn word_in(text: &str, word: &str) -> bool {
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    !word.is_empty()
        && text.match_indices(word).any(|(i, _)| {
            let (before, after) = (text.as_bytes().get(i.wrapping_sub(1)).copied(), text.as_bytes().get(i + word.len()).copied());
            !before.is_some_and(ident) && !after.is_some_and(ident)
        })
}

/// Whether `query` may reach a column of a Postgres table (schema `fields`)
/// whose collation matters, so that its collations must be asked
/// (`order::pg_collations`: the locale a text column orders, groups and
/// takes MIN/MAX under, and the refusal of a nondeterministic one). The probe
/// is skipped (p19) ONLY when no column that could carry a collation can be
/// referenced: a skip on a text column would be a silent wrong ORDER BY,
/// GROUP BY or MIN/MAX, so every doubt answers "ask".
///
/// * A column is left out only when its type is provably not text:
///   integer, float, decimal, bool, date, timestamp, bytea. Every collatable
///   Postgres type (text, varchar, bpchar, name, citext, a domain or an array
///   over them, a type read as text) is delivered as Utf8, so it stays in.
/// * A column is referenced when its name occurs as a word anywhere in the
///   statement's text, case folded both ASCII-only and fully (select list,
///   WHERE, join keys, USING, GROUP BY, DISTINCT, MIN/MAX, ORDER BY, CTEs and
///   derived tables, expressions and casts: every reference spells it; a
///   mention in a literal or a comment only asks needlessly).
/// * References that do not spell the name ask for every table: `*` and
///   `t.*` anywhere (in the select list or a function's arguments;
///   `count(*)` reads no column), NATURAL JOIN, a table alias with a column
///   list (`AS x(a, b)` renames by position), a `U&` escaped identifier, a
///   statement that does not parse, and a column whose name holds a `"`.
fn collation_probe_needed(fields: &[ArrowField], query: &str) -> bool {
    use ArrowKind as K;
    let maybe_text: Vec<&str> = fields
        .iter()
        .filter(|f| {
            !matches!(
                f.kind,
                K::Int16 | K::Int32 | K::Int64 | K::Float32 | K::Float64 | K::Bool | K::Decimal { .. } | K::Date32 | K::TimestampUtc | K::TimestampNaive | K::Binary
            )
        })
        .map(|f| f.name.as_str())
        .collect();
    if maybe_text.is_empty() {
        return false;
    }
    let Ok(stmts) = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, query) else {
        return true;
    };
    // The tree's own spelling of the references that name no column:
    // `SelectItem::Wildcard(..)`, `Expr::Wildcard(..)`, every
    // `QualifiedWildcard`, `JoinConstraint::Natural`, and a table alias
    // that renames its columns (`FROM s.t AS x(a, b)`: `b` may be a text
    // column under another name). `count(*)`'s argument
    // is the bare `FunctionArgExpr::Wildcard`, no parenthesis after it.
    let tree = format!("{stmts:?}");
    if tree.contains("QualifiedWildcard") || tree.contains("Wildcard(") || tree.contains("Natural") || tree.contains("TableAliasColumnDef") {
        return true;
    }
    let (qa, qu) = (query.to_ascii_lowercase(), query.to_lowercase());
    if qa.contains("u&") {
        return true;
    }
    maybe_text
        .iter()
        .any(|c| c.contains('"') || word_in(&qa, &c.to_ascii_lowercase()) || word_in(&qu, &c.to_lowercase()))
}

/// [`crate::read::read_schema`], waiting for a server with no connection
/// free for now within the bound the reads wait (W1 round P, L4: "probing
/// primary key of …: pool timed out" under ten statements at once), then
/// named.
pub(crate) async fn read_schema_waiting(url: &str, table: &str) -> Result<Vec<ArrowField>> {
    let t0 = std::time::Instant::now();
    Ok(loop {
        // Postgres and MySQL on the statement's planning connection.
        let r = if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            match planning_pg(url).await {
                Ok(src) => crate::read_impl::schema_on_pg(&src, table).await,
                Err(e) => Err(e),
            }
        } else if url.starts_with("mysql://") || url.starts_with("mariadb://") {
            match planning_my(url).await {
                Ok(src) => crate::read_impl::schema_on_my(&src, table).await,
                Err(e) => Err(e),
            }
        } else {
            crate::read::read_schema(url, table).await
        };
        match r {
            // The dry pass never waits for a connection (p22, gate p21:
            // pool_many at role limit 4 waited ACQUIRE_WAIT in the dry pass
            // and again in the run, 623 s): it gives up, and the run waits.
            Err(e) if (e.to_string().contains("pool timed out") || e.to_string().contains(crate::source::postgres::NO_CONNECTION))
                && t0.elapsed() < crate::source::ACQUIRE_WAIT
                && SQL_DRY.try_with(|_| ()).is_err() =>
            {
                let jitter = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos()) % 1500;
                tokio::time::sleep(std::time::Duration::from_millis(500 + u64::from(jitter))).await;
            }
            Err(e) if e.to_string().contains("pool timed out") => {
                return Err(bad(format!(
                    "probing {table}: {} (waited {} s): the server kept refusing new connections (its max_connections, \
                     or the role's CONNECTION LIMIT, in use); run fewer statements at once or raise the server's limit",
                    crate::source::postgres::NO_CONNECTION,
                    t0.elapsed().as_secs()
                )))
            }
            r => break r?,
        }
    })
}

/// A plain `SELECT … ORDER BY text LIMIT n` under a collation that does not
/// order by bytes keeps every row (the guard checks the whole sorted list),
/// and was refused past the group budget only after reading the table (QA
/// L8d: 28–41 s). Refused here, before the read, when the server's own
/// statistics already put it past the budget (round P, p12).
///
/// The rewrite groups the rows by every output, so the groups are at least
/// as many as the distinct values of the most distinct output column — a
/// LOWER bound, from `pg_stats.n_distinct` (Postgres) or the first-column
/// index cardinality (MySQL). The bound times the least a group can hold
/// (its key's headers, accumulators and index entry, no text bytes) past the
/// budget refuses. A WHERE could shrink the rows, so a side with one is left
/// to the streaming refusal; so is a table with no statistics, and a
/// statement with an integer output column (the parts path may answer it).
async fn topn_upfront(p: &Plan) -> Result<()> {
    let Some(n) = p.limit else { return Ok(()) };
    if GROUPS_EXACT.try_with(|_| ()).is_err() || p.order.is_empty() || p.sides.len() != 1 || p.star.is_some() || p.keys.is_some() || !order_guarded(p) {
        return Ok(());
    }
    let side = &p.sides[0];
    if !side.conj.is_empty() || !side.local.is_empty() || !side.semis.is_empty() || !p.having.is_empty() || p.residual.is_some() {
        return Ok(());
    }
    let cols: Vec<String> = p.groups.iter().filter_map(|&g| side.read.get(g).and_then(|&c| side.schema.get(c)).map(|f| f.name.clone())).collect();
    // The parts path's columns (`part_group`, its own test): integer GROUP BY
    // columns, by name.
    let part: Vec<String> = p
        .groups
        .iter()
        .enumerate()
        .filter(|&(g, _)| part_group(p, g))
        .filter_map(|(_, &r)| side.read.get(r).and_then(|&c| side.schema.get(c)).map(|f| f.name.clone()))
        .collect();
    // Per column: distinct values (a lower bound) and the NULL share, from
    // the server's statistics. Postgres: pg_stats; MySQL: the first-column
    // index cardinality (no NULL share). A column with no statistics is
    // absent.
    let stats: Vec<(String, f64, f64)> = if side.url.starts_with("postgres://") || side.url.starts_with("postgresql://") {
        let Ok(src) = planning_pg(&side.url).await else { return Ok(()) };
        sqlx::query_as::<_, (String, f64, f64)>(
            "SELECT s.attname::text, (CASE WHEN s.n_distinct < 0 THEN -s.n_distinct * GREATEST(c.reltuples, 0) ELSE s.n_distinct END)::float8, \
             s.null_frac::float8 \
             FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace \
             JOIN pg_stats s ON s.schemaname = ns.nspname AND s.tablename = c.relname AND NOT s.inherited \
             WHERE c.oid = $1::regclass AND s.attname = ANY($2)",
        )
        .bind(quote(Dialect::Pg, &side.table))
        .bind(&cols)
        .fetch_all(src.pool())
        .await
        .unwrap_or_default()
    } else if side.url.starts_with("mysql://") || side.url.starts_with("mariadb://") {
        let Ok(src) = planning_my(&side.url).await else { return Ok(()) };
        let (schema, name) = match side.table.rsplit_once('.') {
            Some((sc, t)) => (Some(sc.to_string()), t.to_string()),
            None => (None, side.table.clone()),
        };
        if cols.is_empty() {
            return Ok(());
        }
        let marks = vec!["?"; cols.len()].join(", ");
        let sql = format!(
            "SELECT column_name, CAST(MAX(cardinality) AS DOUBLE), CAST(0 AS DOUBLE) FROM information_schema.statistics \
             WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ? AND seq_in_index = 1 AND cardinality IS NOT NULL \
             AND column_name IN ({marks}) GROUP BY column_name"
        );
        let mut q = sqlx::query_as::<_, (String, f64, f64)>(&sql).bind(schema).bind(name);
        for c in &cols {
            q = q.bind(c);
        }
        q.fetch_all(src.pool()).await.unwrap_or_default()
    } else {
        Vec::new()
    };
    let lb: Option<f64> = stats.iter().map(|x| x.1).filter(|x| x.is_finite()).reduce(f64::max);
    let Some(lb) = lb.filter(|x| *x > n as f64) else { return Ok(()) };
    let per = (p.groups.len() * 5 + p.aggs.len() * std::mem::size_of::<Acc>() + 5 + 24) as f64;
    let need = lb * per;
    let budget = group_budget();
    if need <= budget as f64 {
        return Ok(());
    }
    // Past the budget the parts path is the one way left: a part holds the
    // rows of `ABS(col % n) = i` (NULLs in part 0), at most PARTS_MAX parts.
    // A column splits the rows no finer than its distinct values, and its
    // NULLs stay together; a column with no statistics may split them, so
    // the parts path is left to try. Refused here only when every part
    // column's best split still leaves a part past the budget (QA's L8d ICU
    // shape answered in 4 parts by id on p11; p12 refused it here).
    let fits = |c: &String| match stats.iter().find(|x| x.0 == *c) {
        None => true,
        Some(&(_, nd, nf)) => {
            let nf = nf.clamp(0.0, 1.0);
            let split = nd.clamp(1.0, f64::from(PARTS_MAX));
            need * (1.0 - nf) / split + need * nf <= budget as f64
        }
    };
    if part.iter().any(fits) {
        return Ok(());
    }
    let (c, coll) = guarded_key(p);
    Err(bad(format!(
        "ORDER BY {c} … LIMIT {n}: the column's collation {coll} does not order by bytes, so the first rows cannot be kept \
         as the read streams and every row would be held: {} holds about {} distinct rows by the server's statistics, \
         at least {} MiB, past the memory budget ({} MiB){}. Refused before reading. Order under a byte collation in the \
         source (Postgres: COLLATE \"C\" in a view; MySQL: a _bin collation or BINARY), or by a column that is not text",
        side.table,
        lb.round() as u64,
        (need as u64) >> 20,
        budget >> 20,
        if part.is_empty() {
            String::new()
        } else {
            format!(", and no integer column splits it into parts that fit ({}: too few distinct values or too many NULLs)", part.join(", "))
        }
    )))
}

/// The first guarded ORDER BY key: its output name and its collation's
/// human name.
fn guarded_key(p: &Plan) -> (String, String) {
    p.order
        .iter()
        .find_map(|&(c, _)| match &p.out[c].1 {
            OutCol::Group(g) => p.gloc.get(*g).cloned().flatten().map(|l| (p.out[c].0.clone(), order::Locale::shown(&l))),
            _ => None,
        })
        .unwrap_or_default()
}

/// A table's row count as its server's catalog estimates it (`None`: no
/// SQL server, or no answer — the planner then goes by shape alone).
async fn row_estimate(url: &str, table: &str) -> Option<f64> {
    if mem::is_mem(url) {
        return mem::rows(url, table);
    }
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        let src = planning_pg(url).await.ok()?;
        let r: (f64,) = sqlx::query_as("SELECT GREATEST(reltuples, 0)::float8 FROM pg_class WHERE oid = $1::regclass")
            .bind(quote(Dialect::Pg, table))
            .fetch_one(src.pool())
            .await
            .ok()?;
        Some(r.0)
    } else if url.starts_with("mysql://") || url.starts_with("mariadb://") {
        let src = planning_my(url).await.ok()?;
        let (schema, name) = match table.rsplit_once('.') {
            Some((s, n)) => (Some(s.to_string()), n.to_string()),
            None => (None, table.to_string()),
        };
        let r: (Option<f64>,) = sqlx::query_as(
            "SELECT CAST(table_rows AS DOUBLE) FROM information_schema.tables WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ?",
        )
        .bind(schema)
        .bind(name)
        .fetch_one(src.pool())
        .await
        .ok()?;
        r.0
    } else if crate::ice_read::is_iceberg_url(url) {
        crate::ice_read::row_estimate(url, table).await
    } else {
        None
    }
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static TEST_BUILD_BYTES: u64;
}

/// The bytes the build structure may hold: `APITAP_SQL_BUILD_BYTES` (a test
/// lever), else 40% of the memory limit, else 4 GiB. The probe's pipes get
/// what the structure leaves.
fn build_budget() -> u64 {
    #[cfg(test)]
    if let Ok(b) = TEST_BUILD_BYTES.try_with(|v| *v) {
        return b;
    }
    if let Some(b) = std::env::var("APITAP_SQL_BUILD_BYTES")
        .ok()
        .and_then(|v| crate::logbased::run::parse_size(&v))
        .filter(|b| *b > 0)
    {
        return b;
    }
    let base = crate::pipeline::mem_limit_bytes().map_or(4 << 30, |m| m / 5 * 2);
    if shared_sql_concurrent_active() {
        if let Some(cap) = sql_shared_budget_bytes() {
            let other = shared_sql_other_used();
            let avail = cap.saturating_sub(other).max(8 << 20).min(cap);
            return base.min(avail);
        }
    }
    base
}

/// What one join pass reads: the plan, the two keyed sides, the key column
/// names and the build budget.
struct PassCtx<'a> {
    p: &'a Plan,
    /// The probe side's per-part key ranges, once its server answered.
    parts: &'a std::sync::Mutex<Option<Vec<Part>>>,
    /// The dimensions of a star plan, loaded (empty otherwise).
    dims: &'a [star::DimMap],
    k: [(usize, usize); 2],
    names: &'a [String],
    budget: u64,
    t0: std::time::Instant,
    /// A build that outgrew the budget: what the whole range would have
    /// cost, projected from the keys it had reached (0: none).
    over: std::cell::Cell<f64>,
    /// The key ranges still to come after this pass.
    rest: &'a [(i64, i64)],
    /// True only on the initial unsplit pass (`passes == 0 && rest.is_empty()`).
    first_unsplit: bool,
    /// True on the first split pass of a `LEFT JOIN` that has not yet scanned
    /// `IS NULL` build keys.
    scan_null_key: bool,
    /// Grace spill: probe rows an earlier pass read for a later range, on
    /// disk under that range.
    spill: &'a std::cell::RefCell<Vec<((i64, i64), mem::MemTable)>>,
    /// The grace spill is on for this join ([`grace_wanted`]).
    grace: bool,
    /// The largest direct-address array (`ledger::direct_max`), read once a pass.
    dmax: u64,
    /// A pass that stopped short of its range (the direct array's keys
    /// built, their conversion to pairs past the budget): the keys it left,
    /// for the passes after it.
    tail: std::cell::Cell<Option<(i64, i64)>>,
    /// Warm reusable `Direct4`/`Direct8` byte slab shared across multi-pass joins (0 page faults on passes 2..N!).
    direct_slab: &'a std::cell::RefCell<Vec<u8>>,
}

/// Test lever (debug runs only, never on by default): the probe side's key
/// range arrives `APITAP_SQL_PROBE_RANGE_DELAY_MS` later, as it does from a
/// server whose MIN/MAX is slow (TPC-H SF50's 300M lineitem rows: ~39 s), so
/// a seed whose range comes early shows what the build does before it.
fn probe_range_delay() -> Option<std::time::Duration> {
    if !dbg() {
        return None;
    }
    let ms: u64 = std::env::var("APITAP_SQL_PROBE_RANGE_DELAY_MS").ok()?.parse().ok()?;
    (ms > 0).then(|| std::time::Duration::from_millis(ms))
}

/// Whether a join split into key ranges reads its probe once and spills the
/// later ranges' rows (`grace_on`), or reads each range from its server.
///
/// Read again, a range costs the server a scan and this side a decode the
/// build's keys gate (only matching rows decode). Spilled, it costs this
/// side the whole probe's decode (no gate: the rows of every range pass),
/// the routing, the disk writes and their page cache in the cage. So the
/// spill only where a pass is a slow server scan: a MySQL table whose key no
/// index leads (TPC-H Q13's o_custkey: 69M rows, one connection, 60-100 s a
/// pass). A Postgres side is read as parallel page spans (`ctid`), a pass
/// in seconds: there the spill cost TPC-H Q3 41 → 61 s and 176 → 262 MB and
/// had Q9 OOM-killed at 256 MB (lineitem, 60M rows, no index at all). A
/// side with no server (a stage table) is read whole each pass: spilled.
/// Known limit: a Postgres view or partitioned table is not split by `ctid`,
/// so each of its passes is a full scan on fewer connections: right
/// answers, slow (`APITAP_SQL_GRACE` cannot turn the spill on for it).
/// The re-read passes see one set of rows only through the statement's
/// snapshot (`pin_statement`): the two go together.
async fn grace_wanted(p: &Plan, names: &[String]) -> bool {
    if !grace_on() {
        return false;
    }
    let ps = p.agg_side;
    let Some(i) = p.keys.and_then(|k| k.iter().position(|x| x.0 == ps)) else { return false };
    let side = &p.sides[ps];
    let (on, why) = match side.dialect {
        Dialect::Pg => (false, "Postgres, each range read again as parallel page spans"),
        Dialect::Other => {
            let col_name = &side.schema[side.read[p.keys.expect("keyed")[i].1]].name;
            if crate::ice_read::is_iceberg_url(&side.url)
                && crate::ice_read::probe_prunes_passes(&side.url, &side.table, col_name).await
            {
                (false, "Iceberg manifest/row-group bounds prune each key range, no disk spill")
            } else {
                (true, "no server, read once and spilled by range (grace)")
            }
        }
        Dialect::My => {
            if key_indexed(side, &side.schema[side.read[p.keys.expect("keyed")[i].1]].name).await {
                (false, "an index leads it, each range read from its server")
            } else {
                (true, "no index leads it, read once and spilled by range (grace)")
            }
        }
    };
    if dbg() {
        eprintln!("[sql] probe {} key {}: {why}", side.name, names[i]);
    }
    on
}

/// `APITAP_SQL_GRACE=0` turns the grace spill off (every pass reads its
/// probe range from the server again).
fn grace_on() -> bool {
    std::env::var("APITAP_SQL_GRACE").map_or(true, |v| v.trim() != "0")
}

/// Bytes a build over keys [lo, hi] holds once `pairs` (capacity, not
/// length: the Vec doubles) are in: the pairs themselves plus the structure
/// `key_map` would pick, a direct array over the range at the group count's
/// width when that is smaller than a hash map entry per key.
fn build_cost(pairs_cap: usize, n: usize, groups: usize, lo: i64, hi: i64, dmax: u64) -> u64 {
    let width: u64 = if groups < 255 {
        1
    } else if groups < 65535 {
        2
    } else {
        4
    };
    let span = u64::try_from((hi as i128 - lo as i128 + 1).max(0)).unwrap_or(u64::MAX);
    let direct = span.saturating_mul(width);
    let structure = if direct <= dmax { direct.min(24 * n as u64) } else { 24 * n as u64 };
    PAIR_BYTES * pairs_cap as u64 + structure
}

/// A staged (key, group) pair as it sits in its `Vec`: an i64 and a u32 at
/// the i64's alignment (16 B; the build priced 12).
const PAIR_BYTES: u64 = std::mem::size_of::<(i64, u32)>() as u64;

/// One join pass over keys [lo, hi]: build the GROUP BY side's key map, then
/// probe the other side into the accumulators. `false` = the build outgrew
/// the budget and nothing was probed; the caller splits the range.
/// A probe side's key range still being asked of its server.
/// A spawned task aborted when its handle is dropped (tokio's detaches).
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type PendingKr<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(Kr, Vec<Part>)>> + 'a>>;

/// Keys a build reads per statement while the probe side's range is not
/// known yet (idea 1b): the build streams in key order, chunk by chunk, and
/// stops at the probe side's upper end once that arrives.
const OVERLAP_CHUNK: i64 = 16 << 20;

fn overlap_chunk() -> i64 {
    std::env::var("APITAP_SQL_OVERLAP_CHUNK")
        .ok()
        .and_then(|v| crate::logbased::run::parse_size(&v))
        .and_then(|v| i64::try_from(v).ok())
        .filter(|v| *v > 0)
        .unwrap_or(OVERLAP_CHUNK)
}

/// One join pass over keys `range`: build the GROUP BY side's key map, then
/// probe the other side into the accumulators. `false` = the build outgrew
/// the budget and nothing was probed; the caller splits the range.
///
/// With `pending`, `range` is the build side's own and the probe side's is
/// still being computed (an unindexed key is a full scan on its server): the
/// build reads chunk by chunk meanwhile, and `range` narrows to the
/// intersection the moment it is known. Rows read past it are never probed.
/// Wire encoding of a MySQL column used by [`try_fused_join`].
#[derive(Clone, Copy)]
enum FusedMyCol {
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    Str,
}

impl FusedMyCol {
    fn from_plan(c: &crate::plan::ColumnPlan) -> Option<Self> {
        let unsigned = c.native_ddl.as_deref().unwrap_or("").contains("unsigned");
        match c.udt.as_str() {
            "tinyint" if unsigned => Some(Self::U8),
            "tinyint" => Some(Self::I8),
            "smallint" if unsigned => Some(Self::U16),
            "smallint" => Some(Self::I16),
            "mediumint" | "int" if unsigned => Some(Self::U32),
            "mediumint" | "int" => Some(Self::I32),
            "bigint" if !unsigned => Some(Self::I64),
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" => Some(Self::Str),
            _ => None,
        }
    }

    #[inline(always)]
    fn read_int(self, p: &[u8], off: &mut usize) -> Option<i64> {
        let o = *off;
        match self {
            Self::I8 => {
                let v = *p.get(o)? as i8;
                *off = o + 1;
                Some(i64::from(v))
            }
            Self::U8 => {
                let v = *p.get(o)?;
                *off = o + 1;
                Some(i64::from(v))
            }
            Self::I16 => {
                let v = i16::from_le_bytes(p.get(o..o + 2)?.try_into().ok()?);
                *off = o + 2;
                Some(i64::from(v))
            }
            Self::U16 => {
                let v = u16::from_le_bytes(p.get(o..o + 2)?.try_into().ok()?);
                *off = o + 2;
                Some(i64::from(v))
            }
            Self::I32 => {
                let v = i32::from_le_bytes(p.get(o..o + 4)?.try_into().ok()?);
                *off = o + 4;
                Some(i64::from(v))
            }
            Self::U32 => {
                let v = u32::from_le_bytes(p.get(o..o + 4)?.try_into().ok()?);
                *off = o + 4;
                Some(i64::from(v))
            }
            Self::I64 => {
                let v = i64::from_le_bytes(p.get(o..o + 8)?.try_into().ok()?);
                *off = o + 8;
                Some(v)
            }
            Self::Str => None,
        }
    }
}

/// Wire encoding of a Postgres binary COPY column used by [`try_fused_join`].
#[derive(Clone, Copy)]
enum FusedPgCol {
    I16,
    I32,
    I64,
    F32,
    F64,
    Dec(u32),
}

impl FusedPgCol {
    fn from_plan(c: &crate::plan::ColumnPlan, kind: ArrowKind) -> Option<Self> {
        match (c.udt.as_str(), kind) {
            ("int2", ArrowKind::Int16) => Some(Self::I16),
            ("int4", ArrowKind::Int32) => Some(Self::I32),
            ("int8", ArrowKind::Int64) => Some(Self::I64),
            ("float4", ArrowKind::Float32) => Some(Self::F32),
            ("float8", ArrowKind::Float64) => Some(Self::F64),
            ("numeric", ArrowKind::Decimal { s, .. }) if s >= 0 => Some(Self::Dec(s as u32)),
            _ => None,
        }
    }

    /// Order-preserving binary wire decoder for equality/inequality comparisons
    /// (adds Postgres binary `DATE` = 4-byte signed days since 2000-01-01).
    pub(super) fn from_plan_cmp(c: &crate::plan::ColumnPlan, kind: ArrowKind) -> Option<Self> {
        match (c.udt.as_str(), kind) {
            ("date", ArrowKind::Date32) => Some(Self::I32),
            _ => Self::from_plan(c, kind),
        }
    }

    #[inline(always)]
    fn decode_key(self, slice: &[u8]) -> Option<i64> {
        match self {
            Self::I16 if slice.len() == 2 => Some(i64::from(i16::from_be_bytes([slice[0], slice[1]]))),
            Self::I32 if slice.len() == 4 => Some(i64::from(i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))),
            Self::I64 if slice.len() == 8 => Some(i64::from_be_bytes(slice.try_into().ok()?)),
            _ => None,
        }
    }

    #[inline(always)]
    fn decode_num(self, slice: &[u8]) -> Result<Num> {
        match self {
            Self::I16 if slice.len() == 2 => Ok(Num::Int(i64::from(i16::from_be_bytes([slice[0], slice[1]])))),
            Self::I32 if slice.len() == 4 => Ok(Num::Int(i64::from(i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]])))),
            Self::I64 if slice.len() == 8 => Ok(Num::Int(i64::from_be_bytes(slice.try_into().unwrap()))),
            Self::F32 if slice.len() == 4 => Ok(Num::Float(f64::from(f32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]])))),
            Self::F64 if slice.len() == 8 => Ok(Num::Float(f64::from_be_bytes(slice.try_into().unwrap()))),
            Self::Dec(sc) => Ok(Num::Dec(decode_pg_numeric_i128_fast(slice, sc)?)),
            _ => Err(bad("fused pg wire: unexpected field length")),
        }
    }

    #[inline(always)]
    fn decode_i128(self, slice: &[u8]) -> Result<i128> {
        match self {
            Self::I16 if slice.len() == 2 => Ok(i128::from(i16::from_be_bytes([slice[0], slice[1]]))),
            Self::I32 if slice.len() == 4 => Ok(i128::from(i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))),
            Self::I64 if slice.len() == 8 => Ok(i128::from(i64::from_be_bytes(slice.try_into().unwrap()))),
            Self::Dec(sc) => decode_pg_numeric_i128_fast(slice, sc),
            _ => Err(bad("fused pg wire: unexpected exact field length")),
        }
    }
}

/// Zero-loop safe-Rust fast path for Postgres binary `NUMERIC(p, 2)` (`scale == 2`,
/// `dscale <= 2`, `ndigits <= 3`) using pure `i64` arithmetic; delegates any other
/// shape, scale, or exotic header to [`crate::wire::arrowcol::decode_pg_numeric_i128`].
#[inline(always)]
fn decode_pg_numeric_i128_fast(f: &[u8], scale: u32) -> Result<i128> {
    if scale == 2 && f.len() >= 8 {
        let hdr = u64::from_be_bytes([f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7]]);
        let nd = (hdr >> 48) as usize;
        let sign = (hdr >> 16) as u16;
        let dscale = (hdr & 0xFFFF) as u32;
        if (sign == 0x0000 || sign == 0x4000) && dscale <= 2 && f.len() == 8 + nd * 2 {
            let weight = ((hdr >> 32) as u16) as i16;
            let fast: Option<i64> = match (nd, weight) {
                (0, _) => Some(0),
                (1, -1) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    (d0 < 10_000).then_some((d0 / 100) as i64)
                }
                (1, 0) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    (d0 < 10_000).then_some((d0 as i64) * 100)
                }
                (1, 1) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    (d0 < 10_000).then_some((d0 as i64) * 1_000_000)
                }
                (2, 0) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    let d1 = u16::from_be_bytes([f[10], f[11]]);
                    (d0 < 10_000 && d1 < 10_000).then_some((d0 as i64) * 100 + (d1 / 100) as i64)
                }
                (2, 1) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    let d1 = u16::from_be_bytes([f[10], f[11]]);
                    (d0 < 10_000 && d1 < 10_000).then_some(((d0 as i64) * 10_000 + d1 as i64) * 100)
                }
                (3, 1) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    let d1 = u16::from_be_bytes([f[10], f[11]]);
                    let d2 = u16::from_be_bytes([f[12], f[13]]);
                    (d0 < 10_000 && d1 < 10_000 && d2 < 10_000)
                        .then_some(((d0 as i64) * 10_000 + d1 as i64) * 100 + (d2 / 100) as i64)
                }
                (3, 2) => {
                    let d0 = u16::from_be_bytes([f[8], f[9]]);
                    let d1 = u16::from_be_bytes([f[10], f[11]]);
                    let d2 = u16::from_be_bytes([f[12], f[13]]);
                    (d0 < 10_000 && d1 < 10_000 && d2 < 10_000)
                        .then_some((((d0 as i64) * 10_000 + d1 as i64) * 10_000 + d2 as i64) * 100)
                }
                _ => None,
            };
            if let Some(v) = fast {
                return Ok(i128::from(if sign == 0x4000 { -v } else { v }));
            }
        }
    }
    crate::wire::arrowcol::decode_pg_numeric_i128(f, scale)
}

#[derive(Clone, Copy)]
struct FusedAggSpec {
    f: AggFn,
    ty: Option<Ty>,
    /// Index in the PG SELECT column list (`None` for `COUNT(*)`).
    pg_col_idx: Option<usize>,
    pg_col_enc: Option<FusedPgCol>,
}

fn split_pg_snap_url(url: &str) -> (String, Option<String>) {
    match url.split_once("__apitap_snapshot=") {
        Some((head, tail)) => {
            let (snap, rest) = tail.split_once('&').map_or((tail, ""), |(a, b)| (a, b));
            let mut clean = head.trim_end_matches(['?', '&']).to_string();
            if !rest.is_empty() {
                clean.push(if clean.contains('?') { '&' } else { '?' });
                clean.push_str(rest);
            }
            (clean, (!snap.is_empty()).then(|| snap.to_string()))
        }
        None => (url.to_string(), None),
    }
}

/// One register instruction in [`FlatExactTape`] (exact `Int`/`Dec` arithmetic
/// matching [`eval`] scale & checked-overflow semantics 100%).
#[derive(Clone, Copy, PartialEq, Eq)]
enum FlatOp {
    Lit(i128),
    Neg { x: u8, is_int: bool },
    Add { l: u8, r: u8, ml: i128, mr: i128, is_int: bool },
    Sub { l: u8, r: u8, ml: i128, mr: i128, is_int: bool },
    Mul { l: u8, r: u8, is_int: bool },
}

/// CSE-deduplicated flat register tape for [`try_fused_pg_agg`].
/// Registers `0..base_regs` hold decoded wire columns; `base_regs..n_regs` hold
/// deduplicated sub-expressions (`l_extendedprice * (1 - l_discount)` computed once
/// and reused across multiple aggregates!). Evaluates in `i64` registers on the
/// fast path with automatic exact `i128` fallback on any `Dec` `i64` overflow.
#[derive(Clone)]
struct FlatExactTape {
    base_regs: usize,
    ops: Vec<FlatOp>,
    ops_i64_ok: bool,
}

impl FlatExactTape {
    fn new(base_regs: usize) -> Self {
        Self { base_regs, ops: Vec::new(), ops_i64_ok: true }
    }

    fn emit(&mut self, op: FlatOp) -> Option<u8> {
        if let Some(pos) = self.ops.iter().position(|x| *x == op) {
            return Some((self.base_regs + pos) as u8);
        }
        let reg = self.base_regs + self.ops.len();
        if reg >= 32 {
            return None;
        }
        match op {
            FlatOp::Lit(v) if i64::try_from(v).is_err() => self.ops_i64_ok = false,
            FlatOp::Add { ml, mr, .. } | FlatOp::Sub { ml, mr, .. }
                if i64::try_from(ml).is_err() || i64::try_from(mr).is_err() =>
            {
                self.ops_i64_ok = false;
            }
            _ => {}
        }
        self.ops.push(op);
        Some(reg as u8)
    }

    fn compile(
        &mut self,
        e: &VExpr,
        col_map: &mut dyn FnMut(usize) -> Option<usize>,
    ) -> Option<(u8, Ty)> {
        let tout = type_of(e).ok()?;
        match tout {
            Ty::Int | Ty::Dec(_) => {}
            Ty::Float => return None,
        }
        match e {
            VExpr::Col(ci, k) => {
                if !matches!(k, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64)
                    && !matches!(k, ArrowKind::Decimal { s, .. } if *s >= 0)
                {
                    return None;
                }
                let pg_i = col_map(*ci)?;
                (pg_i < self.base_regs).then_some((pg_i as u8, tout))
            }
            VExpr::Int(v) => Some((self.emit(FlatOp::Lit(i128::from(*v)))?, Ty::Int)),
            VExpr::Dec(v, s) => Some((self.emit(FlatOp::Lit(*v))?, Ty::Dec(*s))),
            VExpr::Neg(x) => {
                let (rx, t) = self.compile(x, col_map)?;
                Some((self.emit(FlatOp::Neg { x: rx, is_int: t == Ty::Int })?, t))
            }
            VExpr::Bin(l, op, r) if matches!(op, '+' | '-' | '*') => {
                let (rl, tl) = self.compile(l, col_map)?;
                let (rr, tr) = self.compile(r, col_map)?;
                let is_int = tout == Ty::Int;
                match op {
                    '*' => Some((self.emit(FlatOp::Mul { l: rl, r: rr, is_int })?, tout)),
                    '+' | '-' => {
                        let s = scale(tout);
                        let sl = scale(tl);
                        let sr = scale(tr);
                        if sl > s || sr > s {
                            return None;
                        }
                        let ml = 10i128.checked_pow((s - sl) as u32)?;
                        let mr = 10i128.checked_pow((s - sr) as u32)?;
                        let node = if *op == '+' {
                            FlatOp::Add { l: rl, r: rr, ml, mr, is_int }
                        } else {
                            FlatOp::Sub { l: rl, r: rr, ml, mr, is_int }
                        };
                        Some((self.emit(node)?, tout))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    /// Evaluate the tape in `i64` registers. Returns `Ok(Some(null_mask))` on
    /// fast-path success, `Ok(None)` if any `Dec` intermediate overflowed `i64`
    /// (caller runs [`Self::eval_i128`]), or `Err` on a true `Ty::Int` overflow.
    #[inline(always)]
    fn eval_i64(&self, regs: &mut [i64; 32], mut null_mask: u32) -> Result<Option<u32>> {
        let mut dst = self.base_regs;
        for &op in &self.ops {
            let bit = 1u32 << dst;
            match op {
                FlatOp::Lit(v) => {
                    regs[dst] = v as i64;
                }
                FlatOp::Neg { x, is_int } => {
                    if (null_mask & (1u32 << x)) != 0 {
                        null_mask |= bit;
                    } else {
                        match regs[x as usize].checked_neg() {
                            Some(v) => regs[dst] = v,
                            None if is_int => return Err(bad("integer overflow")),
                            None => return Ok(None),
                        }
                    }
                }
                FlatOp::Add { l, r, ml, mr, is_int } => {
                    if (null_mask & ((1u32 << l) | (1u32 << r))) != 0 {
                        null_mask |= bit;
                    } else if is_int {
                        regs[dst] = regs[l as usize]
                            .checked_add(regs[r as usize])
                            .ok_or_else(|| bad("integer overflow"))?;
                    } else {
                        let a = regs[l as usize];
                        let b = regs[r as usize];
                        let xa = if ml == 1 { a } else { match a.checked_mul(ml as i64) { Some(v) => v, None => return Ok(None) } };
                        let xb = if mr == 1 { b } else { match b.checked_mul(mr as i64) { Some(v) => v, None => return Ok(None) } };
                        match xa.checked_add(xb) {
                            Some(v) => regs[dst] = v,
                            None => return Ok(None),
                        }
                    }
                }
                FlatOp::Sub { l, r, ml, mr, is_int } => {
                    if (null_mask & ((1u32 << l) | (1u32 << r))) != 0 {
                        null_mask |= bit;
                    } else if is_int {
                        regs[dst] = regs[l as usize]
                            .checked_sub(regs[r as usize])
                            .ok_or_else(|| bad("integer overflow"))?;
                    } else {
                        let a = regs[l as usize];
                        let b = regs[r as usize];
                        let xa = if ml == 1 { a } else { match a.checked_mul(ml as i64) { Some(v) => v, None => return Ok(None) } };
                        let xb = if mr == 1 { b } else { match b.checked_mul(mr as i64) { Some(v) => v, None => return Ok(None) } };
                        match xa.checked_sub(xb) {
                            Some(v) => regs[dst] = v,
                            None => return Ok(None),
                        }
                    }
                }
                FlatOp::Mul { l, r, is_int } => {
                    if (null_mask & ((1u32 << l) | (1u32 << r))) != 0 {
                        null_mask |= bit;
                    } else if is_int {
                        regs[dst] = regs[l as usize]
                            .checked_mul(regs[r as usize])
                            .ok_or_else(|| bad("integer overflow"))?;
                    } else {
                        match regs[l as usize].checked_mul(regs[r as usize]) {
                            Some(v) => regs[dst] = v,
                            None => return Ok(None),
                        }
                    }
                }
            }
            dst += 1;
        }
        Ok(Some(null_mask))
    }

    #[inline(never)]
    fn eval_i128(&self, regs: &mut [i128; 32], mut null_mask: u32) -> Result<u32> {
        let mut dst = self.base_regs;
        for &op in &self.ops {
            let bit = 1u32 << dst;
            match op {
                FlatOp::Lit(v) => {
                    regs[dst] = v;
                }
                FlatOp::Neg { x, is_int } => {
                    if (null_mask & (1u32 << x)) != 0 {
                        null_mask |= bit;
                    } else {
                        let v = regs[x as usize];
                        if is_int && v == i128::from(i64::MIN) {
                            return Err(bad("integer overflow"));
                        }
                        regs[dst] = v.checked_neg().ok_or_else(|| bad("decimal overflow"))?;
                    }
                }
                FlatOp::Add { l, r, ml, mr, is_int } => {
                    if (null_mask & ((1u32 << l) | (1u32 << r))) != 0 {
                        null_mask |= bit;
                    } else if is_int {
                        let res = (regs[l as usize] as i64)
                            .checked_add(regs[r as usize] as i64)
                            .ok_or_else(|| bad("integer overflow"))?;
                        regs[dst] = i128::from(res);
                    } else {
                        let a = regs[l as usize];
                        let b = regs[r as usize];
                        let xa = if ml == 1 { a } else { a.checked_mul(ml).ok_or_else(|| bad("decimal overflow"))? };
                        let xb = if mr == 1 { b } else { b.checked_mul(mr).ok_or_else(|| bad("decimal overflow"))? };
                        regs[dst] = xa.checked_add(xb).ok_or_else(|| bad("decimal overflow"))?;
                    }
                }
                FlatOp::Sub { l, r, ml, mr, is_int } => {
                    if (null_mask & ((1u32 << l) | (1u32 << r))) != 0 {
                        null_mask |= bit;
                    } else if is_int {
                        let res = (regs[l as usize] as i64)
                            .checked_sub(regs[r as usize] as i64)
                            .ok_or_else(|| bad("integer overflow"))?;
                        regs[dst] = i128::from(res);
                    } else {
                        let a = regs[l as usize];
                        let b = regs[r as usize];
                        let xa = if ml == 1 { a } else { a.checked_mul(ml).ok_or_else(|| bad("decimal overflow"))? };
                        let xb = if mr == 1 { b } else { b.checked_mul(mr).ok_or_else(|| bad("decimal overflow"))? };
                        regs[dst] = xa.checked_sub(xb).ok_or_else(|| bad("decimal overflow"))?;
                    }
                }
                FlatOp::Mul { l, r, is_int } => {
                    if (null_mask & ((1u32 << l) | (1u32 << r))) != 0 {
                        null_mask |= bit;
                    } else if is_int {
                        let res = (regs[l as usize] as i64)
                            .checked_mul(regs[r as usize] as i64)
                            .ok_or_else(|| bad("integer overflow"))?;
                        regs[dst] = i128::from(res);
                    } else {
                        regs[dst] = regs[l as usize]
                            .checked_mul(regs[r as usize])
                            .ok_or_else(|| bad("decimal overflow"))?;
                    }
                }
            }
            dst += 1;
        }
        Ok(null_mask)
    }
}

#[derive(Clone, Copy)]
enum FusedPgSelCol {
    Utf8 { padded: bool },
    Int(FusedPgCol),
    Dec(FusedPgCol),
    Float(FusedPgCol),
}

#[derive(Clone, Copy)]
enum FusedPgAggPlan {
    CountStar,
    Exact(AggFn, Option<Ty>, u8 /* tape reg */),
    FloatCol(AggFn, Option<Ty>, usize),
}

/// Fused zero-`ArrowBatch` single-table Postgres wire aggregator (TPC-H Q1, Q6, Q17/Q20
/// stage 1): streams parallel `ctid` `COPY BINARY` spans off pooled `Walsender` sockets,
/// checks positive semi-join bitmaps at wire col 0 before decoding payload columns,
/// evaluates CSE `FlatExactTape` in `i64` registers, and folds directly into flat
/// worker-local accumulators with `rcvbuf` socket reservations and exact `eval` parity.
/// Start a Postgres binary COPY on a fused `Walsender` socket, wrapping it in a
/// read-only transaction with transaction-local `statement_timeout` when `dl` is set (B225).
pub(super) async fn fused_pg_copy_start(
    ws: &mut crate::wire::walsender::Walsender,
    snap: Option<&str>,
    dl: Option<std::time::Instant>,
    sql: &str,
) -> Result<()> {
    let rem_ms = match dl {
        Some(d) => Some(crate::read::remaining_timeout_ms(d)?),
        None => None,
    };
    if snap.is_some() || rem_ms.is_some() {
        let mut tx = match snap {
            Some(sn) => format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{}'",
                sn.replace('\'', "''")
            ),
            None => "BEGIN READ ONLY".to_string(),
        };
        if let Some(ms) = rem_ms {
            tx.push_str("; ");
            tx.push_str(&crate::source::postgres::pg_local_timeout_sql(ms));
        }
        ws.simple_query(&tx)
            .await
            .map_err(|e| crate::read::map_source_timeout_err(e, dl))?;
    }
    ws.copy_out_start(sql)
        .await
        .map_err(|e| crate::read::map_source_timeout_err(e, dl))
}

async fn try_fused_pg_agg(
    p: &Plan,
    t0: std::time::Instant,
    groups: &mut Groups,
    accs: &mut Vec<Acc>,
) -> Result<bool> {
    if std::env::var("APITAP_SQL_FUSED").is_ok_and(|v| v == "0")
        || serial_cap().is_some()
        || p.sides.len() != 1
        || p.star.is_some()
        || p.keys.is_some()
        || p.groups.len() > 2
        || p.aggs.is_empty()
        || p.aggs.len() > 16
        || GROUPS_EXACT.try_with(|_| ()).is_ok()
        || ROWS_ENOUGH.try_with(|_| ()).is_ok()
    {
        return Ok(false);
    }
    let side = &p.sides[p.group_side];
    if side.dialect != Dialect::Pg
        || side.whole
        || !side.local.is_empty()
        || !side.virt.is_empty()
        || !side.lookups.is_empty()
        || !side.computed.is_empty()
    {
        return Ok(false);
    }

    // Only positive equality semi-filters with already-populated integer KeySets.
    for s in &side.semis {
        if s.anti || s.not_in || s.cmp.is_some() || s.set.get().is_none() {
            return Ok(false);
        }
        let f = &side.schema[side.read[s.col]];
        if !matches!(f.kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64) {
            return Ok(false);
        }
    }

    // Check if any semi-filter is provably empty (instant 0-row answer, zero PG scan!).
    let mut semi_bounds_sql: Vec<String> = Vec::new();
    for s in &side.semis {
        match semi::narrowing_bounds(side, s.col) {
            Some(Kr::Empty) => return Ok(true),
            Some(Kr::Known(lo, hi)) => {
                let cname = &side.schema[side.read[s.col]].name;
                if let Some(in_sql) = s.set.get().and_then(|set| semi::sparse_in_for_set(Dialect::Pg, cname, set)) {
                    semi_bounds_sql.push(in_sql);
                } else {
                    semi_bounds_sql.push(format!("{} BETWEEN {lo} AND {hi}", quote(Dialect::Pg, cname)));
                }
            }
            _ => {}
        }
    }

    // Build deduplicated PG SELECT column list: semi cols FIRST (wire col 0 gating!),
    // then group cols, then agg cols.
    let mut pg_cols: Vec<(String, ArrowKind, bool /* padded */)> = Vec::new();
    let add_pg_col = |cols: &mut Vec<(String, ArrowKind, bool)>, f: &ArrowField| -> usize {
        if let Some(i) = cols.iter().position(|x| x.0 == f.name) {
            i
        } else {
            cols.push((f.name.clone(), f.kind, f.padded));
            cols.len() - 1
        }
    };

    let mut semi_checks: Vec<(usize, Arc<std::sync::OnceLock<semi::KeySet>>)> = Vec::with_capacity(side.semis.len());
    for s in &side.semis {
        let f = &side.schema[side.read[s.col]];
        let idx = add_pg_col(&mut pg_cols, f);
        semi_checks.push((idx, Arc::clone(&s.set)));
    }

    let mut grp_pg_idx: Vec<usize> = Vec::with_capacity(p.groups.len());
    for &gc in &p.groups {
        let f = &side.schema[side.read[gc]];
        match f.kind {
            ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 => {}
            ArrowKind::Utf8 if !f.ci && !f.ai && f.locale.is_none() => {}
            _ => return Ok(false),
        }
        grp_pg_idx.push(add_pg_col(&mut pg_cols, f));
    }

    // Collect all columns referenced by aggregates first so `pg_cols.len()` is fixed
    // before compiling the CSE `FlatExactTape` (which reserves `0..pg_cols.len()`).
    fn collect_vexpr_cols(e: &VExpr, out: &mut Vec<usize>) {
        match e {
            VExpr::Col(ci, _) => out.push(*ci),
            VExpr::Neg(x) | VExpr::Cast(x, _) | VExpr::Scaled(x, _) => collect_vexpr_cols(x, out),
            VExpr::Bin(l, _, r) => {
                collect_vexpr_cols(l, out);
                collect_vexpr_cols(r, out);
            }
            _ => {}
        }
    }
    for a in &p.aggs {
        if a.txt.is_some() {
            return Ok(false);
        }
        if let Some(expr) = &a.arg {
            let mut cis = Vec::new();
            collect_vexpr_cols(expr, &mut cis);
            for ci in cis {
                let f = &side.schema[side.read[ci]];
                add_pg_col(&mut pg_cols, f);
            }
        }
    }
    if pg_cols.len() > 16 || pg_cols.is_empty() {
        return Ok(false);
    }

    let mut tape = FlatExactTape::new(pg_cols.len());
    let mut agg_plans: Vec<FusedPgAggPlan> = Vec::with_capacity(p.aggs.len());
    for a in &p.aggs {
        match (a.f, &a.arg) {
            (AggFn::CountStar, _) => agg_plans.push(FusedPgAggPlan::CountStar),
            (f, Some(VExpr::Col(ci, k))) if matches!(k, ArrowKind::Float32 | ArrowKind::Float64) => {
                let cname = &side.schema[side.read[*ci]].name;
                let idx = pg_cols.iter().position(|x| x.0 == *cname).expect("col added");
                agg_plans.push(FusedPgAggPlan::FloatCol(f, a.ty, idx));
            }
            (f, Some(expr)) => {
                let Some((reg, _)) = tape.compile(expr, &mut |ci| {
                    let cname = &side.schema[side.read[ci]].name;
                    pg_cols.iter().position(|x| x.0 == *cname)
                }) else {
                    return Ok(false);
                };
                agg_plans.push(FusedPgAggPlan::Exact(f, a.ty, reg));
            }
            _ => return Ok(false),
        }
    }

    let use_flat_accs = agg_plans.iter().all(|ap| match ap {
        FusedPgAggPlan::CountStar => true,
        FusedPgAggPlan::Exact(f, ty, _) => matches!(
            (*f, *ty),
            (AggFn::Sum, Some(Ty::Dec(_)) | Some(Ty::Int))
                | (AggFn::Avg, Some(Ty::Dec(_)) | Some(Ty::Int))
                | (AggFn::Count, _)
        ),
        FusedPgAggPlan::FloatCol(..) => false,
    });

    let (clean_url, snap) = split_pg_snap_url(&side.url);
    let pg_src_t = quote(Dialect::Pg, &side.table);
    let src = crate::source::postgres::PgSource::connect_shared(&clean_url).await?;
    let pg_plan = crate::source::Source::probe(&src, &side.table).await?;
    let (ver, npages): (i32, i64) = sqlx::query_as(
        "SELECT current_setting('server_version_num')::int4, \
                (pg_relation_size($1::regclass) / current_setting('block_size')::int8)::int8",
    )
    .bind(&pg_src_t)
    .fetch_one(src.pool())
    .await
    .map_err(|e| Error::Transfer(format!("fused pg agg sizing: {e}")))?;
    if ver < 140_000 || npages <= 0 {
        return Ok(false);
    }

    let mut sel_encs: Vec<FusedPgSelCol> = Vec::with_capacity(pg_cols.len());
    for (cname, ckind, padded) in &pg_cols {
        let Some(cp) = pg_plan.cols.iter().find(|col| col.name == *cname) else {
            return Ok(false);
        };
        if *ckind == ArrowKind::Utf8 {
            if !matches!(cp.udt.as_str(), "varchar" | "bpchar" | "text" | "name") {
                return Ok(false);
            }
            sel_encs.push(FusedPgSelCol::Utf8 { padded: *padded });
        } else {
            let Some(enc) = FusedPgCol::from_plan(cp, *ckind) else {
                return Ok(false);
            };
            match enc {
                FusedPgCol::I16 | FusedPgCol::I32 | FusedPgCol::I64 => sel_encs.push(FusedPgSelCol::Int(enc)),
                FusedPgCol::Dec(_) => sel_encs.push(FusedPgSelCol::Dec(enc)),
                FusedPgCol::F32 | FusedPgCol::F64 => sel_encs.push(FusedPgSelCol::Float(enc)),
            }
        }
    }

    let want_pg = if npages >= 8_000 { 8usize } else if npages >= 1_000 { 4usize } else { 2usize };
    let n_pg = crate::rcvbuf::pipes_within(
        want_pg,
        crate::pipeline::mem_limit_bytes(),
        &crate::rcvbuf::endpoint_of(&clean_url),
    )
    .min(npages.max(1) as usize)
    .max(1);
    let sockets = crate::rcvbuf::Sockets::plan(n_pg);

    let sel_sql = pg_cols
        .iter()
        .map(|(n, ..)| quote(Dialect::Pg, n))
        .collect::<Vec<_>>()
        .join(", ");
    let mut all_conj = side.conj.clone();
    all_conj.extend(semi_bounds_sql);
    let base_where = all_conj.iter().map(|c| format!("({c})")).collect::<Vec<_>>().join(" AND ");
    let step_pages = (npages / n_pg as i64).max(1);
    let mut pg_sqls: Vec<String> = Vec::with_capacity(n_pg);
    for k in 0..n_pg {
        let p_lo = k as i64 * step_pages;
        let p_hi = (k as i64 + 1) * step_pages;
        let ctid = if n_pg == 1 {
            String::new()
        } else if k == 0 {
            format!("ctid < '({p_hi},0)'::tid")
        } else if k + 1 == n_pg {
            format!("ctid >= '({p_lo},0)'::tid")
        } else {
            format!("ctid >= '({p_lo},0)'::tid AND ctid < '({p_hi},0)'::tid")
        };
        let wh = match (ctid.is_empty(), base_where.is_empty()) {
            (true, true) => String::new(),
            (false, true) => format!(" WHERE {ctid}"),
            (true, false) => format!(" WHERE {base_where}"),
            (false, false) => format!(" WHERE {ctid} AND {base_where}"),
        };
        pg_sqls.push(format!("COPY (SELECT {sel_sql} FROM {pg_src_t}{wh}) TO STDOUT (FORMAT binary)"));
    }

    #[derive(Clone, Copy)]
    enum FlatAccOp {
        CountStar,
        Count(u8),
        SumDec(u8),
        SumInt(u8),
        Avg(u8),
    }
    let flat_ops_vec: Vec<FlatAccOp> = if use_flat_accs {
        agg_plans
            .iter()
            .map(|ap| match *ap {
                FusedPgAggPlan::CountStar => FlatAccOp::CountStar,
                FusedPgAggPlan::Exact(AggFn::Count, _, r) => FlatAccOp::Count(r),
                FusedPgAggPlan::Exact(AggFn::Sum, Some(Ty::Dec(_)), r) => FlatAccOp::SumDec(r),
                FusedPgAggPlan::Exact(AggFn::Sum, Some(Ty::Int), r) => FlatAccOp::SumInt(r),
                FusedPgAggPlan::Exact(AggFn::Avg, _, r) => FlatAccOp::Avg(r),
                _ => unreachable!(),
            })
            .collect()
    } else {
        Vec::new()
    };
    let sel_encs = Arc::new(sel_encs);
    let tape = Arc::new(tape);
    let agg_plans = Arc::new(agg_plans);
    let flat_ops = Arc::new(flat_ops_vec);
    let grp_pg_idx = Arc::new(grp_pg_idx);
    let semi_checks = Arc::new(semi_checks);
    let abort_fallback = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let na = p.aggs.len();
    let ngcols = p.groups.len();
    let pg_ncols = pg_cols.len();
    let max_groups: usize = if !semi_checks.is_empty() && na <= 4 {
        20_000
    } else if ngcols == 1 && na <= 2 {
        16_384
    } else {
        1024
    };
    let two_utf8_grp = ngcols == 2
        && matches!(sel_encs[grp_pg_idx[0]], FusedPgSelCol::Utf8 { .. })
        && matches!(sel_encs[grp_pg_idx[1]], FusedPgSelCol::Utf8 { .. });

    let dl = sql_deadline();
    let mut handles = Vec::with_capacity(pg_sqls.len());
    for sql in pg_sqls {
        let url = clean_url.clone();
        let snap = snap.clone();
        let sockets = sockets.clone();
        let encs = Arc::clone(&sel_encs);
        let tape = Arc::clone(&tape);
        let plans = Arc::clone(&agg_plans);
        let fops = Arc::clone(&flat_ops);
        let gidx = Arc::clone(&grp_pg_idx);
        let semis = Arc::clone(&semi_checks);
        let abort = Arc::clone(&abort_fallback);
        handles.push(tokio::spawn(async move {
            let (mut ws, from_pool) = crate::wire::walsender::Walsender::connect_read_pooled(&url).await?;
            let mut _rcv = if ws.raw_fd() >= 0 {
                crate::rcvbuf::apply(ws.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url))
            } else {
                crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::Pg)
            };
            let start_res = fused_pg_copy_start(&mut ws, snap.as_deref(), dl, &sql).await;
            let timed_out = dl.is_some_and(|d| d <= std::time::Instant::now());
            if start_res.is_err() && from_pool && !timed_out {
                let mut fresh = crate::wire::walsender::Walsender::connect_read(&url).await?;
                let _ = fresh.simple_query("SET jit = off").await;
                _rcv = if fresh.raw_fd() >= 0 {
                    crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url))
                } else {
                    crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::Pg)
                };
                ws = fresh;
                fused_pg_copy_start(&mut ws, snap.as_deref(), dl, &sql).await?;
            } else {
                start_res?;
            }

            let mut local_groups = Groups::default();
            let mut local_accs: Vec<Acc> = Vec::new();
            let mut flat_sums: Vec<i128> = Vec::new();
            let mut flat_cnts: Vec<u64> = Vec::new();
            let mut lut2: [(u16, u32); 16] = [(0, u32::MAX); 16];
            let mut lut2_len = 0usize;
            let mut kb = Vec::with_capacity(48);
            let mut piece: Vec<u8> = Vec::with_capacity(264 << 10);
            let mut carry: Vec<u8> = Vec::new();
            let mut header_done = false;
            let mut eof_trailer = false;
            let mut regs_i64 = [0i64; 32];
            let mut regs_i128 = [0i128; 32];
            let mut vals_f64 = [0.0f64; 16];
            let mut field_spans = [(0usize, 0usize); 16];
            let has_semis = !semis.is_empty();
            let semi0_ks: Option<&semi::KeySet> = semis.first().and_then(|(ci, s)| (*ci == 0).then(|| s.get()).flatten());

            while !eof_trailer
                && !abort.load(std::sync::atomic::Ordering::Relaxed)
                && ws
                    .copy_out_next(&mut piece, 256 << 10)
                    .await
                    .map_err(|e| crate::read::map_source_timeout_err(e, dl))?
            {
                let use_carry = !carry.is_empty();
                if use_carry {
                    carry.extend_from_slice(&piece);
                }
                let buf: &[u8] = if use_carry { &carry } else { &piece };
                let buf_len = buf.len();
                let mut pos = 0usize;
                let mut need_more = false;
                if !header_done {
                    if buf_len < 19 {
                        need_more = true;
                    } else {
                        if &buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                            return Err(Error::Transfer("fused pg agg: bad PGCOPY header".into()));
                        }
                        let ext = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
                        if buf_len < 19 + ext {
                            need_more = true;
                        } else {
                            pos = 19 + ext;
                            header_done = true;
                        }
                    }
                }
                while !need_more && pos + 2 <= buf_len {
                    let row_start = pos;
                    let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
                    if nf == -1 {
                        eof_trailer = true;
                        pos += 2;
                        break;
                    }
                    if nf as usize != pg_ncols {
                        return Err(Error::Transfer(format!(
                            "fused pg agg: expected {pg_ncols} cols, got {nf}"
                        )));
                    }
                    let mut p2 = pos + 2;
                    let mut complete = true;
                    let mut skipped_row = false;
                    let mut null_mask: u32 = 0;
                    let mut all_i64 = tape.ops_i64_ok;
                    for ci in 0..pg_ncols {
                        if p2 + 4 > buf_len {
                            complete = false;
                            break;
                        }
                        let fl = i32::from_be_bytes([buf[p2], buf[p2 + 1], buf[p2 + 2], buf[p2 + 3]]);
                        p2 += 4;
                        if fl < 0 {
                            null_mask |= 1u32 << ci;
                            if ci == 0 && semi0_ks.is_some() {
                                skipped_row = true;
                                // Skip remaining columns without decoding payloads.
                                let mut rem_c = 1usize;
                                while rem_c < pg_ncols {
                                    if p2 + 4 > buf_len {
                                        complete = false;
                                        break;
                                    }
                                    let rl = i32::from_be_bytes([buf[p2], buf[p2 + 1], buf[p2 + 2], buf[p2 + 3]]);
                                    p2 += 4;
                                    if rl >= 0 {
                                        let url = rl as usize;
                                        if p2 + url > buf_len {
                                            complete = false;
                                            break;
                                        }
                                        p2 += url;
                                    }
                                    rem_c += 1;
                                }
                                break;
                            }
                            continue;
                        }
                        let ufl = fl as usize;
                        if p2 + ufl > buf_len {
                            complete = false;
                            break;
                        }
                        let sl = &buf[p2..p2 + ufl];
                        field_spans[ci] = (p2, p2 + ufl);
                        p2 += ufl;
                        match encs[ci] {
                            FusedPgSelCol::Utf8 { .. } => {}
                            FusedPgSelCol::Int(ec) => {
                                let Some(k) = ec.decode_key(sl) else {
                                    return Err(bad("fused pg agg: bad int col"));
                                };
                                if ci == 0 {
                                    if let Some(ks) = semi0_ks {
                                        if !ks.has(k) {
                                            skipped_row = true;
                                            let mut rem_c = 1usize;
                                            while rem_c < pg_ncols {
                                                if p2 + 4 > buf_len {
                                                    complete = false;
                                                    break;
                                                }
                                                let rl = i32::from_be_bytes([buf[p2], buf[p2 + 1], buf[p2 + 2], buf[p2 + 3]]);
                                                p2 += 4;
                                                if rl >= 0 {
                                                    let url = rl as usize;
                                                    if p2 + url > buf_len {
                                                        complete = false;
                                                        break;
                                                    }
                                                    p2 += url;
                                                }
                                                rem_c += 1;
                                            }
                                            break;
                                        }
                                    }
                                }
                                regs_i64[ci] = k;
                                regs_i128[ci] = i128::from(k);
                            }
                            FusedPgSelCol::Dec(ec) => {
                                let v = ec.decode_i128(sl)?;
                                regs_i128[ci] = v;
                                if let Ok(v64) = i64::try_from(v) {
                                    regs_i64[ci] = v64;
                                } else {
                                    all_i64 = false;
                                }
                            }
                            FusedPgSelCol::Float(ec) => {
                                match ec.decode_num(sl)? {
                                    Num::Float(x) => vals_f64[ci] = x,
                                    _ => return Err(bad("fused pg agg: bad float col")),
                                }
                            }
                        }
                    }
                    if !complete {
                        pos = row_start;
                        break;
                    }
                    pos = p2;
                    if skipped_row {
                        continue;
                    }
                    if has_semis && semis.len() > 1 {
                        let mut pass = true;
                        for (sci, sset) in semis.iter().skip(1) {
                            if (null_mask & (1u32 << *sci)) != 0
                                || !sset.get().expect("semi loaded").has(regs_i64[*sci])
                            {
                                pass = false;
                                break;
                            }
                        }
                        if !pass {
                            continue;
                        }
                    }

                    // Resolve group id (fast 0-group / 2-col 1-byte ASCII LUT / general <= max_groups).
                    let gid: usize = if ngcols == 0 {
                        if local_groups.keys.is_empty() {
                            local_groups.id(&[])?;
                            if use_flat_accs {
                                flat_sums.resize(na, 0);
                                flat_cnts.resize(na, 0);
                            } else {
                                local_accs.resize(na, Acc::None);
                            }
                        }
                        0
                    } else if two_utf8_grp
                        && (null_mask & ((1u32 << gidx[0]) | (1u32 << gidx[1]))) == 0
                        && (field_spans[gidx[0]].1 - field_spans[gidx[0]].0) == 1
                        && (field_spans[gidx[1]].1 - field_spans[gidx[1]].0) == 1
                        && buf[field_spans[gidx[0]].0] < 0x80
                        && buf[field_spans[gidx[1]].0] < 0x80
                        && buf[field_spans[gidx[0]].0] != b' '
                        && buf[field_spans[gidx[1]].0] != b' '
                    {
                        let b0 = buf[field_spans[gidx[0]].0];
                        let b1 = buf[field_spans[gidx[1]].0];
                        let pair = ((b0 as u16) << 8) | (b1 as u16);
                        let mut found = u32::MAX;
                        for &(pk, pg) in &lut2[..lut2_len] {
                            if pk == pair {
                                found = pg;
                                break;
                            }
                        }
                        if found != u32::MAX {
                            found as usize
                        } else {
                            kb.clear();
                            kb.extend_from_slice(&[5, 1, 0, 0, 0, b0, 5, 1, 0, 0, 0, b1]);
                            let g = local_groups.id(&kb)?;
                            if local_groups.keys.len() > max_groups {
                                abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                break;
                            }
                            if lut2_len < lut2.len() {
                                lut2[lut2_len] = (pair, g);
                                lut2_len += 1;
                            }
                            let gi = g as usize;
                            if use_flat_accs {
                                if flat_cnts.len() < (gi + 1) * na {
                                    flat_sums.resize((gi + 1) * na, 0);
                                    flat_cnts.resize((gi + 1) * na, 0);
                                }
                            } else if local_accs.len() < (gi + 1) * na {
                                local_accs.resize((gi + 1) * na, Acc::None);
                            }
                            gi
                        }
                    } else {
                        kb.clear();
                        for &ci in gidx.iter() {
                            if (null_mask & (1u32 << ci)) != 0 {
                                kb.push(0);
                                continue;
                            }
                            match encs[ci] {
                                FusedPgSelCol::Utf8 { padded } => {
                                    let (s0, s1) = field_spans[ci];
                                    let mut sl = &buf[s0..s1];
                                    if std::str::from_utf8(sl).is_err() {
                                        abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                        break;
                                    }
                                    if padded {
                                        while sl.last() == Some(&b' ') {
                                            sl = &sl[..sl.len() - 1];
                                        }
                                    }
                                    kb.push(5);
                                    kb.extend_from_slice(&(sl.len() as u32).to_le_bytes());
                                    kb.extend_from_slice(sl);
                                }
                                FusedPgSelCol::Int(_) => {
                                    kb.push(1);
                                    kb.extend_from_slice(&8u32.to_le_bytes());
                                    kb.extend_from_slice(&regs_i64[ci].to_le_bytes());
                                }
                                _ => unreachable!(),
                            }
                        }
                        if abort.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let g = local_groups.id(&kb)? as usize;
                        if local_groups.keys.len() > max_groups {
                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                            break;
                        }
                        if use_flat_accs {
                            if flat_cnts.len() < (g + 1) * na {
                                flat_sums.resize((g + 1) * na, 0);
                                flat_cnts.resize((g + 1) * na, 0);
                            }
                        } else if local_accs.len() < (g + 1) * na {
                            local_accs.resize((g + 1) * na, Acc::None);
                        }
                        g
                    };

                    // Evaluate CSE tape once per surviving row (i64 fast path with i128 fallback).
                    let (used_i64, eval_null) = if tape.ops.is_empty() {
                        (all_i64, null_mask)
                    } else if all_i64 {
                        match tape.eval_i64(&mut regs_i64, null_mask)? {
                            Some(nm) => (true, nm),
                            None => (false, tape.eval_i128(&mut regs_i128, null_mask)?),
                        }
                    } else {
                        (false, tape.eval_i128(&mut regs_i128, null_mask)?)
                    };

                    let base = gid * na;
                    if use_flat_accs {
                        if used_i64 && eval_null == 0 {
                            let sums = &mut flat_sums[base..base + na];
                            let cnts = &mut flat_cnts[base..base + na];
                            for (ai, &op) in fops.iter().enumerate() {
                                match op {
                                    FlatAccOp::CountStar | FlatAccOp::Count(_) => {
                                        cnts[ai] += 1;
                                    }
                                    FlatAccOp::SumDec(reg) => {
                                        let v = i128::from(regs_i64[reg as usize]);
                                        sums[ai] = sums[ai]
                                            .checked_add(v)
                                            .ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                                        cnts[ai] += 1;
                                    }
                                    FlatAccOp::SumInt(reg) => {
                                        let next = (sums[ai] as i64)
                                            .checked_add(regs_i64[reg as usize])
                                            .ok_or_else(|| bad("SUM overflowed 64-bit integers"))?;
                                        sums[ai] = i128::from(next);
                                        cnts[ai] += 1;
                                    }
                                    FlatAccOp::Avg(reg) => {
                                        let v = i128::from(regs_i64[reg as usize]);
                                        if let Some(ns) = sums[ai].checked_add(v) {
                                            sums[ai] = ns;
                                            cnts[ai] += 1;
                                        } else {
                                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                            break;
                                        }
                                    }
                                }
                            }
                        } else {
                            for (ai, &op) in fops.iter().enumerate() {
                                let idx = base + ai;
                                match op {
                                    FlatAccOp::CountStar => {
                                        flat_cnts[idx] += 1;
                                    }
                                    FlatAccOp::Count(reg) => {
                                        if (eval_null & (1u32 << reg)) == 0 {
                                            flat_cnts[idx] += 1;
                                        }
                                    }
                                    FlatAccOp::SumDec(reg) => {
                                        if (eval_null & (1u32 << reg)) != 0 {
                                            continue;
                                        }
                                        let v = if used_i64 {
                                            i128::from(regs_i64[reg as usize])
                                        } else {
                                            regs_i128[reg as usize]
                                        };
                                        flat_sums[idx] = flat_sums[idx]
                                            .checked_add(v)
                                            .ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?;
                                        flat_cnts[idx] += 1;
                                    }
                                    FlatAccOp::SumInt(reg) => {
                                        if (eval_null & (1u32 << reg)) != 0 {
                                            continue;
                                        }
                                        let v = if used_i64 {
                                            regs_i64[reg as usize]
                                        } else {
                                            regs_i128[reg as usize] as i64
                                        };
                                        let next = (flat_sums[idx] as i64)
                                            .checked_add(v)
                                            .ok_or_else(|| bad("SUM overflowed 64-bit integers"))?;
                                        flat_sums[idx] = i128::from(next);
                                        flat_cnts[idx] += 1;
                                    }
                                    FlatAccOp::Avg(reg) => {
                                        if (eval_null & (1u32 << reg)) != 0 {
                                            continue;
                                        }
                                        let v = if used_i64 {
                                            i128::from(regs_i64[reg as usize])
                                        } else {
                                            regs_i128[reg as usize]
                                        };
                                        if let Some(ns) = flat_sums[idx].checked_add(v) {
                                            flat_sums[idx] = ns;
                                            flat_cnts[idx] += 1;
                                        } else {
                                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        for (ai, ap) in plans.iter().enumerate() {
                            let slot = &mut local_accs[base + ai];
                            match *ap {
                                FusedPgAggPlan::CountStar => match slot {
                                    Acc::N(c) => *c += 1,
                                    _ => *slot = Acc::N(1),
                                },
                                FusedPgAggPlan::Exact(f, ty, reg) => {
                                    if (eval_null & (1u32 << reg)) != 0 {
                                        continue;
                                    }
                                    let v = if used_i64 {
                                        i128::from(regs_i64[reg as usize])
                                    } else {
                                        regs_i128[reg as usize]
                                    };
                                    match (f, ty) {
                                        (AggFn::Sum, Some(Ty::Dec(_))) => match slot {
                                            Acc::D(s) => *s = s.checked_add(v).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                                            Acc::None => *slot = Acc::D(v),
                                            _ => fold(slot, f, ty, Num::Dec(v))?,
                                        },
                                        (AggFn::Sum, Some(Ty::Int)) => match slot {
                                            Acc::I(s) => *s = s.checked_add(v as i64).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                                            Acc::None => *slot = Acc::I(v as i64),
                                            _ => fold(slot, f, ty, Num::Int(v as i64))?,
                                        },
                                        (AggFn::Avg, Some(Ty::Dec(_))) => match slot {
                                            Acc::AvgD(s, c) => {
                                                if let Some(ns) = s.checked_add(v) {
                                                    *s = ns;
                                                    *c += 1;
                                                } else {
                                                    let p10 = pow10f(scale(ty.unwrap_or(Ty::Int)));
                                                    *slot = Acc::Avg(*s as f64 / p10 + v as f64 / p10, *c + 1);
                                                }
                                            }
                                            Acc::None => *slot = Acc::AvgD(v, 1),
                                            _ => fold(slot, f, ty, Num::Dec(v))?,
                                        },
                                        (AggFn::Count, _) => match slot {
                                            Acc::N(c) => *c += 1,
                                            _ => *slot = Acc::N(1),
                                        },
                                        (_, Some(Ty::Int)) => fold(slot, f, ty, Num::Int(v as i64))?,
                                        _ => fold(slot, f, ty, Num::Dec(v))?,
                                    }
                                }
                                FusedPgAggPlan::FloatCol(f, ty, ci) => {
                                    if (null_mask & (1u32 << ci)) == 0 {
                                        fold(slot, f, ty, Num::Float(vals_f64[ci]))?;
                                    }
                                }
                            }
                        }
                    }
                }
                if pos < buf_len {
                    let rem = buf_len - pos;
                    if !use_carry {
                        carry.extend_from_slice(&piece[pos..]);
                    } else {
                        carry.copy_within(pos.., 0);
                        carry.truncate(rem);
                    }
                } else {
                    carry.clear();
                }
            }
            if snap.is_some() || dl.is_some() {
                let _ = ws.simple_query("COMMIT").await;
            }
            if !abort.load(std::sync::atomic::Ordering::Acquire) {
                ws.return_read_pooled(&url);
                if use_flat_accs {
                    let ng_loc = local_groups.keys.len().min(flat_cnts.len() / na);
                    local_accs = Vec::with_capacity(ng_loc * na);
                    for gi in 0..ng_loc {
                        let base = gi * na;
                        for (ai, ap) in plans.iter().enumerate() {
                            let cnt = flat_cnts[base + ai];
                            let sum = flat_sums[base + ai];
                            let acc = if cnt == 0 {
                                Acc::None
                            } else {
                                match *ap {
                                    FusedPgAggPlan::CountStar | FusedPgAggPlan::Exact(AggFn::Count, ..) => Acc::N(cnt),
                                    FusedPgAggPlan::Exact(AggFn::Sum, Some(Ty::Dec(_)), _) => Acc::D(sum),
                                    FusedPgAggPlan::Exact(AggFn::Sum, Some(Ty::Int), _) => Acc::I(sum as i64),
                                    FusedPgAggPlan::Exact(AggFn::Avg, ..) => Acc::AvgD(sum, cnt),
                                    _ => unreachable!(),
                                }
                            };
                            local_accs.push(acc);
                        }
                    }
                }
            }
            Ok::<(Groups, Vec<Acc>), Error>((local_groups, local_accs))
        }));
    }

    let mut parts: Vec<(Groups, Vec<Acc>)> = Vec::with_capacity(handles.len());
    for h in handles {
        parts.push(
            h.await
                .map_err(|e| Error::Transfer(format!("fused pg agg task panicked: {e}")))??,
        );
    }
    if abort_fallback.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(false);
    }
    for (lg, la) in parts {
        for gi in 0..lg.keys.len() {
            let dst_g = groups.id(&lg.keys[gi])? as usize;
            if accs.len() < (dst_g + 1) * na {
                accs.resize((dst_g + 1) * na, Acc::None);
            }
            for (ai, ag) in p.aggs.iter().enumerate() {
                merge_acc(&mut accs[dst_g * na + ai], la[gi * na + ai].clone(), ag)?;
            }
        }
    }
    if dbg() {
        eprintln!(
            "[sql] fused pg agg {}: {} groups in {:.2}s cpu={:.2}s",
            side.name,
            groups.keys.len(),
            t0.elapsed().as_secs_f64(),
            cpu_s()
        );
    }
    Ok(true)
}

/// Fused zero-materialization cross-server join fast path (`MySQL build × PG probe`):
/// builds directly off `MyWire` into `Arc<Vec<AtomicU8>>` while concurrently starting
/// parallel Postgres `ctid` `COPY BINARY` scans into kernel buffers, then probes
/// directly off `Walsender::copy_out_next` into worker-local `Vec<Acc>` with zero
/// `ArrowBatch` allocations and zero intermediate channels.
///
/// Returns `Ok(true)` if the pass was executed and answered in full, or `Ok(false)`
/// to fall back cleanly to the general [`join_pass`] path.
#[allow(clippy::too_many_arguments)]
async fn try_fused_join(
    c: &PassCtx<'_>,
    lo: i64,
    hi: i64,
    groups: &mut Groups,
    accs: &mut Vec<Acc>,
    hit: &mut Vec<bool>,
) -> Result<bool> {
    if std::env::var("APITAP_SQL_FUSED").is_ok_and(|v| v == "0") || serial_cap().is_some() {
        return Ok(false);
    }
    let p = c.p;
    let bs = p.group_side;
    let ps = p.agg_side;
    if p.star.is_some()
        || !p.orx.is_empty()
        || !c.first_unsplit
        || !c.spill.borrow().is_empty()
        || !groups.keys.is_empty()
        || p.groups.len() > 1
        || (lo, hi) == (i64::MIN, i64::MAX)
        || lo > hi
    {
        return Ok(false);
    }
    let bside = &p.sides[bs];
    let pside = &p.sides[ps];
    if bside.dialect != Dialect::My || pside.dialect != Dialect::Pg {
        return Ok(false);
    }
    if bside.whole
        || pside.whole
        || !bside.virt.is_empty()
        || !pside.virt.is_empty()
        || !bside.lookups.is_empty()
        || !pside.lookups.is_empty()
        || !bside.computed.is_empty()
        || !pside.computed.is_empty()
        || !bside.local.is_empty()
        || !pside.local.is_empty()
        || !bside.semis.is_empty()
        || !pside.semis.is_empty()
        || !bside.flags.is_empty()
    {
        return Ok(false);
    }
    let span = match u64::try_from(hi as i128 - lo as i128 + 1) {
        Ok(s) if s > 0 && s <= c.dmax && s <= c.budget && s <= (24 << 20) => s as usize,
        _ => return Ok(false),
    };
    let bkey = c.k.iter().find(|x| x.0 == bs).expect("both sides keyed").1;
    let pkey = c.k.iter().find(|x| x.0 == ps).expect("both sides keyed").1;
    let bkey_name = bside.schema[bside.read[bkey]].name.clone();
    let pkey_name = pside.schema[pside.read[pkey]].name.clone();
    let gcol_info: Option<(String, ArrowKind)> = p.groups.first().map(|&gc| {
        let f = &bside.schema[bside.read[gc]];
        (f.name.clone(), f.kind)
    });
    if let Some((_, k)) = &gcol_info {
        if !matches!(k, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 | ArrowKind::Bool | ArrowKind::Utf8) {
            return Ok(false);
        }
    }

    // Build deduplicated PG SELECT column list: col 0 = pkey, cols 1.. = direct agg cols.
    let mut pg_select_cols: Vec<(String, ArrowKind)> = vec![(pkey_name.clone(), pside.schema[pside.read[pkey]].kind)];
    let mut agg_raw: Vec<(AggFn, Option<Ty>, Option<usize>)> = Vec::with_capacity(p.aggs.len());
    for a in &p.aggs {
        if a.txt.is_some() {
            return Ok(false);
        }
        match (a.f, &a.arg) {
            (AggFn::CountStar, _) => agg_raw.push((AggFn::CountStar, a.ty, None)),
            (f, Some(VExpr::Col(ci, k))) => {
                if !matches!(k, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64 | ArrowKind::Float32 | ArrowKind::Float64 | ArrowKind::Decimal { .. }) {
                    return Ok(false);
                }
                let cname = &pside.schema[pside.read[*ci]].name;
                let idx = match pg_select_cols.iter().position(|(n, _)| n == cname) {
                    Some(i) => i,
                    None => {
                        pg_select_cols.push((cname.clone(), *k));
                        pg_select_cols.len() - 1
                    }
                };
                agg_raw.push((f, a.ty, Some(idx)));
            }
            _ => return Ok(false),
        }
    }
    if pg_select_cols.len() > 16 {
        return Ok(false);
    }

    // Probe MySQL & PG column metadata + PG heap page count concurrently.
    let (pg_clean_url, pg_snap) = split_pg_snap_url(&pside.url);
    let pg_src_t = quote(Dialect::Pg, &pside.table);
    let my_url_ref = bside.url.clone();
    let my_table_ref = bside.table.clone();
    let pg_url_ref = pg_clean_url.clone();
    let pg_table_ref = pside.table.clone();
    let pg_src_t_ref = pg_src_t.clone();
    let (my_plan, (pg_plan, pg_pages)) = tokio::try_join!(
        async {
            let s = crate::source::mysql::MySqlSource::connect_shared(&my_url_ref).await?;
            crate::source::Source::probe(&s, &my_table_ref).await
        },
        async {
            let s = crate::source::postgres::PgSource::connect_shared(&pg_url_ref).await?;
            let plan = crate::source::Source::probe(&s, &pg_table_ref).await?;
            let (ver, npages): (i32, i64) = sqlx::query_as(
                "SELECT current_setting('server_version_num')::int4, \
                        (pg_relation_size($1::regclass) / current_setting('block_size')::int8)::int8",
            )
            .bind(&pg_src_t_ref)
            .fetch_one(s.pool())
            .await
            .map_err(|e| Error::Transfer(format!("fused pg sizing: {e}")))?;
            Ok::<_, Error>((plan, (ver >= 140_000 && npages > 0).then_some(npages)))
        }
    )?;
    let Some(npages) = pg_pages else { return Ok(false) };

    // Resolve MySQL wire encodings.
    let my_key_enc = my_plan
        .cols
        .iter()
        .find(|col| col.name.eq_ignore_ascii_case(&bkey_name))
        .and_then(FusedMyCol::from_plan)
        .filter(|e| !matches!(e, FusedMyCol::Str));
    let Some(my_key_enc) = my_key_enc else { return Ok(false) };
    let my_gcol_enc: Option<(FusedMyCol, ArrowKind)> = match &gcol_info {
        None => None,
        Some((gname, gkind)) => {
            let Some(enc) = my_plan
                .cols
                .iter()
                .find(|col| col.name.eq_ignore_ascii_case(gname))
                .and_then(FusedMyCol::from_plan)
            else {
                return Ok(false);
            };
            Some((enc, *gkind))
        }
    };

    // Resolve PG wire encodings.
    let mut pg_encs: Vec<FusedPgCol> = Vec::with_capacity(pg_select_cols.len());
    for (cname, ckind) in &pg_select_cols {
        let Some(enc) = pg_plan
            .cols
            .iter()
            .find(|col| col.name == *cname)
            .and_then(|col| FusedPgCol::from_plan(col, *ckind))
        else {
            return Ok(false);
        };
        pg_encs.push(enc);
    }
    if !matches!(pg_encs[0], FusedPgCol::I16 | FusedPgCol::I32 | FusedPgCol::I64) {
        return Ok(false);
    }
    let agg_specs: Arc<Vec<FusedAggSpec>> = Arc::new(
        agg_raw
            .into_iter()
            .map(|(f, ty, ci)| FusedAggSpec {
                f,
                ty,
                pg_col_idx: ci,
                pg_col_enc: ci.map(|i| pg_encs[i]),
            })
            .collect(),
    );

    // Prepare MySQL build SQL spans (up to 8 pipes for large spans) and PG ctid COPY spans
    // (up to 8 pipes). Run MySQL build FIRST and drop its socket reservations before starting
    // PG ctid scans so neither server fights for host CPU or stalls on a full SO_RCVBUF.
    let want_my = if span >= 250_000 { 8usize } else { 4usize };
    let n_my = crate::rcvbuf::pipes_within(
        want_my,
        crate::pipeline::mem_limit_bytes(),
        &crate::rcvbuf::endpoint_of(&bside.url),
    )
    .min(span)
    .max(1);
    let my_sel = match &gcol_info {
        Some((gname, _)) => format!("{}, {}", quote(Dialect::My, &bkey_name), quote(Dialect::My, gname)),
        None => quote(Dialect::My, &bkey_name),
    };
    let my_table_q = quote(Dialect::My, &bside.table);
    let my_key_q = quote(Dialect::My, &bkey_name);
    let my_base_where = if bside.conj.is_empty() {
        String::new()
    } else {
        format!(" AND {}", bside.conj.iter().map(|x| format!("({x})")).collect::<Vec<_>>().join(" AND "))
    };
    let mut my_sqls: Vec<(i64, i64, String)> = Vec::with_capacity(n_my);
    let span_i128 = hi as i128 - lo as i128 + 1;
    for k in 0..n_my {
        let rlo = (lo as i128 + (span_i128 * k as i128) / n_my as i128) as i64;
        let rhi = if k + 1 == n_my {
            hi
        } else {
            (lo as i128 + (span_i128 * (k as i128 + 1)) / n_my as i128 - 1) as i64
        };
        if rlo <= rhi {
            my_sqls.push((
                rlo,
                rhi,
                format!(
                    "SELECT {my_sel} FROM {my_table_q} WHERE {my_key_q} BETWEEN {rlo} AND {rhi}{my_base_where}"
                ),
            ));
        }
    }

    // Compute PG ctid page span (narrowed via `c.parts` when key-ordered) and pipe count
    // before reserving `my_sockets` so `pipes_within` sees the full budget.
    let (page_start, page_end) = {
        let guard = c.parts.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_deref() {
            Some(parts)
                if !parts.is_empty()
                    && !std::env::var("APITAP_SQL_NARROW").is_ok_and(|v| v == "0") =>
            {
                let hit: Vec<&Part> = parts
                    .iter()
                    .filter(|x| x.keys.is_some_and(|(a, b)| a <= hi && b >= lo))
                    .collect();
                if hit.is_empty() {
                    return Ok(true);
                }
                if hit.len() < parts.len() {
                    let s = hit.iter().map(|x| x.pages.0).min().unwrap_or(0).max(0);
                    let e = if hit.iter().any(|x| x.pages.1.is_none()) {
                        npages
                    } else {
                        hit.iter()
                            .filter_map(|x| x.pages.1)
                            .max()
                            .unwrap_or(npages)
                            .min(npages)
                    };
                    if e > s { (s, e) } else { (0, npages) }
                } else {
                    (0, npages)
                }
            }
            _ => (0, npages),
        }
    };
    let span_pages = (page_end - page_start).max(1);
    let want_pg = if span_pages >= 64_000 && span <= 8_000_000 {
        8usize
    } else if span_pages >= 16_000 {
        6usize
    } else {
        4usize
    };
    let n_pg = crate::rcvbuf::pipes_within(
        want_pg,
        crate::pipeline::mem_limit_bytes(),
        &crate::rcvbuf::endpoint_of(&pg_clean_url),
    )
    .min(span_pages as usize)
    .max(1);
    let pg_sel = pg_select_cols
        .iter()
        .map(|(n, _)| quote(Dialect::Pg, n))
        .collect::<Vec<_>>()
        .join(", ");
    let mut pg_conj = pside.conj.clone();
    pg_conj.push(format!("{} BETWEEN {lo} AND {hi}", quote(Dialect::Pg, &pkey_name)));
    let pg_where = pg_conj.iter().map(|x| format!("({x})")).collect::<Vec<_>>().join(" AND ");
    let mut pg_sqls: Vec<String> = Vec::with_capacity(n_pg);
    let step_pages = (span_pages / n_pg as i64).max(1);
    for k in 0..n_pg {
        let p_lo = page_start + k as i64 * step_pages;
        let p_hi = page_start + (k as i64 + 1) * step_pages;
        let ctid_pred = if n_pg == 1 {
            if page_start == 0 && page_end >= npages {
                String::new()
            } else if page_start == 0 {
                format!("ctid < '({page_end},0)'::tid AND ")
            } else if page_end >= npages {
                format!("ctid >= '({page_start},0)'::tid AND ")
            } else {
                format!("ctid >= '({page_start},0)'::tid AND ctid < '({page_end},0)'::tid AND ")
            }
        } else if k == 0 {
            if page_start == 0 {
                format!("ctid < '({p_hi},0)'::tid AND ")
            } else {
                format!("ctid >= '({page_start},0)'::tid AND ctid < '({p_hi},0)'::tid AND ")
            }
        } else if k + 1 == n_pg {
            if page_end >= npages {
                format!("ctid >= '({p_lo},0)'::tid AND ")
            } else {
                format!("ctid >= '({p_lo},0)'::tid AND ctid < '({page_end},0)'::tid AND ")
            }
        } else {
            format!("ctid >= '({p_lo},0)'::tid AND ctid < '({p_hi},0)'::tid AND ")
        };
        pg_sqls.push(format!(
            "COPY (SELECT {pg_sel} FROM {pg_src_t} WHERE {ctid_pred}{pg_where}) TO STDOUT (FORMAT binary)"
        ));
    }

    // Allocate direct atomic map (`span` bytes, initialized to u8::MAX).
    let map: Arc<Vec<std::sync::atomic::AtomicU8>> = Arc::new(
        (0..span).map(|_| std::sync::atomic::AtomicU8::new(u8::MAX)).collect(),
    );
    let shared_groups: Arc<std::sync::Mutex<Groups>> = Arc::new(std::sync::Mutex::new(Groups::default()));
    let fallback_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Phase 1: Spawn MySQL build tasks into `FuturesUnordered` so completed workers release
    // their socket reservations immediately, allowing staggered early PG `ctid` pre-reads.
    let n_my_tasks = my_sqls.len();
    let my_sockets = crate::rcvbuf::Sockets::plan(n_my_tasks.max(1));
    let mut my_handles: futures::stream::FuturesUnordered<tokio::task::JoinHandle<Result<u64>>> =
        futures::stream::FuturesUnordered::new();
    let dl = sql_deadline();
    let my_url_arc: Arc<str> = Arc::from(bside.url.as_str());
    for (rlo, rhi, sql) in my_sqls {
        let url = Arc::clone(&my_url_arc);
        let sockets = my_sockets.clone();
        let map = Arc::clone(&map);
        let sgroups = Arc::clone(&shared_groups);
        let abort = Arc::clone(&fallback_flag);
        my_handles.push(tokio::spawn(async move {
            // B225: Timed SQL Studio reads on MySQL/MariaDB MUST use a dedicated non-pooled
            // socket so session timeout settings can never leak back to the pool.
            let (mut w, from_pool) = if dl.is_some() {
                (crate::wire::mywire::MyWire::connect(&url).await?, false)
            } else {
                crate::wire::mywire::MyWire::connect_pooled(&url).await?
            };
            let mut _rcv = if w.raw_fd() >= 0 {
                crate::rcvbuf::apply(w.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::My, &crate::rcvbuf::endpoint_of(&url))
            } else {
                crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::My)
            };
            if let Some(d) = dl {
                let rem_ms = crate::read::remaining_timeout_ms(d)?;
                w.exec(&crate::source::mysql::mysql_set_timeout_sql(w.is_mariadb(), rem_ms))
                    .await
                    .map_err(|e| crate::read::map_source_timeout_err(e, dl))?;
            }
            let (sid, ncols) = match w.prepare(&sql).await {
                Ok(v) => v,
                Err(_) if from_pool => {
                    let mut fresh = crate::wire::mywire::MyWire::connect(&url).await?;
                    _rcv = if fresh.raw_fd() >= 0 {
                        crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::My, &crate::rcvbuf::endpoint_of(&url))
                    } else {
                        crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::My)
                    };
                    let v = fresh.prepare(&sql).await?;
                    w = fresh;
                    v
                }
                Err(e) => return Err(crate::read::map_source_timeout_err(e, dl)),
            };
            w.execute(sid)
                .await
                .map_err(|e| crate::read::map_source_timeout_err(e, dl))?;
            let nbm = (ncols + 7 + 2) / 8;
            let map_slice = map.as_slice();
            let map_len = map_slice.len();
            // Worker-local group-id caches (avoids locking `shared_groups` on 99.9999% of rows).
            let mut int_cache = [u8::MAX; 384];
            let mut null_cache = u8::MAX;
            let mut str_cache: [([u8; 32], u8, u8); 8] = [([0u8; 32], 0, u8::MAX); 8];
            let mut no_group_gid = u8::MAX;
            let mut kb = Vec::with_capacity(48);
            let mut count = 0u64;

            loop {
                if abort.load(std::sync::atomic::Ordering::Relaxed) {
                    return Ok(count);
                }
                let more = w
                    .rows_buffered(|p| {
                        if abort.load(std::sync::atomic::Ordering::Relaxed) {
                            return Ok(());
                        }
                        if p.first().copied() != Some(0x00) || p.len() < 1 + nbm {
                            return Err(Error::Transfer("fused my: bad row packet".into()));
                        }
                        // Col 0 NULL -> skip row (NULL join keys never match).
                        if (p[1] & 0x04) != 0 {
                            return Ok(());
                        }
                        let mut off = 1 + nbm;
                        let Some(k) = my_key_enc.read_int(p, &mut off) else {
                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        };
                        if k < rlo || k > rhi {
                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        }
                        let idx = match k.checked_sub(lo).and_then(|d| usize::try_from(d).ok()) {
                            Some(i) if i < map_len => i,
                            _ => {
                                abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                return Ok(());
                            }
                        };
                        let g: u8 = match my_gcol_enc {
                            None => {
                                if no_group_gid == u8::MAX {
                                    let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                    let id = guard.id(&[])?;
                                    if id >= 255 {
                                        abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                        return Ok(());
                                    }
                                    no_group_gid = id as u8;
                                }
                                no_group_gid
                            }
                            Some((genc, gkind)) => {
                                let is_null = (p[1] & 0x08) != 0;
                                if is_null {
                                    if null_cache == u8::MAX {
                                        kb.clear();
                                        kb.push(0);
                                        let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                        let id = guard.id(&kb)?;
                                        if id >= 255 {
                                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                            return Ok(());
                                        }
                                        null_cache = id as u8;
                                    }
                                    null_cache
                                } else {
                                    match genc {
                                        FusedMyCol::Str => {
                                            let (slen, nlen) = crate::wire::mywire::lenenc(&p[off..])?;
                                            off += nlen;
                                            let s = p.get(off..off + slen as usize).ok_or_else(|| Error::Transfer("fused my: truncated str".into()))?;
                                            if s.len() <= 32 {
                                                let slot = if s.is_empty() {
                                                    0
                                                } else {
                                                    ((s[0] as usize) ^ ((s[s.len() - 1] as usize) << 1) ^ s.len()) & 7
                                                };
                                                let entry = &mut str_cache[slot];
                                                if entry.2 != u8::MAX && entry.1 as usize == s.len() && &entry.0[..s.len()] == s {
                                                    entry.2
                                                } else {
                                                    kb.clear();
                                                    kb.push(5);
                                                    kb.extend_from_slice(&(s.len() as u32).to_le_bytes());
                                                    kb.extend_from_slice(s);
                                                    let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                                    let id = guard.id(&kb)?;
                                                    if id >= 255 {
                                                        abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                                        return Ok(());
                                                    }
                                                    entry.0[..s.len()].copy_from_slice(s);
                                                    entry.1 = s.len() as u8;
                                                    entry.2 = id as u8;
                                                    id as u8
                                                }
                                            } else {
                                                kb.clear();
                                                kb.push(5);
                                                kb.extend_from_slice(&(s.len() as u32).to_le_bytes());
                                                kb.extend_from_slice(s);
                                                let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                                let id = guard.id(&kb)?;
                                                if id >= 255 {
                                                    abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                                    return Ok(());
                                                }
                                                id as u8
                                            }
                                        }
                                        int_enc => {
                                            let Some(v) = int_enc.read_int(p, &mut off) else {
                                                abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                                return Ok(());
                                            };
                                            if gkind == ArrowKind::Bool {
                                                let bv = u8::from(v != 0);
                                                let cidx = 382 + bv as usize;
                                                let mut cg = int_cache[cidx];
                                                if cg == u8::MAX {
                                                    kb.clear();
                                                    kb.push(4);
                                                    kb.extend_from_slice(&1u32.to_le_bytes());
                                                    kb.push(bv);
                                                    let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                                    let id = guard.id(&kb)?;
                                                    if id >= 255 {
                                                        abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                                        return Ok(());
                                                    }
                                                    cg = id as u8;
                                                    int_cache[cidx] = cg;
                                                }
                                                cg
                                            } else if (-128..256).contains(&v) {
                                                let cidx = (v + 128) as usize;
                                                let mut cg = int_cache[cidx];
                                                if cg == u8::MAX {
                                                    kb.clear();
                                                    kb.push(1);
                                                    kb.extend_from_slice(&8u32.to_le_bytes());
                                                    kb.extend_from_slice(&v.to_le_bytes());
                                                    let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                                    let id = guard.id(&kb)?;
                                                    if id >= 255 {
                                                        abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                                        return Ok(());
                                                    }
                                                    cg = id as u8;
                                                    int_cache[cidx] = cg;
                                                }
                                                cg
                                            } else {
                                                kb.clear();
                                                kb.push(1);
                                                kb.extend_from_slice(&8u32.to_le_bytes());
                                                kb.extend_from_slice(&v.to_le_bytes());
                                                let mut guard = sgroups.lock().unwrap_or_else(|e| e.into_inner());
                                                let id = guard.id(&kb)?;
                                                if id >= 255 {
                                                    abort.store(true, std::sync::atomic::Ordering::Relaxed);
                                                    return Ok(());
                                                }
                                                id as u8
                                            }
                                        }
                                    }
                                }
                            }
                        };
                        // Each MySQL worker owns a strictly disjoint `[rlo..rhi]` key span,
                        // so Relaxed load + store checks uniqueness with zero LOCK XCHG overhead.
                        if map_slice[idx].load(std::sync::atomic::Ordering::Relaxed) != u8::MAX {
                            abort.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        }
                        map_slice[idx].store(g, std::sync::atomic::Ordering::Relaxed);
                        count += 1;
                        Ok(())
                    })
                    .await
                    .map_err(|e| crate::read::map_source_timeout_err(e, dl))?;
                if !more {
                    break;
                }
            }
            w.stmt_close(sid).await?;
            if dl.is_none() {
                w.return_pooled(&url);
            }
            Ok::<u64, Error>(count)
        }));
    }

    drop(my_sockets);

    // Helper to spawn one PG `ctid` `COPY BINARY` probe worker. Early workers
    // (spawned after half of MySQL workers finish and release their sockets)
    // pre-read up to 4 × 256 KiB (<= 1 MiB/worker) while waiting on `pre_rx`,
    // keeping total simultaneous socket reservations <= 8 (`OVER_RESERVED = 0`).
    let pg_encs_arc = Arc::new(pg_encs);
    let spawn_pg = |sql: String,
                    sockets: crate::rcvbuf::Sockets,
                    pre_rx: Option<tokio::sync::watch::Receiver<u8>>| {
        let url = pg_clean_url.clone();
        let snap = pg_snap.clone();
        let map = Arc::clone(&map);
        let specs = Arc::clone(&agg_specs);
        let encs = Arc::clone(&pg_encs_arc);
        let pg_ncols = encs.len();
        let key_enc = encs[0];
        tokio::spawn(async move {
            let (mut ws, mut from_pool) = crate::wire::walsender::Walsender::connect_read_pooled(&url).await?;
            let mut _rcv = if ws.raw_fd() >= 0 {
                crate::rcvbuf::apply(ws.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url))
            } else {
                crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::Pg)
            };
            let start_res = fused_pg_copy_start(&mut ws, snap.as_deref(), dl, &sql).await;
            let timed_out = dl.is_some_and(|d| d <= std::time::Instant::now());
            if start_res.is_err() && from_pool && !timed_out {
                from_pool = false;
                let mut fresh = crate::wire::walsender::Walsender::connect_read(&url).await?;
                let _ = fresh.simple_query("SET jit = off").await;
                _rcv = if fresh.raw_fd() >= 0 {
                    crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url))
                } else {
                    crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::Pg)
                };
                ws = fresh;
                fused_pg_copy_start(&mut ws, snap.as_deref(), dl, &sql).await?;
            } else {
                start_res?;
            }
            let _ = from_pool;

            let na = specs.len();
            let mut local_accs: Vec<Acc> = Vec::new();
            let mut local_hit: Vec<bool> = Vec::new();
            let mut carry: Vec<u8> = Vec::new();
            let mut header_done = false;
            let mut eof_trailer = false;
            let (mut probed, mut matched) = (0u64, 0u64);
            let map_slice = map.as_slice();
            let map_len = map_slice.len();
            let mut field_spans = [(0usize, 0usize); 16];
            let mut field_null = [false; 16];

            let mut pre_chunks: Vec<Vec<u8>> = Vec::new();
            let mut pre_eof = false;
            if let Some(mut rx) = pre_rx {
                // Pre-drain up to 4 × 256 KiB (1 MiB) while MySQL finishes its tail.
                while pre_chunks.len() < 4 && *rx.borrow() == 0 {
                    let mut buf = Vec::with_capacity(264 << 10);
                    if !ws
                        .copy_out_next(&mut buf, 256 << 10)
                        .await
                        .map_err(|e| crate::read::map_source_timeout_err(e, dl))?
                    {
                        pre_eof = true;
                        break;
                    }
                    pre_chunks.push(buf);
                }
                while *rx.borrow_and_update() == 0 {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
                if *rx.borrow() != 1 {
                    return Ok::<Option<(Vec<Acc>, Vec<bool>, u64, u64)>, Error>(None);
                }
            }

            let mut process_piece = |piece: &[u8], eof_trailer: &mut bool| -> Result<()> {
                let use_carry = !carry.is_empty();
                if use_carry {
                    carry.extend_from_slice(piece);
                }
                let buf: &[u8] = if use_carry { &carry } else { piece };
                let buf_len = buf.len();
                let mut pos = 0usize;
                let mut need_more = false;
                if !header_done {
                    if buf_len < 19 {
                        need_more = true;
                    } else {
                        if &buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                            return Err(Error::Transfer("fused pg copy: bad PGCOPY header".into()));
                        }
                        let ext_len = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
                        if buf_len < 19 + ext_len {
                            need_more = true;
                        } else {
                            pos = 19 + ext_len;
                            header_done = true;
                        }
                    }
                }
                while !need_more && pos + 2 <= buf_len {
                    let row_start = pos;
                    let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
                    if nf == -1 {
                        *eof_trailer = true;
                        pos += 2;
                        break;
                    }
                    if nf as usize != pg_ncols {
                        return Err(Error::Transfer(format!("fused pg copy: expected {pg_ncols} cols, got {nf}")));
                    }
                    let mut p2 = pos + 2;
                    let mut complete = true;
                    // Read field 0 (join key) first.
                    if p2 + 4 > buf.len() {
                        complete = false;
                    } else {
                        let l0 = i32::from_be_bytes([buf[p2], buf[p2 + 1], buf[p2 + 2], buf[p2 + 3]]);
                        p2 += 4;
                        let key_opt = if l0 < 0 {
                            None
                        } else {
                            let ul0 = l0 as usize;
                            if p2 + ul0 > buf.len() {
                                complete = false;
                                None
                            } else {
                                let k = key_enc.decode_key(&buf[p2..p2 + ul0]);
                                p2 += ul0;
                                k
                            }
                        };
                        if complete {
                            let g_opt = key_opt.and_then(|k| {
                                let idx = usize::try_from(k.checked_sub(lo)?).ok()?;
                                if idx < map_len {
                                    let g = map_slice[idx].load(std::sync::atomic::Ordering::Relaxed);
                                    (g != u8::MAX).then_some(g as usize)
                                } else {
                                    None
                                }
                            });
                            // Advance over remaining fields; record offsets only on hit.
                            let mut cidx = 1usize;
                            while cidx < pg_ncols {
                                if p2 + 4 > buf.len() {
                                    complete = false;
                                    break;
                                }
                                let fl = i32::from_be_bytes([buf[p2], buf[p2 + 1], buf[p2 + 2], buf[p2 + 3]]);
                                p2 += 4;
                                if fl < 0 {
                                    field_null[cidx] = true;
                                } else {
                                    let ufl = fl as usize;
                                    if p2 + ufl > buf.len() {
                                        complete = false;
                                        break;
                                    }
                                    field_null[cidx] = false;
                                    field_spans[cidx] = (p2, p2 + ufl);
                                    p2 += ufl;
                                }
                                cidx += 1;
                            }
                            if complete {
                                pos = p2;
                                probed += 1;
                                if let Some(gi) = g_opt {
                                    matched += 1;
                                    if local_hit.len() <= gi {
                                        local_hit.resize(gi + 1, false);
                                        local_accs.resize((gi + 1) * na, Acc::None);
                                    }
                                    local_hit[gi] = true;
                                    let base = gi * na;
                                    for (ai, sp) in specs.iter().enumerate() {
                                        let slot = &mut local_accs[base + ai];
                                        if sp.f == AggFn::CountStar {
                                            match slot {
                                                Acc::N(n) => *n += 1,
                                                _ => *slot = Acc::N(1),
                                            }
                                            continue;
                                        }
                                        let ci = sp.pg_col_idx.expect("agg col");
                                        if ci == 0 {
                                            let v = key_opt.map(Num::Int).unwrap_or(Num::Null);
                                            fold(slot, sp.f, sp.ty, v)?;
                                        } else if field_null[ci] {
                                            fold(slot, sp.f, sp.ty, Num::Null)?;
                                        } else {
                                            let (s0, s1) = field_spans[ci];
                                            let sl = &buf[s0..s1];
                                            let enc = sp.pg_col_enc.expect("enc");
                                            if sp.f == AggFn::Sum {
                                                match enc {
                                                    FusedPgCol::I64 if sl.len() == 8 => {
                                                        let x = i64::from_be_bytes(sl.try_into().unwrap());
                                                        match slot {
                                                            Acc::I(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                                                            Acc::None => *slot = Acc::I(x),
                                                            _ => fold(slot, sp.f, sp.ty, Num::Int(x))?,
                                                        }
                                                        continue;
                                                    }
                                                    FusedPgCol::I32 if sl.len() == 4 => {
                                                        let x = i64::from(i32::from_be_bytes([sl[0], sl[1], sl[2], sl[3]]));
                                                        match slot {
                                                            Acc::I(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 64-bit integers"))?,
                                                            Acc::None => *slot = Acc::I(x),
                                                            _ => fold(slot, sp.f, sp.ty, Num::Int(x))?,
                                                        }
                                                        continue;
                                                    }
                                                    FusedPgCol::Dec(sc) => {
                                                        let x = decode_pg_numeric_i128_fast(sl, sc)?;
                                                        match slot {
                                                            Acc::D(s) => *s = s.checked_add(x).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?,
                                                            Acc::None => *slot = Acc::D(x),
                                                            _ => fold(slot, sp.f, sp.ty, Num::Dec(x))?,
                                                        }
                                                        continue;
                                                    }
                                                    _ => {}
                                                }
                                            }
                                            let v = enc.decode_num(sl)?;
                                            fold(slot, sp.f, sp.ty, v)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if !complete {
                        pos = row_start;
                        break;
                    }
                }
                if pos < buf_len {
                    let rem = buf_len - pos;
                    if !use_carry {
                        carry.extend_from_slice(&piece[pos..]);
                    } else {
                        carry.copy_within(pos.., 0);
                        carry.truncate(rem);
                    }
                } else {
                    carry.clear();
                }
                Ok(())
            };

            for chunk in &pre_chunks {
                process_piece(chunk, &mut eof_trailer)?;
                if eof_trailer {
                    break;
                }
            }
            drop(pre_chunks);
            if pre_eof {
                eof_trailer = true;
            }
            let mut piece: Vec<u8> = Vec::with_capacity(264 << 10);
            while !eof_trailer
                && ws
                    .copy_out_next(&mut piece, 256 << 10)
                    .await
                    .map_err(|e| crate::read::map_source_timeout_err(e, dl))?
            {
                process_piece(&piece, &mut eof_trailer)?;
            }
            if snap.is_some() || dl.is_some() {
                ws.simple_query("COMMIT").await?;
            }
            ws.return_read_pooled(&url);
            Ok::<Option<(Vec<Acc>, Vec<bool>, u64, u64)>, Error>(Some((local_accs, local_hit, probed, matched)))
        })
    };

    let (build_tx, build_rx) = tokio::sync::watch::channel(0u8);
    let mut pg_handles = Vec::with_capacity(pg_sqls.len());
    let mut built_keys = 0u64;
    let mut build_err: Option<Error> = None;
    let mut done_my = 0usize;
    let mut spawned_early = false;
    {
        use futures::StreamExt;
        while let Some(res) = my_handles.next().await {
            done_my += 1;
            match res {
                Ok(Ok(n)) => built_keys += n,
                Ok(Err(e)) => {
                    if build_err.is_none() {
                        build_err = Some(e);
                    }
                }
                Err(e) => {
                    if build_err.is_none() {
                        build_err = Some(Error::Transfer(format!("fused build task panicked: {e}")));
                    }
                }
            }
            if !spawned_early
                && n_my_tasks >= 4
                && pg_sqls.len() >= 4
                && done_my == n_my_tasks / 2
                && built_keys > semi::SPARSE_IN_MAX_KEYS as u64
                && build_err.is_none()
                && !fallback_flag.load(std::sync::atomic::Ordering::Relaxed)
            {
                spawned_early = true;
                let early_n = pg_sqls.len() / 2;
                let early_sockets = crate::rcvbuf::Sockets::plan(early_n);
                for sql in pg_sqls.drain(..early_n) {
                    pg_handles.push(spawn_pg(sql, early_sockets.clone(), Some(build_rx.clone())));
                }
            }
        }
    }
    if let Some(e) = build_err {
        let _ = build_tx.send(2);
        for h in pg_handles {
            let _ = h.await;
        }
        return Err(e);
    }
    if fallback_flag.load(std::sync::atomic::Ordering::Acquire) {
        let _ = build_tx.send(2);
        for h in pg_handles {
            let _ = h.await;
        }
        return Ok(false);
    }
    if built_keys == 0 && !spawned_early {
        let built_groups = {
            let mut g = shared_groups.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *g)
        };
        let ng = built_groups.keys.len();
        accs.resize(ng * p.aggs.len(), Acc::None);
        hit.resize(ng, false);
        *groups = built_groups;
        return Ok(true);
    }
    if !spawned_early && built_keys <= semi::SPARSE_IN_MAX_KEYS as u64 {
        let mut mks = Vec::with_capacity(built_keys as usize);
        for (idx, cell) in map.iter().enumerate() {
            if cell.load(std::sync::atomic::Ordering::Relaxed) != u8::MAX {
                mks.push(lo + idx as i64);
            }
        }
        if let Some(in_sql) = semi::format_sparse_in(Dialect::Pg, &pkey_name, mks) {
            let suffix = ") TO STDOUT (FORMAT binary)";
            let repl = format!(" AND ({in_sql}){suffix}");
            for sql in &mut pg_sqls {
                if sql.ends_with(suffix) {
                    sql.truncate(sql.len() - suffix.len());
                    sql.push_str(&repl);
                }
            }
        }
    }
    // Release-publish all Relaxed stores to `map` before waking early PG workers and spawning the rest.
    std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
    let _ = build_tx.send(1);
    if !pg_sqls.is_empty() {
        let rest_sockets = crate::rcvbuf::Sockets::plan(pg_sqls.len());
        for sql in pg_sqls {
            pg_handles.push(spawn_pg(sql, rest_sockets.clone(), None));
        }
    }

    let mut total_probed = 0u64;
    let mut total_matched = 0u64;
    let na = p.aggs.len();
    let built_groups = {
        let mut g = shared_groups.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *g)
    };
    let ng = built_groups.keys.len();
    accs.resize(ng * na, Acc::None);
    hit.resize(ng, false);

    for h in pg_handles {
        let res = h
            .await
            .map_err(|e| Error::Transfer(format!("fused probe task panicked: {e}")))??;
        if let Some((l_accs, l_hit, pr, ma)) = res {
            total_probed += pr;
            total_matched += ma;
            for g in 0..l_hit.len().min(ng) {
                if l_hit[g] {
                    hit[g] = true;
                    for (ai, ag) in p.aggs.iter().enumerate() {
                        merge_acc(&mut accs[g * na + ai], l_accs[g * na + ai].clone(), ag)?;
                    }
                }
            }
        }
    }
    *groups = built_groups;
    if dbg() {
        eprintln!(
            "[sql] fused join {} ({built_keys} keys, {ng} groups) x {} ({total_probed} rows, {total_matched} matched) in {:.2}s cpu={:.2}s",
            bside.name,
            pside.name,
            c.t0.elapsed().as_secs_f64(),
            cpu_s()
        );
    }
    Ok(true)
}

#[cfg_attr(feature = "hotpath", hotpath::measure)]
#[allow(clippy::too_many_arguments)]
async fn join_pass(
    c: &PassCtx<'_>,
    range: &mut (i64, i64),
    pending: &mut Option<PendingKr<'_>>,
    groups: &mut Groups,
    cgroups: &mut Groups,
    kb: &mut Vec<u8>,
    accs: &mut Vec<Acc>,
    hit: &mut Vec<bool>,
) -> Result<bool> {
    let p = c.p;
    let na = p.aggs.len();
    let (mut lo, mut hi) = *range;
    let between_of = |s: usize, a: i64, b: i64| {
        if p.sides[s].dialect == Dialect::Other || (a, b) == (i64::MIN, i64::MAX) {
            return None;
        }
        let i = c.k.iter().position(|x| x.0 == s).expect("both sides keyed");
        Some(format!("{} BETWEEN {a} AND {b}", c.names[i]))
    };
    let bs = p.group_side;
    let bkey = c.k.iter().find(|x| x.0 == bs).expect("both sides keyed").1;
    let btys = side_tys(&p.sides[bs]);
    let mut pairs: Vec<(i64, u32)> = Vec::new();
    // The highest key built: how far into its range a build that outgrows
    // the budget got (the spans read in key order, so about that far).
    let mut maxk = i64::MIN;
    let mut full = Vec::new();
    // An earlier part's build of the same statement (`BUILD_CACHE`): its map
    // and groups, over the range it narrowed to. Another signature's entry
    // goes before this build holds its own memory beside it. Only a build
    // that starts with no groups (a run's first pass): a later pass's group
    // ids carry on from the passes before it.
    let bsig = BUILD_CACHE.try_with(|_| ()).ok().filter(|_| groups.keys.len() == 0).and_then(|_| build_sig(p, &c.k, c.names, lo, hi));
    let cached: Option<std::rc::Rc<BuildMap>> = bsig.as_ref().and_then(|sg| {
        BUILD_CACHE
            .with(|x| {
                let mut x = x.borrow_mut();
                match x.1.as_ref() {
                    Some(e) if e.sig == *sg => Some((std::rc::Rc::clone(&e.map), e.groups.clone(), e.lo, e.hi)),
                    _ => {
                        x.1 = None;
                        None
                    }
                }
            })
            .map(|(m, g, a, b)| {
                *groups = g;
                (lo, hi) = (a, b);
                m
            })
    });
    let preserve_build = preserve_build_active();
    if !preserve_build && cached.is_none() && pending.is_none() && try_fused_join(c, lo, hi, groups, accs, hit).await? {
        *range = (lo, hi);
        return Ok(true);
    }
    // Unique keys under 255 groups over a known range (the common shape: a
    // primary key grouped by a low-cardinality column) fill the direct array
    // as they stream, with no (key, group) pair staged: the build holds the
    // array alone, so a range twice as wide fits one pass. The first repeated
    // key, the 255th group, or a key outside the range turns the array back
    // into pairs and the general path carries on. Over a range still
    // narrowing (`pending`) the array grows chunk by chunk from `base`.
    enum DirectBuild {
        D16(Vec<u16>),
        D8(Vec<u8>),
        D4(usize, Vec<u8>),
    }
    impl DirectBuild {
        fn byte_len(&self) -> u64 {
            match self {
                DirectBuild::D16(a) => (a.len() as u64).saturating_mul(2),
                DirectBuild::D8(a) | DirectBuild::D4(_, a) => a.len() as u64,
            }
        }
        fn byte_cap(&self) -> u64 {
            match self {
                DirectBuild::D16(a) => (a.capacity() as u64).saturating_mul(2),
                DirectBuild::D8(a) | DirectBuild::D4(_, a) => a.capacity() as u64,
            }
        }
        fn unpack_pairs(&self, base: i64, out: &mut Vec<(i64, u32)>) {
            match self {
                DirectBuild::D16(a) => {
                    out.extend(a.iter().enumerate().filter(|x| *x.1 != u16::MAX).map(|(i, &x)| (base + i as i64, u32::from(x))));
                }
                DirectBuild::D8(a) => {
                    out.extend(a.iter().enumerate().filter(|x| *x.1 != u8::MAX).map(|(i, &x)| (base + i as i64, u32::from(x))));
                }
                DirectBuild::D4(nkeys, a) => {
                    let full_bytes = *nkeys >> 1;
                    for (bi, &b) in a[..full_bytes].iter().enumerate() {
                        if b != 0xFF {
                            let i0 = (bi << 1) as i64;
                            let lo_n = b & 0x0F;
                            if lo_n != 0x0F {
                                out.push((base + i0, u32::from(lo_n)));
                            }
                            let hi_n = b >> 4;
                            if hi_n != 0x0F {
                                out.push((base + i0 + 1, u32::from(hi_n)));
                            }
                        }
                    }
                    if (*nkeys & 1) != 0 {
                        let lo_n = a[full_bytes] & 0x0F;
                        if lo_n != 0x0F {
                            out.push((base + (full_bytes << 1) as i64, u32::from(lo_n)));
                        }
                    }
                }
            }
        }
        fn try_widen_and_insert(&mut self, idx: usize, g: u32, budget: u64) -> bool {
            match self {
                DirectBuild::D4(nkeys, a) => {
                    if idx >= *nkeys {
                        return false;
                    }
                    let sh = (idx & 1) << 2;
                    if ((a[idx >> 1] >> sh) & 0x0F) != 0x0F {
                        return false; // duplicate key -> must fall back to pairs!
                    }
                    let n = *nkeys;
                    if g < 255 && (n as u64) <= budget {
                        let mut v = vec![u8::MAX; n];
                        let full_bytes = n >> 1;
                        for (bi, &b) in a[..full_bytes].iter().enumerate() {
                            if b != 0xFF {
                                let lo_n = b & 0x0F;
                                if lo_n != 0x0F {
                                    v[bi << 1] = lo_n;
                                }
                                let hi_n = b >> 4;
                                if hi_n != 0x0F {
                                    v[(bi << 1) + 1] = hi_n;
                                }
                            }
                        }
                        if (n & 1) != 0 && (a[full_bytes] & 0x0F) != 0x0F {
                            v[full_bytes << 1] = a[full_bytes] & 0x0F;
                        }
                        v[idx] = g as u8;
                        *self = DirectBuild::D8(v);
                        return true;
                    }
                    if g < 65535 && (n as u64).saturating_mul(2) <= budget {
                        let mut v = vec![u16::MAX; n];
                        let full_bytes = n >> 1;
                        for (bi, &b) in a[..full_bytes].iter().enumerate() {
                            if b != 0xFF {
                                let lo_n = b & 0x0F;
                                if lo_n != 0x0F {
                                    v[bi << 1] = u16::from(lo_n);
                                }
                                let hi_n = b >> 4;
                                if hi_n != 0x0F {
                                    v[(bi << 1) + 1] = u16::from(hi_n);
                                }
                            }
                        }
                        if (n & 1) != 0 && (a[full_bytes] & 0x0F) != 0x0F {
                            v[full_bytes << 1] = u16::from(a[full_bytes] & 0x0F);
                        }
                        v[idx] = g as u16;
                        *self = DirectBuild::D16(v);
                        return true;
                    }
                    false
                }
                DirectBuild::D8(a) => {
                    if idx >= a.len() || a[idx] != u8::MAX {
                        return false; // out of bounds or duplicate key!
                    }
                    let n = a.len();
                    if g < 65535 && (n as u64).saturating_mul(2) <= budget {
                        let mut v: Vec<u16> = a.iter().map(|&x| if x == u8::MAX { u16::MAX } else { u16::from(x) }).collect();
                        v[idx] = g as u16;
                        *self = DirectBuild::D16(v);
                        return true;
                    }
                    false
                }
                DirectBuild::D16(_) => false,
            }
        }
    }
    let base = lo;
    let span = u64::try_from(hi as i128 - lo as i128 + 1).unwrap_or(u64::MAX);
    let finite = (lo, hi) != (i64::MIN, i64::MAX);
    let low_mem_direct = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let d16_byte_cap = if low_mem_direct {
        c.budget.min(c.dmax)
    } else {
        c.budget.min(c.dmax.saturating_mul(5) / 4)
    };
    let alloc_u8_filled = |n: usize| -> Vec<u8> {
        let mut v = std::mem::take(&mut *c.direct_slab.borrow_mut());
        v.clear();
        if v.capacity() < n {
            v.reserve_exact(n);
        }
        v.resize(n, 0xFFu8);
        v
    };
    let mut direct: Option<DirectBuild> = if cached.is_some() {
        None
    } else if pending.is_some() {
        finite.then(|| DirectBuild::D8(Vec::new()))
    } else if finite && groups.keys.len() < 15 && span <= c.dmax.saturating_mul(2) && span.div_ceil(2) <= c.budget {
        Some(DirectBuild::D4(span as usize, alloc_u8_filled((span as usize).div_ceil(2))))
    } else if finite && groups.keys.len() >= 255 && groups.keys.len() < 65535 && span.saturating_mul(2) <= d16_byte_cap {
        Some(DirectBuild::D16(vec![u16::MAX; span as usize]))
    } else if finite && groups.keys.len() < 255 && span <= c.dmax && span <= c.budget {
        Some(DirectBuild::D8(alloc_u8_filled(span as usize)))
    } else if finite && groups.keys.len() < 65535 && span.saturating_mul(2) <= d16_byte_cap {
        Some(DirectBuild::D16(vec![u16::MAX; span as usize]))
    } else {
        None
    };
    // The probe side, for the early probe (`Early`) while the build reads.
    let ps = p.agg_side;
    let pkey = c.k.iter().find(|x| x.0 == ps).expect("both sides keyed").1;
    let ptys = side_tys(&p.sides[ps]);
    let pcol = c.names[c.k.iter().position(|x| x.0 == ps).expect("both sides keyed")].clone();
    let mut early: Option<Early> = None;
    let direct_look = |d: &DirectBuild, k: i64| -> Look<'static> {
        let i = k as i128 - base as i128;
        if i < 0 {
            return Look::Miss;
        }
        let idx = i as usize;
        match d {
            DirectBuild::D16(a) => {
                if idx < a.len() && a[idx] != u16::MAX {
                    Look::One(u32::from(a[idx]))
                } else {
                    Look::Miss
                }
            }
            DirectBuild::D8(a) => {
                if idx < a.len() && a[idx] != u8::MAX {
                    Look::One(u32::from(a[idx]))
                } else {
                    Look::Miss
                }
            }
            DirectBuild::D4(nkeys, a) => {
                if idx < *nkeys {
                    let g = (a[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                    if g != 0x0F {
                        return Look::One(u32::from(g));
                    }
                }
                Look::Miss
            }
        }
    };
    let chunk = overlap_chunk();
    let mut cur = lo;
    // The direct array's filled slots: its conversion to pairs would hold a
    // pair each beside it.
    let mut filled: u64 = 0;
    // The probe read started beside the build's last statement (`Pre`).
    let mut pre: Option<Pre> = None;
    // L1 single-column GROUP BY id cache for the build loop: `groups.id` is
    // deterministic and append-only for the lifetime of this pass, so small
    // integers (-128..256), NULL, and short Utf8/Bin strings avoid millions of
    // `encode_group` + `HashMap` lookups.
    let fast_gcol: Option<usize> = if p.sides[bs].flags.is_empty() {
        if p.star.is_none() && p.groups.len() == 1 {
            Some(p.groups[0])
        } else if let Some(st) = &p.star {
            (st.bkids.is_empty() && st.local_b.is_empty() && st.bfields.len() == 1 && st.keep == [true])
                .then(|| st.bfields[0])
        } else {
            None
        }
    } else {
        None
    };
    let mut g_int_cache = [u32::MAX; 384];
    let mut g_null_cache = u32::MAX;
    let mut g_str_cache: [([u8; 32], u8, u32); 32] = [([0u8; 32], 0, u32::MAX); 32];
    while cached.is_none() {
        // The probe side's range, the moment it is there (or now, when the
        // array would otherwise outgrow its cap before knowing its end).
        if let Some(f) = pending.as_mut() {
            let need = cur.saturating_add(chunk) as i128 - base as i128;
            // The array grows only as far as its conversion to pairs would
            // still fit beside it (W1 §11.1: with the array's cap a quarter
            // of the limit, a late range's conversion outgrew 512 MB and 1 GB
            // cages 0.67.2 answered in); past that it waits for the range.
            let must = direct.is_some() && (need as u64 > c.dmax.min(c.budget) || need as u64 + PAIR_BYTES * filled > c.budget);
            let got = if must {
                Some(f.as_mut().await?)
            } else {
                match futures::poll!(f.as_mut()) {
                    std::task::Poll::Ready(r) => Some(r?),
                    std::task::Poll::Pending => None,
                }
            };
            if let Some((kr, parts)) = got {
                *c.parts.lock().unwrap_or_else(|e| e.into_inner()) = Some(parts.clone());
                *pending = None;
                if p.sides[ps].dialect == Dialect::Pg
                    && p.star.is_none()
                    && p.sides[p.group_side].flags.is_empty()
                    && parts.iter().filter(|x| x.keys.is_some()).count() > 1
                    && opt_in("APITAP_SQL_KEY_FILTER")
                {
                    early = Some(Early::new(parts));
                }
                match intersect(Kr::Known(lo, hi), kr) {
                    Kr::Known(a, b) => {
                        lo = lo.max(a);
                        hi = b;
                    }
                    _ => {
                        *range = (1, 0);
                        return Ok(true);
                    }
                }
                if dbg() {
                    eprintln!("[sql] probe range known at {:.1}s cpu={:.2}s: build narrowed to [{lo}..{hi}]", c.t0.elapsed().as_secs_f64(), cpu_s());
                }
                cur = cur.max(lo);
                // Keys below `cur` are built already: their parts scan now.
                if let (Some(e), Some(DirectBuild::D8(a))) = (early.as_mut(), direct.as_ref()) {
                    e.start(&p.sides[ps], &pcol, lo, hi, cur - 1, &|x, y| bits_direct(a, base, x, y)).await?;
                }
            }
        }
        if cur > hi {
            break;
        }
        // Once the probe side's range is known the rest is one statement:
        // splitting it at the parts' ends was measured slower (12.1-12.8 s
        // against 11.8-12.0 s at 10 GB), the extra statements costing more
        // than the earlier part starts saved.
        let chunk_hi = if pending.is_some() { cur.saturating_add(chunk - 1).min(hi) } else { hi };
        if let Some(d) = &mut direct {
            let need = u64::try_from(chunk_hi as i128 - base as i128 + 1).unwrap_or(u64::MAX);
            let (need_bytes, max_bytes) = match d {
                DirectBuild::D16(_) => (need.saturating_mul(2), d16_byte_cap),
                DirectBuild::D8(_) => (need, c.dmax.min(c.budget)),
                DirectBuild::D4(_, _) => (need.div_ceil(2), c.dmax.min(c.budget)),
            };
            if need_bytes > max_bytes || need_bytes > c.budget {
                let gb = if p.key_groups { 0 } else { groups_bytes(groups, groups.keys.len() * na, groups.keys.len()) };
                let conv = d.byte_len() + PAIR_BYTES * filled + gb;
                if conv > c.budget && cur > lo && early.is_none() {
                    if dbg() {
                        eprintln!(
                            "[sql] the build's array to pairs would hold {} B ({filled} keys) past the build budget ({} B): this pass ends at {}",
                            conv,
                            c.budget,
                            cur - 1
                        );
                    }
                    c.tail.set(Some((cur, hi)));
                    hi = cur - 1;
                    break;
                }
                if conv > c.budget {
                    *range = (lo, hi);
                    if maxk != i64::MIN {
                        let f = (maxk as f64 - lo as f64 + 1.0) / (hi as f64 - lo as f64 + 1.0);
                        c.over.set(conv as f64 / f.clamp(0.01, 1.0));
                    }
                    return Ok(false);
                }
                pairs.reserve_exact(filled as usize);
                d.unpack_pairs(base, &mut pairs);
                direct = None;
            } else {
                match d {
                    DirectBuild::D16(a) if (a.len() as u64) < need => a.resize(need as usize, u16::MAX),
                    DirectBuild::D8(a) if (a.len() as u64) < need => a.resize(need as usize, u8::MAX),
                    DirectBuild::D4(nkeys, a) if (*nkeys as u64) < need => {
                        *nkeys = need as usize;
                        a.resize(need_bytes as usize, 0xFF);
                    }
                    _ => {}
                }
            }
        }
        // The planner's own pipe count: one pipe per chunk was measured
        // 15.5-17.3 s against 8.6-9.5 s at 10 GB (the decode waits on the
        // server's sending instead of overlapping it).
        // No more pipes than the CPU decodes (twice the cores, at least 2):
        // a star plan's dimension maps share the memory with them.
        let dims_bytes: u64 = c.dims.iter().map(|d| d.bytes()).sum();
        let bcol_name = c.names[c.k.iter().position(|x| x.0 == bs).expect("both sides keyed")].clone();
        // Native 1-pass LEFT JOIN: omit SQL BETWEEN on the single unsplit build
        // pass so NULL join keys on the preserved side are retained as their
        // own unmatched group (`e2e_sql_shapes::left_join_null_key`), and include
        // `OR key IS NULL` on the first split pass if a LEFT JOIN splits.
        let (mut b_extra, allow_bhint) = if preserve_build && c.first_unsplit && cur == lo && chunk_hi == hi {
            (None, false)
        } else if preserve_build && c.scan_null_key && cur == lo {
            match between_of(bs, cur, chunk_hi) {
                Some(bw) => (Some(format!("({bw} OR {bcol_name} IS NULL)")), false),
                None => (None, false),
            }
        } else {
            (between_of(bs, cur, chunk_hi), true)
        };
        let bhint = (allow_bhint
            && ((p.sides[bs].dialect == Dialect::My && b_extra.is_some())
                || crate::ice_read::is_iceberg_url(&p.sides[bs].url))
            && (cur, chunk_hi) != (i64::MIN, i64::MAX))
            .then(|| (bcol_name, cur, chunk_hi));
        let mut b_gates = Vec::new();
        let mut b_sparse = Vec::new();
        if !preserve_build {
            if let Some(st) = &p.star {
                let of: Vec<(usize, &star::DimMap)> = st
                    .bkids
                    .iter()
                    .filter(|&&k| st.dims[k].key2.is_none())
                    .map(|&k| (st.dims[k].fk, &c.dims[k]))
                    .collect();
                b_gates.extend(dim_gates(&p.sides[bs], &of));
                b_sparse.extend(dim_sparse_in_clauses(&p.sides[bs], &of));
            }
            b_gates.extend(semi::narrowing_gates(&p.sides[bs]));
            b_sparse.extend(semi::sparse_in_clauses(&p.sides[bs]));
        }
        if !b_sparse.is_empty() {
            let joined = b_sparse.join(" AND ");
            b_extra = Some(match b_extra {
                Some(ex) => format!("({ex}) AND ({joined})"),
                None => joined,
            });
            if dbg() {
                eprintln!("[sql] sparse in on build {}: {} clause(s)", p.sides[bs].name, b_sparse.len());
            }
        }
        let mut bpipes = if p.star.is_some() {
            crate::pipeline::cpu_limit_cores().map(|cores| {
                let base = ((cores.ceil() as usize) * 2).max(2);
                if dims_bytes <= (32 << 20) {
                    if !b_gates.is_empty() && gate_density(&b_gates) <= 0.25 {
                        base.max(6)
                    } else {
                        base.max(4)
                    }
                } else {
                    base
                }
            })
        } else {
            None
        };
        let early_presplit_est: Option<f64> = if c.first_unsplit
            && direct.is_none()
            && !preserve_build
            && p.sides[bs].local.is_empty()
            && p.sides[bs].semis.is_empty()
            && b_gates.is_empty()
            && crate::ice_read::is_iceberg_url(&p.sides[bs].url)
        {
            crate::ice_read::row_estimate(&p.sides[bs].url, &p.sides[bs].table)
                .await
                .filter(|&est| (est * (PAIR_BYTES as f64)) > (c.budget as f64) * 1.25)
        } else {
            None
        };
        if early_presplit_est.is_some() || (!b_sparse.is_empty() && p.sides[bs].dialect == Dialect::My) {
            bpipes = Some(1);
        }
        // Instant Pass-0 dictionary-only group peek (B6/B7/B8 `orders_100m`):
        // seeds `groups` from File 0 RG 0's tiny dictionary chunk (~16 KiB) without
        // opening a full multi-RG reader or materializing 65K UTF-8 rows before presplitting!
        if let (Some(est), Some(gc)) = (early_presplit_est, fast_gcol) {
            if crate::ice_read::is_iceberg_url(&p.sides[bs].url)
                && !preserve_build
                && b_gates.is_empty()
                && p.sides[bs].local.is_empty()
                && p.sides[bs].semis.is_empty()
                && p.sides[bs].virt.is_empty()
                && p.sides[bs].lookups.is_empty()
                && bkey < p.sides[bs].read.len()
                && gc < p.sides[bs].read.len()
            {
                let kcol_n = p.sides[bs].schema[p.sides[bs].read[bkey]].name.clone();
                let gcol_n = p.sides[bs].schema[p.sides[bs].read[gc]].name.clone();
                let mut f_kb = Vec::with_capacity(64);
                let ok_peek = crate::ice_read::try_peek_dict_groups_from_iceberg(
                    &p.sides[bs].url,
                    &p.sides[bs].table,
                    &kcol_n,
                    &gcol_n,
                    lo,
                    hi,
                    |entry| {
                        f_kb.clear();
                        match entry {
                            crate::ice_read::BuildDictEntry::Utf8(bytes) => {
                                f_kb.push(5);
                                f_kb.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                                f_kb.extend_from_slice(bytes);
                            }
                            crate::ice_read::BuildDictEntry::I64(v) => {
                                f_kb.push(1);
                                f_kb.extend_from_slice(&8u32.to_le_bytes());
                                f_kb.extend_from_slice(&v.to_le_bytes());
                            }
                            crate::ice_read::BuildDictEntry::I32(v) => {
                                f_kb.push(1);
                                f_kb.extend_from_slice(&8u32.to_le_bytes());
                                f_kb.extend_from_slice(&i64::from(v).to_le_bytes());
                            }
                        }
                        let _ = groups.id(&f_kb)?;
                        Ok(())
                    },
                )
                .await?;
                if ok_peek && !groups.keys.is_empty() {
                    *range = (lo, hi);
                    c.over.set((est * 32.0).max((c.budget as f64) * 2.0));
                    return Ok(false);
                }
            }
        }
        let build_reserve = dims_bytes + direct.as_ref().map_or(0, |d| d.byte_cap());
        // Fast dictionary-fused 2-column Iceberg direct build (B6/B7/B8 `orders_100m`):
        // maps each RG's small Parquet dictionary ONCE instead of copying 100M UTF-8 strings.
        let mut fast_ice_built = false;
        if let (Some(gc), Some(ref mut d)) = (fast_gcol, direct.as_mut()) {
            if crate::ice_read::is_iceberg_url(&p.sides[bs].url)
                && early_presplit_est.is_none()
                && !preserve_build
                && b_gates.is_empty()
                && p.sides[bs].local.is_empty()
                && p.sides[bs].semis.is_empty()
                && p.sides[bs].virt.is_empty()
                && p.sides[bs].lookups.is_empty()
                && pre.is_none()
                && pending.is_none()
                && early.is_none()
                && cur == lo
                && chunk_hi == hi
                && bkey < p.sides[bs].read.len()
                && gc < p.sides[bs].read.len()
            {
                let kcol_n = p.sides[bs].schema[p.sides[bs].read[bkey]].name.clone();
                let gcol_n = p.sides[bs].schema[p.sides[bs].read[gc]].name.clone();
                let mut f_filled = filled;
                let mut f_maxk = maxk;
                let budget_lim = c.budget;
                let mut f_kb = Vec::with_capacity(64);
                let ok_fast = crate::ice_read::try_build_direct_from_iceberg(
                    &p.sides[bs].url,
                    &p.sides[bs].table,
                    &kcol_n,
                    &gcol_n,
                    lo,
                    hi,
                    build_reserve,
                    |entry| {
                        f_kb.clear();
                        match entry {
                            crate::ice_read::BuildDictEntry::Utf8(bytes) => {
                                f_kb.push(5);
                                f_kb.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                                f_kb.extend_from_slice(bytes);
                            }
                            crate::ice_read::BuildDictEntry::I64(v) => {
                                f_kb.push(1);
                                f_kb.extend_from_slice(&8u32.to_le_bytes());
                                f_kb.extend_from_slice(&v.to_le_bytes());
                            }
                            crate::ice_read::BuildDictEntry::I32(v) => {
                                f_kb.push(1);
                                f_kb.extend_from_slice(&8u32.to_le_bytes());
                                f_kb.extend_from_slice(&i64::from(v).to_le_bytes());
                            }
                        }
                        groups.id(&f_kb)
                    },
                    |keys, ids, dict_to_gid, in_range| {
                        let base_u = base as u64;
                        let mut slow_from: Option<usize> = None;
                        match d {
                            DirectBuild::D4(nkeys, a) => {
                                let lim = *nkeys as u64;
                                let all_fit = dict_to_gid.iter().all(|&g| g < 15);
                                if all_fit {
                                    for (pos, (&key, &did)) in keys.iter().zip(ids.iter()).enumerate() {
                                        if !in_range && (key < lo || key > hi) {
                                            continue;
                                        }
                                        if key > f_maxk {
                                            f_maxk = key;
                                        }
                                        let idx_u = (key as u64).wrapping_sub(base_u);
                                        if key >= base && idx_u < lim {
                                            let idx = idx_u as usize;
                                            let sh = (idx & 1) << 2;
                                            let byte = &mut a[idx >> 1];
                                            if ((*byte >> sh) & 0x0F) == 0x0F {
                                                let g = dict_to_gid[did as usize] as u8;
                                                *byte = (*byte & !(0x0F << sh)) | (g << sh);
                                                f_filled += 1;
                                                continue;
                                            }
                                        }
                                        slow_from = Some(pos);
                                        break;
                                    }
                                } else {
                                    slow_from = Some(0);
                                }
                            }
                            DirectBuild::D8(a) => {
                                let lim = a.len() as u64;
                                let all_fit = dict_to_gid.iter().all(|&g| g < 255);
                                if all_fit {
                                    for (pos, (&key, &did)) in keys.iter().zip(ids.iter()).enumerate() {
                                        if !in_range && (key < lo || key > hi) {
                                            continue;
                                        }
                                        if key > f_maxk {
                                            f_maxk = key;
                                        }
                                        let idx_u = (key as u64).wrapping_sub(base_u);
                                        if key >= base && idx_u < lim {
                                            let idx = idx_u as usize;
                                            if a[idx] == u8::MAX {
                                                a[idx] = dict_to_gid[did as usize] as u8;
                                                f_filled += 1;
                                                continue;
                                            }
                                        }
                                        slow_from = Some(pos);
                                        break;
                                    }
                                } else {
                                    slow_from = Some(0);
                                }
                            }
                            DirectBuild::D16(a) => {
                                let lim = a.len() as u64;
                                let all_fit = dict_to_gid.iter().all(|&g| g < 65535);
                                if all_fit {
                                    for (pos, (&key, &did)) in keys.iter().zip(ids.iter()).enumerate() {
                                        if !in_range && (key < lo || key > hi) {
                                            continue;
                                        }
                                        if key > f_maxk {
                                            f_maxk = key;
                                        }
                                        let idx_u = (key as u64).wrapping_sub(base_u);
                                        if key >= base && idx_u < lim {
                                            let idx = idx_u as usize;
                                            if a[idx] == u16::MAX {
                                                a[idx] = dict_to_gid[did as usize] as u16;
                                                f_filled += 1;
                                                continue;
                                            }
                                        }
                                        slow_from = Some(pos);
                                        break;
                                    }
                                } else {
                                    slow_from = Some(0);
                                }
                            }
                        }
                        if let Some(start_pos) = slow_from {
                            for (&key, &did) in keys[start_pos..].iter().zip(ids[start_pos..].iter()) {
                                if !in_range && (key < lo || key > hi) {
                                    continue;
                                }
                                if key > f_maxk {
                                    f_maxk = key;
                                }
                                let g = dict_to_gid[did as usize];
                                let at = key as i128 - base as i128;
                                let inserted = match d {
                                    DirectBuild::D16(a) => {
                                        if g < 65535 && at >= 0 && (at as usize) < a.len() && a[at as usize] == u16::MAX {
                                            a[at as usize] = g as u16;
                                            true
                                        } else {
                                            false
                                        }
                                    }
                                    DirectBuild::D8(a) => {
                                        if g < 255 && at >= 0 && (at as usize) < a.len() && a[at as usize] == u8::MAX {
                                            a[at as usize] = g as u8;
                                            true
                                        } else {
                                            false
                                        }
                                    }
                                    DirectBuild::D4(nkeys, a) => {
                                        if g < 15 && at >= 0 && (at as usize) < *nkeys {
                                            let idx = at as usize;
                                            let sh = (idx & 1) << 2;
                                            let byte = &mut a[idx >> 1];
                                            if ((*byte >> sh) & 0x0F) == 0x0F {
                                                *byte = (*byte & !(0x0F << sh)) | ((g as u8) << sh);
                                                true
                                            } else {
                                                false
                                            }
                                        } else {
                                            false
                                        }
                                    }
                                };
                                if inserted {
                                    f_filled += 1;
                                    continue;
                                }
                                if at >= 0 && d.try_widen_and_insert(at as usize, g, budget_lim) {
                                    f_filled += 1;
                                    continue;
                                }
                                return Ok(false);
                            }
                        }
                        Ok(true)
                    },
                )
                .await?;
                if ok_fast {
                    filled = f_filled;
                    maxk = f_maxk;
                    fast_ice_built = true;
                } else {
                    match d {
                        DirectBuild::D16(a) => a.fill(u16::MAX),
                        DirectBuild::D8(a) => a.fill(u8::MAX),
                        DirectBuild::D4(_, a) => a.fill(0xFF),
                    }
                    filled = 0;
                    maxk = i64::MIN;
                }
            }
        }
        if fast_ice_built {
            break;
        }
        let mut h = open_gated_hint_ex(&p.sides[bs], b_extra, bpipes, None, b_gates, bhint, early_presplit_est.is_some(), build_reserve).await?;
        // The build's last statement, its range final: with memory to hold
        // what it reads meanwhile, the probe side's read starts now, on its
        // own server, instead of after the build (TPC-H Q8 at 8 cores read
        // orders from MySQL, then lineitem from Postgres, one after the other).
        if !preserve_build && pre.is_none() && pending.is_none() && early.is_none() && chunk_hi >= hi {
            if let Some(room) = pre_room() {
                let extra = probe_extra(p, ps, &between_of, c.parts, lo, hi);
                // The probe dimensions' gates are known now (the build's
                // keys are not yet): TPC-H Q9's part drops 96% of lineitem,
                // and read ungated beside the build it cost 18 s of CPU more.
                let gates = match &p.star {
                    Some(st) => {
                        let of: Vec<(usize, &star::DimMap)> = st.pkids.iter().filter(|&&k| st.dims[k].key2.is_none()).map(|&k| (st.dims[k].fk, &c.dims[k])).collect();
                        dim_gates(&p.sides[ps], &of)
                    }
                    None => Vec::new(),
                };
                pre = Some(Pre { rows: open_gated(&p.sides[ps], extra, None, None, gates).await?, buf: Vec::new(), bytes: 0, room, done: false });
            }
        }
        loop {
            // The build first; the probe's batches are taken while there is
            // room for them, and wait in the read's channel past it.
            let next = match pre.as_mut().filter(|x| !x.done && x.bytes < x.room) {
                Some(x) => tokio::select! {
                    biased;
                    b = h.recv() => b?,
                    y = x.rows.recv() => {
                        match y? {
                            Some(y) => {
                                x.bytes += y.bytes() as u64;
                                x.buf.push(y);
                            }
                            None => x.done = true,
                        }
                        continue;
                    }
                },
                None => h.recv().await?,
            };
            let Some(b) = next else { break };
            // A conversion or a doubling of `pairs` that would pass the
            // budget, priced before it allocated (the pass ends over it).
            let mut over_now: Option<u64> = None;
            let bkey_col = KeyCol::new(&b.cols[bkey]);
            let has_local_b = !p.sides[bs].local.is_empty() || !p.sides[bs].semis.is_empty();
            for r in 0..b.rows {
                if has_local_b && !local_ok(&p.sides[bs], &btys, &b, r) {
                    continue;
                }
                let Some(key) = bkey_col.get(r)? else {
                    if preserve_build && (c.first_unsplit || c.scan_null_key) {
                        kb.clear();
                        for &g in &p.groups {
                            encode_group(&b.cols[g], r, kb);
                        }
                        groups.id(kb)?;
                    }
                    continue;
                };
                if key < cur || key > chunk_hi {
                    continue;
                }
                let g = if let Some(gc) = fast_gcol {
                    match &b.cols[gc] {
                        FinishedCol::I16 { validity, data } => {
                            if !valid(validity, r) {
                                if g_null_cache == u32::MAX {
                                    kb.clear();
                                    kb.push(0);
                                    g_null_cache = groups.id(kb)?;
                                }
                                g_null_cache
                            } else {
                                let v = i64::from(data[r]);
                                if (-128..256).contains(&v) {
                                    let idx = (v + 128) as usize;
                                    let mut cg = g_int_cache[idx];
                                    if cg == u32::MAX {
                                        kb.clear();
                                        kb.push(1);
                                        kb.extend_from_slice(&8u32.to_le_bytes());
                                        kb.extend_from_slice(&v.to_le_bytes());
                                        cg = groups.id(kb)?;
                                        g_int_cache[idx] = cg;
                                    }
                                    cg
                                } else {
                                    kb.clear();
                                    kb.push(1);
                                    kb.extend_from_slice(&8u32.to_le_bytes());
                                    kb.extend_from_slice(&v.to_le_bytes());
                                    groups.id(kb)?
                                }
                            }
                        }
                        FinishedCol::I32 { validity, data } => {
                            if !valid(validity, r) {
                                if g_null_cache == u32::MAX {
                                    kb.clear();
                                    kb.push(0);
                                    g_null_cache = groups.id(kb)?;
                                }
                                g_null_cache
                            } else {
                                let v = i64::from(data[r]);
                                if (-128..256).contains(&v) {
                                    let idx = (v + 128) as usize;
                                    let mut cg = g_int_cache[idx];
                                    if cg == u32::MAX {
                                        kb.clear();
                                        kb.push(1);
                                        kb.extend_from_slice(&8u32.to_le_bytes());
                                        kb.extend_from_slice(&v.to_le_bytes());
                                        cg = groups.id(kb)?;
                                        g_int_cache[idx] = cg;
                                    }
                                    cg
                                } else {
                                    kb.clear();
                                    kb.push(1);
                                    kb.extend_from_slice(&8u32.to_le_bytes());
                                    kb.extend_from_slice(&v.to_le_bytes());
                                    groups.id(kb)?
                                }
                            }
                        }
                        FinishedCol::I64 { validity, data } => {
                            if !valid(validity, r) {
                                if g_null_cache == u32::MAX {
                                    kb.clear();
                                    kb.push(0);
                                    g_null_cache = groups.id(kb)?;
                                }
                                g_null_cache
                            } else {
                                let v = data[r];
                                if (-128..256).contains(&v) {
                                    let idx = (v + 128) as usize;
                                    let mut cg = g_int_cache[idx];
                                    if cg == u32::MAX {
                                        kb.clear();
                                        kb.push(1);
                                        kb.extend_from_slice(&8u32.to_le_bytes());
                                        kb.extend_from_slice(&v.to_le_bytes());
                                        cg = groups.id(kb)?;
                                        g_int_cache[idx] = cg;
                                    }
                                    cg
                                } else {
                                    kb.clear();
                                    kb.push(1);
                                    kb.extend_from_slice(&8u32.to_le_bytes());
                                    kb.extend_from_slice(&v.to_le_bytes());
                                    groups.id(kb)?
                                }
                            }
                        }
                        FinishedCol::Bool { validity, data } => {
                            if !valid(validity, r) {
                                if g_null_cache == u32::MAX {
                                    kb.clear();
                                    kb.push(0);
                                    g_null_cache = groups.id(kb)?;
                                }
                                g_null_cache
                            } else {
                                let v = u8::from(data[r >> 3] & (1 << (r & 7)) != 0);
                                let idx = 382 + v as usize;
                                let mut cg = g_int_cache[idx];
                                if cg == u32::MAX {
                                    kb.clear();
                                    kb.push(4);
                                    kb.extend_from_slice(&1u32.to_le_bytes());
                                    kb.push(v);
                                    cg = groups.id(kb)?;
                                    g_int_cache[idx] = cg;
                                }
                                cg
                            }
                        }
                        FinishedCol::Utf8 { validity, offsets, data }
                        | FinishedCol::Bin { validity, offsets, data } => {
                            if !valid(validity, r) {
                                if g_null_cache == u32::MAX {
                                    kb.clear();
                                    kb.push(0);
                                    g_null_cache = groups.id(kb)?;
                                }
                                g_null_cache
                            } else {
                                let s = &data[offsets[r] as usize..offsets[r + 1] as usize];
                                if s.len() <= 32 {
                                    let slot = if s.is_empty() {
                                        0
                                    } else {
                                        ((s[0] as usize)
                                            ^ ((s[s.len() - 1] as usize) << 1)
                                            ^ ((s[s.len() >> 1] as usize) << 2)
                                            ^ s.len())
                                            & 31
                                    };
                                    let entry = &mut g_str_cache[slot];
                                    if entry.2 != u32::MAX
                                        && entry.1 as usize == s.len()
                                        && &entry.0[..s.len()] == s
                                    {
                                        entry.2
                                    } else {
                                        kb.clear();
                                        kb.push(5);
                                        kb.extend_from_slice(&(s.len() as u32).to_le_bytes());
                                        kb.extend_from_slice(s);
                                        let cg = groups.id(kb)?;
                                        entry.0[..s.len()].copy_from_slice(s);
                                        entry.1 = s.len() as u8;
                                        entry.2 = cg;
                                        cg
                                    }
                                } else {
                                    kb.clear();
                                    kb.push(5);
                                    kb.extend_from_slice(&(s.len() as u32).to_le_bytes());
                                    kb.extend_from_slice(s);
                                    groups.id(kb)?
                                }
                            }
                        }
                        _ => {
                            kb.clear();
                            encode_group(&b.cols[gc], r, kb);
                            groups.id(kb)?
                        }
                    }
                } else {
                    if let Some(st) = &p.star {
                        if !star::build_key(st, c.dims, &b, r, kb, &mut full)? {
                            continue;
                        }
                    } else {
                        kb.clear();
                        for &g in &p.groups {
                            encode_group(&b.cols[g], r, kb);
                        }
                    }
                    if !p.sides[bs].flags.is_empty() {
                        let mut m = 0u64;
                        for (j, f) in p.sides[bs].flags.iter().enumerate() {
                            if peval(f, &b, r, &btys) == Some(true) {
                                m |= 1 << j;
                            }
                        }
                        kb.push(1);
                        kb.extend_from_slice(&8u32.to_le_bytes());
                        kb.extend_from_slice(&(m as i64).to_le_bytes());
                    }
                    groups.id(kb)?
                };
                maxk = maxk.max(key);
                if let Some(d) = &mut direct {
                    let at = key as i128 - base as i128;
                    let inserted = match d {
                        DirectBuild::D16(a) => {
                            if g < 65535 && at >= 0 && (at as usize) < a.len() && a[at as usize] == u16::MAX {
                                a[at as usize] = g as u16;
                                true
                            } else {
                                false
                            }
                        }
                        DirectBuild::D8(a) => {
                            if g < 255 && at >= 0 && (at as usize) < a.len() && a[at as usize] == u8::MAX {
                                a[at as usize] = g as u8;
                                true
                            } else {
                                false
                            }
                        }
                        DirectBuild::D4(nkeys, a) => {
                            if g < 15 && at >= 0 && (at as usize) < *nkeys {
                                let idx = at as usize;
                                let sh = (idx & 1) << 2;
                                let byte = &mut a[idx >> 1];
                                if ((*byte >> sh) & 0x0F) == 0x0F {
                                    *byte = (*byte & !(0x0F << sh)) | ((g as u8) << sh);
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            }
                        }
                    };
                    if inserted {
                        filled += 1;
                        continue;
                    }
                    if at >= 0 && d.try_widen_and_insert(at as usize, g, c.budget) {
                        filled += 1;
                        continue;
                    }
                    // Back to pairs: the array's keys first, then this one,
                    // priced before they are allocated; past the budget the
                    // pass is over it (the next passes are narrower).
                    let conv = d.byte_len() + PAIR_BYTES * (filled + 1);
                    if conv > c.budget {
                        over_now = Some(conv);
                        break;
                    }
                    pairs.reserve_exact(filled as usize + 1);
                    d.unpack_pairs(base, &mut pairs);
                    direct = None;
                }
                // `pairs` grows under the same check: a doubling that would
                // pass the budget ends the pass instead of allocating.
                if pairs.len() == pairs.capacity() && PAIR_BYTES * (pairs.capacity().max(4) as u64 * 2) > c.budget {
                    over_now = Some(PAIR_BYTES * pairs.capacity().max(4) as u64 * 2);
                    break;
                }
                pairs.push((key, g));
            }
            h.recycle(b);
            if let Some(est) = early_presplit_est {
                if !pairs.is_empty() {
                    *range = (lo, hi);
                    c.over.set((est * 32.0).max((c.budget as f64) * 2.0));
                    return Ok(false);
                }
            }
            // The build's groups against the build budget (where a build's
            // memory is counted): a GROUP BY of a build-side column that is
            // not the key (orders' o_custkey over a join on o_orderkey, 70M
            // orders) grew past the cage and was killed instead of answered
            // in parts by that column. Not the group budget: a part by a
            // probe-side column (TPC-H Q16's ps_suppkey) leaves the build's
            // groups whole, and they fit the build's share. A GROUP BY on
            // the key (`key_groups`) is bounded by the key ranges instead.
            // Past three quarters of the build's share, parts by a GROUP BY
            // column: a range split cannot shrink the groups (the passes
            // share them), only the map, and with the groups near the whole
            // share the map's passes would run to 64 or to one key. Under
            // it the groups count in `cost` with the pairs and the map, so
            // together they stay in the share, a quarter at least for the
            // map. (Half the share sent TPC-H Q10's 550K customer groups,
            // 50 MB of 97 beside a 5 MB map, through four parts: 24.5 → 78 s.)
            let gb = if p.key_groups { 0 } else { groups_bytes(groups, groups.keys.len() * na, groups.keys.len()) };
            if gb > c.budget / 4 * 3 {
                return Err(bad(format!("{} build groups ({gb} B): {GROUPS_OVER} ({} B, 3/4 of the build's)", groups.keys.len(), c.budget / 4 * 3)));
            }
            let cost = over_now.map_or(0, |x| x.max(c.budget + 1)) + gb + match &direct {
                Some(d) => d.byte_len(),
                None => build_cost(pairs.capacity(), pairs.len(), groups.keys.len(), lo, hi, c.dmax),
            } + if p.key_groups {
                // A pass's groups and their accumulators, all held through
                // its probe (TPC-H Q13 10g seed priced the keys alone, and the
                // 64 MiB of accumulators beside them left the probe of 69M
                // orders one pipe).
                groups.bytes + groups.keys.len() as u64 * (na * std::mem::size_of::<Acc>() + 1) as u64
            } else {
                0
            };
            if cost > c.budget {
                shared_sql_release_build();
                if dbg() {
                    ledger::mark(
                        "build over its budget",
                        &[
                            ("pairs", 12 * pairs.capacity() as u64),
                            ("direct", direct.as_ref().map_or(0, |d| d.byte_cap())),
                            ("groups", groups.bytes),
                            ("pre", pre.as_ref().map_or(0, |x| x.bytes)),
                            ("dims", c.dims.iter().map(|d| d.bytes()).sum()),
                            ("keys", semi::plan_bytes(p)),
                        ],
                    );
                }
                if early.as_ref().is_some_and(|e| e.next > 0) {
                    return Err(bad(format!(
                        "the build outgrew its budget ({} B) after the probe had begun; run again with APITAP_SQL_OVERLAP=0",
                        c.budget
                    )));
                }
                h.cancel();
                *range = (lo, hi);
                if maxk != i64::MIN {
                    let f = (maxk as f64 - lo as f64 + 1.0) / (hi as f64 - lo as f64 + 1.0);
                    c.over.set(cost as f64 / f.clamp(0.01, 1.0));
                }
                return Ok(false);
            }
            shared_sql_track_build(cost)?;
            if let (Some(e), Some(a)) = (early.as_mut(), direct.as_ref()) {
                let ng = groups.keys.len();
                e.drain(p, &ptys, pkey, &|k| direct_look(a, k), ng, accs, hit, false).await?;
            }
        }
        drop(h);
        if dbg() && pending.is_none() && early.is_some() {
            eprintln!("[sql]   build chunk [{cur}..{chunk_hi}] done at {:.1}s cpu={:.2}s", c.t0.elapsed().as_secs_f64(), cpu_s());
        }
        // Every key up to `chunk_hi` is built: the parts that end there scan now.
        if let (Some(e), Some(DirectBuild::D8(a))) = (early.as_mut(), direct.as_ref()) {
            e.start(&p.sides[ps], &pcol, lo, hi, chunk_hi, &|x, y| bits_direct(a, base, x, y)).await?;
        }
        if chunk_hi >= hi {
            break;
        }
        cur = chunk_hi + 1;
    }
    *range = (lo, hi);
    let reused = cached.is_some();
    let map = match cached {
        Some(m) => m,
        None => std::rc::Rc::new(match direct {
            Some(DirectBuild::D16(a)) => BuildMap { map: KeyMap::Direct16(base, Arc::new(a)), multi: None, nkeys: Some(filled as usize) },
            Some(DirectBuild::D8(a)) => BuildMap { map: KeyMap::Direct8(base, Arc::new(a)), multi: None, nkeys: Some(filled as usize) },
            Some(DirectBuild::D4(nkeys, a)) => BuildMap { map: KeyMap::Direct4(base, nkeys, Arc::new(a)), multi: None, nkeys: Some(filled as usize) },
            None => build_map(&mut pairs, groups.keys.len()),
        }),
    };
    let nkeys = map.keys();
    if dbg() && reused {
        eprintln!("[sql] build {} [{lo}..{hi}]: an earlier part's, {} ({} MiB)", p.sides[bs].name, map.label(), map.bytes() >> 20);
    } else if dbg() {
        eprintln!(
            "[sql] build {} [{lo}..{hi}]: {} keys, {} groups, {} ({} MiB) in {:.1}s cpu={:.2}s",
            p.sides[bs].name,
            nkeys,
            groups.keys.len(),
            map.label(),
            map.bytes() >> 20,
            c.t0.elapsed().as_secs_f64(),
            cpu_s()
        );
    }
    // The pairs lived beside the map while it was made.
    let pairs_peak = 12 * pairs.capacity() as u64;
    drop(pairs);
    if pairs_peak > 0 {
        crate::trim_heap();
    }
    if dbg() {
        ledger::mark(
            "build",
            &[
                ("pairs", pairs_peak),
                ("map", map.bytes()),
                ("groups", groups.bytes),
                ("pre", pre.as_ref().map_or(0, |x| x.bytes)),
                ("dims", c.dims.iter().map(|d| d.bytes()).sum()),
                ("keys", semi::plan_bytes(p)),
            ],
        );
    }
    // Kept for the next part while it is small beside the budget: between
    // parts it is held through this part's finalize too.
    if let (Some(sg), false) = (bsig, reused) {
        if map.bytes() + groups.bytes <= c.budget / 4 {
            BUILD_CACHE.with(|x| x.borrow_mut().1 = Some(CachedBuild { sig: sg, map: std::rc::Rc::clone(&map), groups: groups.clone(), lo, hi }));
            if dbg() {
                eprintln!("[sql] build {} kept for the next part", p.sides[bs].name);
            }
        }
    }
    // With probe-side GROUP BY fields the accumulators are the combined
    // groups' (grown as the probe meets them).
    if !p.star.as_ref().is_some_and(|st| !st.pgroup.is_empty()) {
        accs.resize(groups.keys.len() * na, Acc::None);
        if preserve_build {
            hit.resize(groups.keys.len(), true);
            for h in hit.iter_mut() {
                *h = true;
            }
        } else {
            hit.resize(groups.keys.len(), false);
        }
    }
    if let Some(mut e) = early {
        let ng = groups.keys.len();
        match &map.map {
            KeyMap::Direct8(b0, a) => e.start(&p.sides[ps], &pcol, lo, hi, i64::MAX, &|x, y| bits_direct(a, *b0, x, y)).await?,
            _ => e.start(&p.sides[ps], &pcol, lo, hi, i64::MAX, &|x, y| bits_of(x, y, |k| !matches!(map.look(k), Look::Miss))).await?,
        }
        e.drain(p, &ptys, pkey, &|k| map.look(k), ng, accs, hit, true).await?;
        if dbg() {
            eprintln!(
                "[sql] probe {} by {} page range(s) [{lo}..{hi}]: {} rows, {} matched in {:.1}s cpu={:.2}s",
                p.sides[ps].name,
                e.parts.len(),
                e.probed,
                e.matched,
                c.t0.elapsed().as_secs_f64(),
                cpu_s()
            );
        }
        return Ok(true);
    }
    // Idea 9, the join's runtime key filter (ClickHouse's and DataFusion's
    // dynamic filters): a Postgres probe side is sent the build's keys as a
    // bitmap over [lo, hi], and the server ships only rows whose key the
    // build holds. The rows it drops would have missed the map here; the
    // probe below still looks every row up, so the filter moves bytes, never
    // the answer.
    // Grace spill (the grace hash join): with key ranges still to come, the
    // probe is read once for all of them and the rows of the later ranges
    // go to disk, each under its range; their passes read the disk, not the
    // server again (TPC-H Q13 10g seed: six passes each scanned 69M orders on
    // the server, 60-80 s apiece). A pass whose rows an earlier one spilled
    // reads them, and spills on for the ranges a split left inside them.
    let src = {
        let i = c.spill.borrow().iter().position(|(r, _)| r.0 <= lo && hi <= r.1);
        i.map(|i| c.spill.borrow_mut().remove(i))
    };
    let mut others: Vec<(i64, i64)> = if c.grace {
        c.rest.iter().copied().filter(|r| r.0 > hi && src.as_ref().is_none_or(|(s, _)| s.0 <= r.0 && r.1 <= s.1)).collect()
    } else {
        Vec::new()
    };
    others.sort_unstable();
    let cover_hi = others.iter().map(|r| r.1).fold(hi, i64::max);
    let plain = others.is_empty() && src.is_none();
    // Tighten probe key bounds to the actual surviving min/max keys in `map`
    // (after build-side WHERE filters). If zero keys survived, skip the probe
    // scan completely!
    let (plo, phi) = if plain && pre.is_none() {
        match map.key_bounds() {
            None => {
                if dbg() {
                    eprintln!("[sql] probe {} skipped: 0 surviving build keys", p.sides[ps].name);
                }
                return Ok(true);
            }
            Some((alo, ahi)) => {
                if (lo, hi) == (i64::MIN, i64::MAX) {
                    (alo, ahi)
                } else {
                    (lo.max(alo), hi.min(ahi))
                }
            }
        }
    } else {
        (lo, hi)
    };
    let p_cover_hi = if plain && pre.is_none() { phi } else { cover_hi };
    if dbg() && !plain {
        eprintln!(
            "[sql] probe {} [{lo}..{hi}]: {}{}",
            p.sides[ps].name,
            if src.is_some() { "rows from disk" } else { "read up to the last range" },
            if others.is_empty() { String::new() } else { format!(", {} later range(s) spilled to disk", others.len()) }
        );
    }
    let pkey_name = pcol.clone();
    let span = u64::try_from(phi as i128 - plo as i128 + 1).unwrap_or(u64::MAX);
    let filter = (plain
        && p.sides[ps].dialect == Dialect::Pg
        && (plo, phi) != (i64::MIN, i64::MAX)
        && span <= KEY_FILTER_MAX_KEYS
        && (map.keys() as u64) * 2 < span
        && opt_in("APITAP_SQL_KEY_FILTER"))
    .then(|| {
        let mut bits = vec![0u8; span.div_ceil(8) as usize];
        map.for_each_key(|k| {
            // A build side the range was not pushed into (github, sheets)
            // holds keys outside it; the probe's BETWEEN drops those rows.
            if (plo..=phi).contains(&k) {
                let i = (k as i128 - plo as i128) as usize;
                bits[i / 8] |= 1 << (i % 8);
            }
        });
        key_filter_sql(&pkey_name, plo, phi, &bits)
    });
    let filter_bytes = filter.as_ref().map_or(0, |f| f.len() as u64);
    // Probe: fold every match into its group, with the pipes the memory left
    // after the build structure holds.
    // What stays held through the probe: the map, the accumulators, the
    // groups' keys and a star plan's dimensions.
    // The decoder's gates (no server work): the build's keys over the pass,
    // and the probe dimensions' keys. A probe row they drop is one the fold
    // would drop, before its other columns decode.
    let mut gates = Vec::new();
    if filter.is_none() {
        // The build's keys gate this range's rows only; under the grace
        // spill the read carries later ranges' rows too, so that gate is
        // the plain read's. The dimensions' gates hold for every range: a
        // row they drop is dropped in whichever range it falls (TPC-H Q9's
        // part gate drops 96% of lineitem, which grace spilled to disk).
        if plain {
            let shared_direct_gate = if map.multi.is_none() {
                if let Some(col) = gate_col(&p.sides[ps], pkey) {
                    let nk = map.keys() as u64;
                    match &map.map {
                        KeyMap::Direct4(dlo, dlen, arc) if nk.saturating_mul(2) < (*dlen as u64) => {
                            KeyGate::from_direct4(col, *dlo, *dlen, Arc::clone(arc), nk).map(|g| Arc::new(g.mark_build_map()))
                        }
                        KeyMap::Direct8(dlo, arc) if nk.saturating_mul(2) < (arc.len() as u64) => {
                            KeyGate::from_direct8(col, *dlo, Arc::clone(arc), nk).map(|g| Arc::new(g.mark_build_map()))
                        }
                        KeyMap::Direct16(dlo, arc) if nk.saturating_mul(2) < (arc.len() as u64) => {
                            KeyGate::from_direct16(col, *dlo, Arc::clone(arc), nk).map(|g| Arc::new(g.mark_build_map()))
                        }
                        _ => None,
                    }
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(g) = shared_direct_gate {
                gates.push(g);
            } else {
                gates.extend(gate_of(&p.sides[ps], pkey, plo, phi, map.keys() as u64, |g| map.for_each_key(|k| g.set(k))));
            }
            gates.extend(semi::narrowing_gates(&p.sides[ps]));
        }
        if let Some(st) = &p.star {
            let of: Vec<(usize, &star::DimMap)> = st.pkids.iter().filter(|&&k| st.dims[k].key2.is_none()).map(|&k| (st.dims[k].fk, &c.dims[k])).collect();
            gates.extend(dim_gates(&p.sides[ps], &of));
        }
        if dbg() && !gates.is_empty() {
            eprintln!("[sql] probe {} gated by {} key set(s), {} KiB", p.sides[ps].name, gates.len(), gates.iter().map(|g| g.bytes()).sum::<u64>() >> 10);
        }
    }
    let gate_bytes = gates.iter().map(|g| g.bytes()).sum::<u64>();
    let held = map.bytes() + (accs.len() as u64) * 32 + groups.bytes + c.dims.iter().map(|d| d.bytes()).sum::<u64>() + gate_bytes;
    let gdens = gate_density(&gates);
    let mut parallel = crate::pipeline::mem_limit_bytes().map(|m| {
        let avail = m.saturating_sub(held + ledger::probe_headroom());
        if !gates.is_empty() && gdens <= 0.25 {
            crate::pipeline::fit(SERVER_SCAN_PIPES, Some(1 << 20), Some(avail), &crate::pipeline::PipeCost::READ).pipes
        } else {
            crate::read_impl::read_pipes_for(avail)
        }
    });
    // And no more pipes than the CPU decodes: a probe is decode-bound, so a
    // pipe past twice the cores buys no speed, only its buffers and its
    // socket's (kernel memory the cgroup charges too: five 256 MB-cage
    // pipes beside a 57 MiB map measured 213 MiB anon + 40 MiB kernel, and
    // were OOM-killed). The cap rises with the cores.
    if let Some(c) = crate::pipeline::cpu_limit_cores() {
        let cap = probe_pipe_cap(c, &p.sides[ps], held, gdens);
        parallel = Some(parallel.map_or(cap, |p| p.min(cap)));
    }
    // A probe gated to a quarter decodes a fraction: keep at least PROBE_MIN_PIPES.
    if gdens <= 0.25 && held <= ledger::held_thresholds()[4] {
        parallel = parallel.map(|n| n.max(PROBE_MIN_PIPES));
    }
    // When the build had to stage `pairs` (non-Direct4/Direct8, e.g. B7 1000-group Direct16)
    // inside a <= 384 MiB cage and holds >= 28 MiB, cap probe parallelism at 2 so `ice_read`
    // engages `tight_mem` (`3 MiB` raw + `3 MiB` gate), keeping peak RSS strictly <= 205 MiB.
    if ((pairs_peak > 0 && held >= (28 << 20)) || held >= (68 << 20))
        && crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20))
    {
        parallel = Some(parallel.map_or(2, |n| n.min(2)));
    }
    // (APITAP_SQL_PROBE_PIPES=n: the probe's pipes, for measuring the rule.)
    if let Some(n) = std::env::var("APITAP_SQL_PROBE_PIPES").ok().and_then(|v| v.parse::<usize>().ok()).filter(|&n| n > 0) {
        parallel = Some(n);
    }
    if dbg() {
        eprintln!("[sql] probe {}: {} pipe(s), held {} MiB, gate density {:.3}", p.sides[ps].name, parallel.map_or("auto".into(), |n| n.to_string()), held >> 20, gate_density(&gates));
    }
    if filter.is_some() {
        // A filtered probe is the server's scan, not this side's decode: one
        // span per pipe, each statement carrying the bitmap once.
        let room = crate::pipeline::mem_limit_bytes().map_or(u64::MAX, |m| m.saturating_sub(map.bytes() + (64 << 20)));
        // Each statement holds the bitmap's text more than once on its way
        // out (the span list, the query buffer): priced at 4x per pipe.
        let fit = (room / (4 * filter_bytes.max(1))).clamp(1, 5) as usize;
        parallel = Some(parallel.unwrap_or(5).max(5).min(fit));
        if dbg() {
            eprintln!("[sql] key filter: {} keys over {span} as a {} KiB bitmap, {} pipe(s)", map.keys(), filter_bytes >> 10, parallel.unwrap_or(1));
        }
    }
    // A pass over part of the keys scans the pages they lie in.
    let mut extra = if filter.is_some() { between_of(ps, plo, phi) } else { probe_extra(p, ps, &between_of, c.parts, plo, p_cover_hi) };
    if !preserve_build
        && plain
        && pre.is_none()
        && filter.is_none()
        && matches!(p.sides[ps].dialect, Dialect::Pg | Dialect::My)
    {
        let mut p_sparse = semi::sparse_in_clauses(&p.sides[ps]);
        if let Some(st) = &p.star {
            let of: Vec<(usize, &star::DimMap)> = st
                .pkids
                .iter()
                .filter(|&&k| st.dims[k].key2.is_none())
                .map(|&k| (st.dims[k].fk, &c.dims[k]))
                .collect();
            p_sparse.extend(dim_sparse_in_clauses(&p.sides[ps], &of));
        }
        if map.keys() > 0 && map.keys() <= semi::SPARSE_IN_MAX_KEYS && gate_col(&p.sides[ps], pkey).is_some() {
            let mut mks = Vec::with_capacity(map.keys());
            map.for_each_key(|k| {
                if (plo..=phi).contains(&k) {
                    mks.push(k);
                }
            });
            let pcol_raw = &p.sides[ps].schema[p.sides[ps].read[pkey]].name;
            if let Some(sql) = semi::format_sparse_in(p.sides[ps].dialect, pcol_raw, mks) {
                p_sparse.push(sql);
            }
        }
        if !p_sparse.is_empty() {
            let joined = p_sparse.join(" AND ");
            extra = Some(match extra {
                Some(ex) => format!("({ex}) AND ({joined})"),
                None => joined,
            });
            if p.sides[ps].dialect == Dialect::My {
                parallel = Some(1);
            }
            if dbg() {
                eprintln!("[sql] sparse in on probe {}: {} clause(s)", p.sides[ps].name, p_sparse.len());
            }
        }
    }
    if dbg() && extra.as_deref().is_some_and(|x| x.contains("ctid")) {
        eprintln!("[sql] probe pass [{plo}..{phi}] scans {}", extra.as_deref().unwrap_or(""));
    }
    let (mut probed, mut matched) = (0u64, 0u64);
    let gcross = p.star.as_ref().map(|st| star::cross_values(st, &groups.keys)).unwrap_or_default();
    let sx = p.star.as_ref().map(|st| (st, c.dims, gcross.as_slice()));
    let ng = groups.keys.len();
    // Each group's CASE flags (the key's last field), when the build has any.
    let gflags: Option<Vec<u64>> = (!p.sides[bs].flags.is_empty()).then(|| {
        groups
            .keys
            .iter()
            .map(|k| group_fields(k).last().map_or(0, |f| i64::from_le_bytes(f.1.try_into().unwrap_or([0; 8])) as u64))
            .collect()
    });
    let pg = p.star.as_ref().is_some_and(|st| !st.pgroup.is_empty());

    // Round 10: Fused zero-ArrowBatch / zero-futex Iceberg probe + optional 1..=2 star dim +
    // CountStar/Sum aggregator (handles B6, B7, B8 completely inside tokio-rt-worker!).
    let mut fused_ice_done = false;
    if src.is_none()
        && pre.is_none()
        && others.is_empty()
        && filter.is_none()
        && crate::ice_read::is_iceberg_url(&p.sides[ps].url)
        && p.sides[ps].local.is_empty()
        && p.sides[ps].semis.is_empty()
        && p.sides[ps].virt.is_empty()
        && p.sides[ps].lookups.is_empty()
        && p.sides[ps].computed.is_empty()
        && p.sides[ps].conj.is_empty()
        && p.orx.is_empty()
        && p.sides[bs].flags.is_empty()
        && p.agg_side == ps
        && map.multi.is_none()
        && ng > 0
    {
        let bm_opt = match &map.map {
            KeyMap::Direct4(dlo, dlen, arc) => Some(crate::ice_read::FusedBuildMap::Direct4 {
                lo: *dlo,
                nkeys: *dlen,
                bytes: Arc::clone(arc),
            }),
            KeyMap::Direct8(dlo, arc) => Some(crate::ice_read::FusedBuildMap::Direct8 {
                lo: *dlo,
                bytes: Arc::clone(arc),
            }),
            KeyMap::Direct16(dlo, arc) => Some(crate::ice_read::FusedBuildMap::Direct16 {
                lo: *dlo,
                words: Arc::clone(arc),
            }),
            _ => None,
        };
        if let Some(bm_fused) = bm_opt {
            let mut star_ok = true;
            let mut fused_dims: Vec<crate::ice_read::FusedStarDim<'_>> = Vec::new();
            let mut dim_counts: Vec<usize> = Vec::new();
            if let Some(st) = &p.star {
                if !st.pfields.is_empty()
                    || !st.local_p.is_empty()
                    || !st.plookups.is_empty()
                    || !st.cross.is_empty()
                    || !st.pflags.is_empty()
                    || st.pkids.len() > 2
                    || !st.pkids.iter().all(|&kid| !st.dims[kid].key_first && st.dims[kid].key2.is_none())
                {
                    star_ok = false;
                } else {
                    for &kid in &st.pkids {
                        let cnt = c.dims[kid].payload_count();
                        if let Some((dlo, d8)) = c.dims[kid].direct_u8() {
                            if cnt > 0 && cnt <= 255 {
                                let fk_name = p.sides[ps].schema[p.sides[ps].read[st.dims[kid].fk]].name.clone();
                                fused_dims.push(crate::ice_read::FusedStarDim {
                                    fk_col: fk_name,
                                    lo: dlo,
                                    direct_u8: d8,
                                    payload_count: cnt,
                                });
                                dim_counts.push(cnt);
                            } else {
                                star_ok = false;
                                break;
                            }
                        } else {
                            star_ok = false;
                            break;
                        }
                    }
                }
            }
            let total_combos = if star_ok {
                dim_counts
                    .iter()
                    .try_fold(ng, |acc, &cnt| acc.checked_mul(cnt))
                    .filter(|&tot| tot <= 65_536)
            } else {
                None
            };
            if let Some(total_combos) = total_combos {
                let mut aggs_ok = true;
                let mut cnt_ais: Vec<usize> = Vec::new();
                let mut sum_meta: Vec<(usize, bool)> = Vec::new();
                let mut sum_cols: Vec<crate::ice_read::FusedSumCol> = Vec::new();
                for (ai, a) in p.aggs.iter().enumerate() {
                    if a.txt.is_some() {
                        aggs_ok = false;
                        break;
                    }
                    match a.f {
                        AggFn::CountStar => cnt_ais.push(ai),
                        AggFn::Sum => match (&a.arg, a.ty) {
                            (Some(VExpr::Col(col_pos, ArrowKind::Decimal { s: sc, .. })), Some(Ty::Dec(ts)))
                                if *sc == ts && sum_cols.len() < 4 =>
                            {
                                let cname = p.sides[ps].schema[p.sides[ps].read[*col_pos]].name.clone();
                                sum_cols.push(crate::ice_read::FusedSumCol { col_name: cname });
                                sum_meta.push((ai, true));
                            }
                            (Some(VExpr::Col(col_pos, ArrowKind::Int64 | ArrowKind::Int32)), Some(Ty::Int))
                                if sum_cols.len() < 4 =>
                            {
                                let cname = p.sides[ps].schema[p.sides[ps].read[*col_pos]].name.clone();
                                sum_cols.push(crate::ice_read::FusedSumCol { col_name: cname });
                                sum_meta.push((ai, false));
                            }
                            _ => {
                                aggs_ok = false;
                                break;
                            }
                        },
                        _ => {
                            aggs_ok = false;
                            break;
                        }
                    }
                }
                if aggs_ok {
                    let tight_fused = parallel.is_some_and(|n| n <= 2) || held >= (64 << 20);
                    let nset = map.keys() as u64;
                    if let Some(out) = crate::ice_read::try_probe_direct_agg_from_iceberg(
                        &p.sides[ps].url,
                        &p.sides[ps].table,
                        &pcol,
                        plo,
                        phi,
                        bm_fused,
                        nset,
                        ng,
                        &fused_dims,
                        &sum_cols,
                        tight_fused,
                    )
                    .await?
                    {
                        probed = out.probed_rows;
                        matched = out.matched_rows;
                        if pg {
                            let st = p.star.as_ref().unwrap();
                            let ndims = st.pkids.len();
                            let mut tmp_pv: Vec<u8> = Vec::new();
                            let mut tmp_ck: Vec<u8> = Vec::new();
                            let c0 = *dim_counts.first().unwrap_or(&1);
                            let c1 = *dim_counts.get(1).unwrap_or(&1);
                            for flat in 0..total_combos {
                                let cnt = out.counts[flat];
                                if cnt == 0 {
                                    continue;
                                }
                                let (g, pids_arr): (u32, [u32; 2]) = if ndims == 1 {
                                    ((flat / c0) as u32, [(flat % c0) as u32, 0])
                                } else {
                                    let p1 = (flat % c1) as u32;
                                    let rem = flat / c1;
                                    let p0 = (rem % c0) as u32;
                                    let g = (rem / c0) as u32;
                                    (g, [p0, p1])
                                };
                                tmp_pv.clear();
                                for (j, &kid) in st.pkids.iter().enumerate() {
                                    tmp_pv.extend_from_slice(c.dims[kid].payload(pids_arr[j]));
                                }
                                let tmp_pf = group_fields(&tmp_pv);
                                tmp_ck.clear();
                                tmp_ck.extend_from_slice(&g.to_le_bytes());
                                for &pi in &st.pgroup {
                                    let (t, v) = tmp_pf[pi];
                                    tmp_ck.push(t);
                                    if t != 0 {
                                        tmp_ck.extend_from_slice(&(v.len() as u32).to_le_bytes());
                                        tmp_ck.extend_from_slice(v);
                                    }
                                }
                                let cgi = cgroups.id(&tmp_ck)?;
                                let gi = cgi as usize;
                                if accs.len() < (gi + 1) * na {
                                    accs.resize((gi + 1) * na, Acc::None);
                                }
                                if hit.len() <= gi {
                                    hit.resize(gi + 1, false);
                                }
                                hit[gi] = true;
                                let base_a = gi * na;
                                for &ci in &cnt_ais {
                                    accs[base_a + ci] = match accs[base_a + ci] {
                                        Acc::N(prev) => Acc::N(prev + cnt),
                                        _ => Acc::N(cnt),
                                    };
                                }
                                for (si, &(ai, is_dec)) in sum_meta.iter().enumerate() {
                                    let add = out.sums[si][flat];
                                    if is_dec {
                                        accs[base_a + ai] = match accs[base_a + ai] {
                                            Acc::D(prev) => Acc::D(prev.checked_add(add).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?),
                                            Acc::None => Acc::D(add),
                                            _ => return Err(bad("aggregate type invariant")),
                                        };
                                    } else {
                                        let add_i = i64::try_from(add).map_err(|_| bad("SUM overflowed 64-bit integer"))?;
                                        accs[base_a + ai] = match accs[base_a + ai] {
                                            Acc::I(prev) => Acc::I(prev.checked_add(add_i).ok_or_else(|| bad("SUM overflowed 64-bit integer"))?),
                                            Acc::None => Acc::I(add_i),
                                            _ => return Err(bad("aggregate type invariant")),
                                        };
                                    }
                                }
                            }
                            groups_check(cgroups, accs.len(), hit.len())?;
                        } else {
                            let stride: usize = dim_counts.iter().product::<usize>().max(1);
                            for flat in 0..total_combos {
                                let cnt = out.counts[flat];
                                if cnt == 0 {
                                    continue;
                                }
                                let gi = flat / stride;
                                if accs.len() < (gi + 1) * na {
                                    accs.resize((gi + 1) * na, Acc::None);
                                }
                                if hit.len() <= gi {
                                    hit.resize(gi + 1, false);
                                }
                                hit[gi] = true;
                                let base_a = gi * na;
                                for &ci in &cnt_ais {
                                    accs[base_a + ci] = match accs[base_a + ci] {
                                        Acc::N(prev) => Acc::N(prev + cnt),
                                        _ => Acc::N(cnt),
                                    };
                                }
                                for (si, &(ai, is_dec)) in sum_meta.iter().enumerate() {
                                    let add = out.sums[si][flat];
                                    if is_dec {
                                        accs[base_a + ai] = match accs[base_a + ai] {
                                            Acc::D(prev) => Acc::D(prev.checked_add(add).ok_or_else(|| bad("SUM overflowed 38 decimal digits"))?),
                                            Acc::None => Acc::D(add),
                                            _ => return Err(bad("aggregate type invariant")),
                                        };
                                    } else {
                                        let add_i = i64::try_from(add).map_err(|_| bad("SUM overflowed 64-bit integer"))?;
                                        accs[base_a + ai] = match accs[base_a + ai] {
                                            Acc::I(prev) => Acc::I(prev.checked_add(add_i).ok_or_else(|| bad("SUM overflowed 64-bit integer"))?),
                                            Acc::None => Acc::I(add_i),
                                            _ => return Err(bad("aggregate type invariant")),
                                        };
                                    }
                                }
                            }
                        }
                        gates.clear();
                        fused_ice_done = true;
                    }
                }
            }
        }
    }

    // The read started beside the build (its filter is this one: the pass
    // and the probe range were final then), or a fresh one.
    let (mut h, held_back) = if fused_ice_done || src.is_some() {
        (None, Vec::new())
    } else {
        match pre.take().filter(|_| filter.is_none() && plain) {
            Some(x) => {
                if dbg() {
                    eprintln!("[sql] probe {} began beside the build: {} batch(es), {} MiB held", p.sides[ps].name, x.buf.len(), x.bytes >> 20);
                }
                (Some(x.rows), x.buf)
            }
            None => {
                let phint = ((p.sides[ps].dialect == Dialect::My
                    || crate::ice_read::is_iceberg_url(&p.sides[ps].url))
                    && (plo, p_cover_hi) != (i64::MIN, i64::MAX))
                    .then(|| (pcol.clone(), plo, p_cover_hi));
                (Some(open_gated_hint_ex(&p.sides[ps], extra, parallel, filter, gates, phint, false, held).await?), Vec::new())
            }
        }
    };
    // The later ranges' writers (made on their first row), and the routing
    // of a batch's rows to them: a row of this range stays, a NULL key
    // matches nothing anywhere.
    let mut writers: Vec<((i64, i64), Option<mem::Writer>)> = others.iter().map(|r| (*r, None)).collect();
    let mut route = |b: &ArrowBatch| -> Result<()> {
        if writers.is_empty() {
            return Ok(());
        }
        let mut idx: Vec<Vec<usize>> = vec![Vec::new(); writers.len()];
        for r in 0..b.rows {
            let Some(k) = key_at(&b.cols[pkey], r)? else { continue };
            if (lo..=hi).contains(&k) {
                continue;
            }
            let i = writers.partition_point(|(g, _)| g.1 < k);
            if i < writers.len() && writers[i].0 .0 <= k {
                idx[i].push(r);
            }
        }
        for (i, ix) in idx.iter().enumerate() {
            if ix.is_empty() {
                continue;
            }
            let w = writers[i].1.get_or_insert_with(|| mem::Writer::on_disk(vec![p.sides[ps].schema[0].clone(); b.cols.len()]));
            w.push(mem::take_rows(b, ix))?;
        }
        Ok(())
    };
    let mut star_cg_map: Vec<u32> = Vec::new();
    let mut step = |b: &mut ArrowBatch| -> Result<()> {
        probed += b.rows as u64;
        matched += fold_probe(
            p,
            &ptys,
            pkey,
            b,
            |k| map.look(k),
            Some(&*map),
            ng,
            accs,
            hit,
            sx,
            gflags.as_deref(),
            Some(&mut *cgroups),
            Some(&mut star_cg_map),
        )?;
        if pg {
            groups_check(cgroups, accs.len(), hit.len())?;
        }
        Ok(())
    };
    for mut b in held_back {
        route(&b)?;
        step(&mut b)?;
    }
    if let Some(rd) = h.as_mut() {
        while let Some(mut b) = rd.recv().await? {
            route(&b)?;
            step(&mut b)?;
            rd.recycle(b);
        }
    }
    drop(h);
    if let Some((_, t)) = src {
        t.for_each(&mut |mut b| {
            route(&b)?;
            step(&mut b)
        })?;
    }
    drop(step);
    drop(route);
    for (r, w) in writers {
        // A range no row fell in is spilled empty: its pass reads nothing.
        let t = match w {
            Some(w) => w.finish()?,
            None => mem::Writer::on_disk(Vec::new()).finish()?,
        };
        c.spill.borrow_mut().push((r, t));
    }
    if dbg() {
        ledger::mark(
            &format!("probe ({} pipe(s))", parallel.map_or("auto".into(), |n| n.to_string())),
            &[
                ("map", map.bytes()),
                ("accs", (accs.len() * std::mem::size_of::<Acc>()) as u64),
                ("groups", groups.bytes),
                ("cgroups", groups_bytes(cgroups, 0, 0)),
                ("dims", c.dims.iter().map(|d| d.bytes()).sum()),
                ("gates", gate_bytes),
                ("keys", semi::plan_bytes(p)),
            ],
        );
    }
    if dbg() {
        eprintln!(
            "[sql] probe {} [{lo}..{hi}]: {probed} rows, {matched} matched in {:.1}s",
            p.sides[ps].name,
            c.t0.elapsed().as_secs_f64()
        );
    }
    // Reclaim warm `Direct4`/`Direct8` byte slab for next pass (0 page faults on passes 2..N!).
    if !c.rest.is_empty() && !reused {
        if let Ok(bm) = std::rc::Rc::try_unwrap(map) {
            match bm.map {
                KeyMap::Direct4(_, _, arc) | KeyMap::Direct8(_, arc) => {
                    if let Ok(v) = Arc::try_unwrap(arc) {
                        *c.direct_slab.borrow_mut() = v;
                    }
                }
                _ => {}
            }
        }
    }
    shared_sql_release_build();
    if c.rest.is_empty() || c.direct_slab.borrow().is_empty() {
        crate::trim_heap();
    }
    Ok(true)
}

#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn execute(p: Plan, t0: std::time::Instant) -> Result<SqlResult> {
    // p21: the dry pass never reaches a read (it returns after planning);
    // the statement records that it has started reading, so a class refusal
    // after this point is a missed plan-time check (`type_refusal`).
    debug_assert!(SQL_DRY.try_with(|_| ()).is_err(), "a read inside the dry pass");
    let _ = STMT_PLAN.try_with(|m| m.borrow_mut().read = true);
    // Its own text ledger: the text MIN/MAX values this plan's groups hold.
    TEXT_BYTES.scope(Arc::new(std::sync::atomic::AtomicU64::new(0)), execute_scoped(p, t0)).await
}

async fn execute_scoped(mut p: Plan, t0: std::time::Instant) -> Result<SqlResult> {
    let held = pin_snapshots(&mut p).await;
    // The planning connections go before the reads open (p8).
    close_planning().await;
    let held = held?;
    let r = execute_pinned(p, t0).await;
    for h in held {
        h.close().await;
    }
    r
}

/// Every side in the plan: the tables, the subqueries' tables, the
/// dimensions and the late reads.
fn visit_sides(p: &mut Plan, f: &mut dyn FnMut(&mut Side)) {
    fn one(s: &mut Side, f: &mut dyn FnMut(&mut Side)) {
        for sm in &mut s.semis {
            one(&mut sm.sub.side, f);
        }
        f(s);
    }
    for s in &mut p.sides {
        one(s, f);
    }
    if let Some(st) = &mut p.star {
        for d in &mut st.dims {
            one(&mut d.side, f);
        }
        for l in &mut st.late {
            one(&mut l.side, f);
        }
    }
}

/// One exported snapshot per Postgres server the query reads, every read of
/// it pinned there. A query reads a table in several statements (key-range
/// passes, `ctid` page spans, a late read, a subquery's passes); each its
/// own snapshot let a row an UPDATE moved between two statements be missed
/// or counted twice (a pass reads only the pages its keys lay in when the
/// parts were asked). The key ranges are asked in the same snapshot.
/// MySQL sides keep one statement per key range, each row once by its key.
/// `APITAP_SQL_SNAPSHOT=0`: off.
async fn pin_snapshots(p: &mut Plan) -> Result<Vec<crate::source::postgres::HeldSnapshot>> {
    if std::env::var("APITAP_SQL_SNAPSHOT").is_ok_and(|v| v == "0") {
        return Ok(Vec::new());
    }
    let mut urls: Vec<String> = Vec::new();
    visit_sides(p, &mut |s| {
        if s.dialect == Dialect::Pg && !s.url.contains("__apitap_snapshot=") && !urls.contains(&s.url) {
            urls.push(s.url.clone());
        }
    });
    // A source with one connection free that the plan reads once needs no
    // holder (its one read is one statement); the holder would take the only
    // connection (W1 round P, p5). Read twice there, `pin_statement` has
    // refused the statement already.
    if serial_free().is_some_and(|f| f < 2) {
        let mut n: HashMap<String, usize> = HashMap::new();
        visit_sides(p, &mut |s| *n.entry(s.url.clone()).or_insert(0) += 1);
        urls.retain(|u| n.get(u).copied().unwrap_or(0) > 1);
    }
    let mut held = Vec::with_capacity(urls.len());
    for u in &urls {
        match crate::source::postgres::HeldSnapshot::open_with_cache(u, !is_serial_capped()).await {
            Ok(h) => held.push(h),
            Err(e) => {
                for h in held {
                    h.close().await;
                }
                return Err(e);
            }
        }
    }
    let pinned: Vec<(String, String)> = urls
        .iter()
        .zip(&held)
        .map(|(u, h)| (u.clone(), format!("{u}{}__apitap_snapshot={}", if u.contains('?') { '&' } else { '?' }, h.id)))
        .collect();
    visit_sides(p, &mut |s| {
        if let Some((_, to)) = pinned.iter().find(|(u, _)| *u == s.url) {
            s.url = to.clone();
        }
    });
    if dbg() && !held.is_empty() {
        eprintln!("[sql] {} snapshot(s) pinned", held.len());
    }
    Ok(held)
}

async fn execute_pinned(mut p: Plan, t0: std::time::Instant) -> Result<SqlResult> {
    // What the statement before freed goes back to the kernel before this
    // one prices its pipes by what the process holds: TPC-H Q13's second
    // statement read its 69M-row subquery with 2 pipes instead of 6, because
    // the first one's freed heap still counted as held (37 MiB anon of 58
    // held, past the 48 MiB a filtered server scan keeps six pipes under):
    // +35 s of wall at the same CPU. `free_pipes` now prices without the
    // free heap; the trim stays for the peak (Q13 without it, n=5: 189-260
    // MiB; with it 199-224). Before the ledger's statement mark, so its first
    // interval starts from what this statement holds.
    crate::trim_heap();
    ledger::begin();
    // The subqueries' key sets, before any row they filter.
    semi::load(&p).await?;
    if dbg() {
        ledger::mark("subquery key sets", &[("keys", semi::plan_bytes(&p))]);
    }
    let mut groups = Groups::default();
    // Build group × probe GROUP BY fields (a star plan grouping at the probe).
    let mut cgroups = Groups::default();
    let mut kb = Vec::with_capacity(64);
    let mut accs: Vec<Acc> = Vec::new();
    // Join only: the groups some probe row matched. A build group nothing
    // matched is not an inner-join row and is left out of the answer.
    let mut hit: Vec<bool> = Vec::new();
    let na = p.aggs.len();

    // Idea 1: the join key's range, intersected, pushed into both scans.
    let mut range = None;
    let key_names: Vec<String> = p
        .keys
        .map(|k| k.iter().map(|&(s, at)| p.sides[s].schema[p.sides[s].read[at]].name.clone()).collect())
        .unwrap_or_default();
    let mut pending: Option<PendingKr<'_>> = None;
    let probe_parts: std::sync::Mutex<Option<Vec<Part>>> = std::sync::Mutex::new(None);
    let preserve_build = preserve_build_active();
    if let Some(k) = p.keys {
        let names = &key_names;
        let bi = k.iter().position(|x| x.0 == p.group_side).expect("both sides keyed");
        let (bside, pside) = (&p.sides[k[bi].0], &p.sides[k[1 - bi].0]);
        if preserve_build {
            // Native 1-pass LEFT JOIN: never clip the preserved left side by the
            // right side's key range, and skip any probe-side MIN/MAX scan.
            let b_bounds = key_bounds_from_conj(&bside.conj_src, &names[bi]);
            let rb = clamp_kr(key_range(bside, &names[bi]).await?, b_bounds);
            range = Some(match rb {
                Kr::Known(a, b) => (a, b),
                // Even if non-null keys are empty, read bside once in case it
                // holds NULL keys (`e2e_sql_shapes::left_join_null_key`).
                Kr::Empty | Kr::Unknown => (i64::MIN, i64::MAX),
            });
        } else {
            let mut where_bounds = merge_key_bounds(
                key_bounds_from_conj(&bside.conj_src, &names[bi]),
                key_bounds_from_conj(&pside.conj_src, &names[1 - bi]),
            );
            let mut empty_semi = false;
            for (sd, pos) in [(bside, k[bi].1), (pside, k[1 - bi].1)] {
                match semi::narrowing_bounds(sd, pos) {
                    Some(Kr::Empty) => {
                        empty_semi = true;
                        break;
                    }
                    Some(Kr::Known(a, b)) => {
                        where_bounds = merge_key_bounds(where_bounds, Some((Some(a), Some(b))));
                    }
                    _ => {}
                }
            }
            if empty_semi || matches!(where_bounds, Some((Some(a), Some(b))) if a > b) {
                range = Some((1, 0));
            } else if bside.dialect != Dialect::Other && pside.dialect != Dialect::Other && !std::env::var("APITAP_SQL_OVERLAP").is_ok_and(|v| v == "0") && serial_cap().is_none() {
                let (pside_idx, rb_res) = tokio::join!(
                    key_indexed(pside, &names[1 - bi]),
                    key_range(bside, &names[bi]),
                );
                let rb = clamp_kr(rb_res?, where_bounds);
                let delay = probe_range_delay();
                let skip_probe_kr = !pside_idx
                    && delay.is_none()
                    && matches!(rb, Kr::Known(a, b) if (b as i128 - a as i128 + 1) <= build_budget() as i128);
                if skip_probe_kr {
                    if let Kr::Known(a, b) = rb {
                        range = Some((a, b));
                        if dbg() {
                            eprintln!("[sql] probe {} key {} unindexed; skipped MIN/MAX scan (using build range [{a}..{b}])", pside.name, names[1 - bi]);
                        }
                    }
                } else {
                    let dl = sql_deadline();
                    let mut task = AbortOnDrop(tokio::spawn(key_range_of(
                        pside.dialect,
                        pside.name.clone(),
                        pside.url.clone(),
                        pside.table.clone(),
                        names[1 - bi].clone(),
                        dl,
                    )));
                    let mut f: PendingKr<'_> = Box::pin(async move {
                        let r = (&mut task.0).await.map_err(|e| Error::Transfer(format!("sql: key range task: {e}")))?;
                        if let Some(d) = delay {
                            tokio::time::sleep(d).await;
                        }
                        r
                    });
                    match rb {
                        Kr::Known(_, _) if pside_idx && delay.is_none() => {
                            // Indexed probe key: MIN/MAX is a sub-2ms B-tree endpoint
                            // lookup. Resolving it immediately keeps `pending = None`,
                            // enabling `try_fused_join` on indexed cross-server joins.
                            let rp = f.await?;
                            *probe_parts.lock().unwrap_or_else(|e| e.into_inner()) = Some(rp.1.clone());
                            range = Some(match clamp_kr(intersect(rb, rp.0), where_bounds) {
                                Kr::Known(x, y) => (x, y),
                                _ => (1, 0),
                            });
                        }
                        Kr::Known(a, b) => {
                            if let std::task::Poll::Ready(rp) = futures::poll!(f.as_mut()) {
                                let rp = rp?;
                                *probe_parts.lock().unwrap_or_else(|e| e.into_inner()) = Some(rp.1.clone());
                                range = Some(match clamp_kr(intersect(rb, rp.0), where_bounds) {
                                    Kr::Known(x, y) => (x, y),
                                    _ => (1, 0),
                                });
                            } else {
                                range = Some((a, b));
                                pending = Some(f);
                            }
                        }
                        _ => {
                            let rp = f.await?;
                            *probe_parts.lock().unwrap_or_else(|e| e.into_inner()) = Some(rp.1);
                            let rp = clamp_kr(rp.0, where_bounds);
                            range = Some(match intersect(rb, rp) {
                                Kr::Known(x, y) => (x, y),
                                Kr::Empty => (1, 0),
                                Kr::Unknown => (i64::MIN, i64::MAX),
                            });
                        }
                    }
                    if dbg() {
                        eprintln!(
                            "[sql] build side range {rb:?} in {:.1}s{}",
                            t0.elapsed().as_secs_f64(),
                            if pending.is_some() { "; the probe side's range is still running, the build starts" } else { "" }
                        );
                    }
                }
            }
        }
    }
    if let (Some(k), None) = (p.keys, range) {
        let names = &key_names;
        let mut where_bounds = merge_key_bounds(
            key_bounds_from_conj(&p.sides[k[0].0].conj_src, &names[0]),
            key_bounds_from_conj(&p.sides[k[1].0].conj_src, &names[1]),
        );
        let mut empty_semi = false;
        for &(s, pos) in &k {
            match semi::narrowing_bounds(&p.sides[s], pos) {
                Some(Kr::Empty) => {
                    empty_semi = true;
                    break;
                }
                Some(Kr::Known(a, b)) => {
                    where_bounds = merge_key_bounds(where_bounds, Some((Some(a), Some(b))));
                }
                _ => {}
            }
        }
        if empty_semi || matches!(where_bounds, Some((Some(a), Some(b))) if a > b) {
            range = Some((1, 0));
        } else {
            let s0 = &p.sides[k[0].0];
            let s1 = &p.sides[k[1].0];
            let delay = probe_range_delay();
            let (ra, rb) = if delay.is_none() && (s0.dialect == Dialect::Other) != (s1.dialect == Dialect::Other) {
                let (mem_s, mem_n, srv_s, srv_n) = if s0.dialect == Dialect::Other {
                    (s0, &names[0], s1, &names[1])
                } else {
                    (s1, &names[1], s0, &names[0])
                };
                let rm = clamp_kr(key_range(mem_s, mem_n).await?, where_bounds);
                let skip_srv = matches!(rm, Kr::Empty)
                    || (matches!(rm, Kr::Known(a, b) if (b as i128 - a as i128 + 1) <= build_budget() as i128)
                        && !key_indexed(srv_s, srv_n).await);
                if skip_srv {
                    (rm, Kr::Unknown)
                } else {
                    (rm, key_range(srv_s, srv_n).await?)
                }
            } else {
                tokio::try_join!(key_range(s0, &names[0]), key_range(s1, &names[1]))?
            };
            range = Some(match clamp_kr(intersect(ra, rb), where_bounds) {
                Kr::Known(a, b) => (a, b),
                Kr::Empty => (1, 0),
                // Neither side has a server to ask: every key, split if needed.
                Kr::Unknown => (i64::MIN, i64::MAX),
            });
            if dbg() {
                eprintln!("[sql] key ranges {ra:?} ∩ {rb:?} = {range:?} in {:.1}s", t0.elapsed().as_secs_f64());
            }
        }
    }
    let empty_range = range.is_some_and(|(lo, hi)| lo > hi);
    // A star plan's dimensions, each read once into its map.
    let dims = match (&p.star, empty_range) {
        (Some(st), false) => star::load(st).await?,
        _ => Vec::new(),
    };
    if p.star.is_some() && dbg() {
        ledger::mark("dimensions", &[("dims", dims.iter().map(|d| d.bytes()).sum()), ("keys", semi::plan_bytes(&p))]);
    }
    crate::trim_heap();

    if let (Some(k), false) = (p.keys, empty_range) {
        // Idea 5c: the build runs per key range. One that outgrows the build
        // budget is abandoned and its range halved; every pass shares the
        // groups and accumulators, so the answer is one.
        let (lo, hi) = range.expect("a join has a key range");
        // The dimensions' maps are held through every pass.
        let budget = build_budget().saturating_sub(dims.iter().map(|d| d.bytes()).sum());
        // Groups per key range (`key_groups`): the answer so far.
        let mut kept: (Groups, Vec<Acc>, Vec<bool>) = (Groups::default(), Vec::new(), Vec::new());
        let pgroup = p.star.as_ref().is_some_and(|st| !st.pgroup.is_empty());
        // Unordered and unlimited, under `run_one_out`: each pass's rows go
        // straight to a stage table (TPC-H Q13 10g seed: 9.9M customers' groups
        // kept across the passes broke the group budget, and the query ran
        // again in 16 parts, each reading 69M orders).
        let stream = p.key_groups
            && p.order.is_empty()
            && p.limit.is_none()
            && p.star.as_ref().is_none_or(|st| st.late.is_empty())
            && PASS_SINK.try_with(|_| ()).is_ok();
        let mut todo = vec![(lo, hi)];
        // Asked once, when the build first splits.
        let mut grace: Option<bool> = None;
        let spill = std::cell::RefCell::new(Vec::new());
        let direct_slab = std::cell::RefCell::new(Vec::new());
        let mut passes = 0u32;
        let mut left_null_scanned = false;
        while let Some(mut rg) = todo.pop() {
            let rest = todo.clone();
            let first_unsplit = passes == 0 && rest.is_empty();
            let scan_null_key = preserve_build && !first_unsplit && !left_null_scanned;
            let ctx = PassCtx {
                p: &p,
                parts: &probe_parts,
                dims: &dims,
                k,
                names: &key_names,
                budget,
                t0,
                over: std::cell::Cell::new(0.0),
                rest: &rest,
                first_unsplit,
                scan_null_key,
                spill: &spill,
                grace: grace.unwrap_or(false),
                dmax: ledger::direct_max(),
                tail: std::cell::Cell::new(None),
                direct_slab: &direct_slab,
            };
            let done = join_pass(&ctx, &mut rg, &mut pending, &mut groups, &mut cgroups, &mut kb, &mut accs, &mut hit).await?;
            if done && scan_null_key {
                left_null_scanned = true;
            }
            // The keys a pass left (it stopped where its direct array ended):
            // the next pass, before the ranges already planned.
            if let Some(t) = ctx.tail.take() {
                if dbg() {
                    eprintln!("[sql] the pass stopped at {}: keys {}..{} go to the passes after it", t.0 - 1, t.0, t.1);
                }
                todo.push(t);
            }
            if p.key_groups {
                // This pass's groups are final: the rows the answer can
                // still use move to `kept`; the pass's memory goes.
                if done {
                    if pgroup {
                        groups = combine(&groups, std::mem::take(&mut cgroups))?;
                    }
                    let (g, a, h) = strip(&p, std::mem::take(&mut groups), std::mem::take(&mut accs), std::mem::take(&mut hit))?;
                    let (g, a, h) = collate(&p, g, a, h)?;
                    if stream {
                        let r = result(&p, &g, &a, Some(&h))?;
                        PASS_SINK.with(|w| -> Result<()> {
                            let mut w = w.borrow_mut();
                            w.get_or_insert_with(|| mem::Writer::new(r.schema.clone())).push(r.batch)
                        })?;
                    } else {
                        retain(&p, &g, &a, &h, &mut kept)?;
                    }
                } else {
                    (groups, accs, hit) = (Groups::default(), Vec::new(), Vec::new());
                    cgroups = Groups::default();
                }
                shared_sql_release_group();
            }
            if let Some(mut f) = pending.take() {
                // The pass stopped before the probe side's range arrived. A
                // range still running after a second is a full scan (a key
                // no index leads: TPC-H Q13's o_custkey, 69M MySQL rows, 30 s
                // of MIN/MAX); the next passes go on without it and narrow
                // when it comes.
                match tokio::time::timeout(std::time::Duration::from_secs(1), f.as_mut()).await {
                    Ok(r) => {
                        if let Kr::Known(x, y) = intersect(Kr::Known(rg.0, rg.1), r?.0) {
                            rg = (rg.0.max(x), y);
                        } else {
                            rg = (1, 0);
                        }
                    }
                    Err(_) => {
                        if dbg() {
                            eprintln!("[sql] the probe side's range is still running at {:.1}s: the passes go on without it", t0.elapsed().as_secs_f64());
                        }
                        pending = Some(f);
                    }
                }
            }
            let (a, b) = rg;
            match done {
                true => passes += 1,
                false if a > b => passes += 1,
                false if a < b
                    && p.sides[p.group_side].dialect == Dialect::Other
                    && !crate::ice_read::is_iceberg_url(&p.sides[p.group_side].url) =>
                {
                    // A build side with no server reads every row each pass
                    // (no BETWEEN to push): a narrower range would read and
                    // overflow again, about log2(span) times. Its groups
                    // count in the cost (under 3/4 of the share, beside the
                    // map): parts by a GROUP BY column shrink both, so that
                    // is tried first (GROUPS_OVER), unless the GROUP BY is
                    // the key itself (no column to part by but the key).
                    let parts = if p.key_groups { String::new() } else { format!(": {GROUPS_OVER}") };
                    return Err(bad(format!(
                        "the build side {} outgrew the build budget ({budget} B) and has no server to read it by key range{parts}; raise the memory limit",
                        p.sides[p.group_side].name
                    )));
                }
                false if a < b => {
                    // As many even key ranges as the projected cost needs at
                    // 60% of the budget each (halving re-read most of the
                    // range again when a build broke the budget early:
                    // TPC-H Q3 threw two builds away). The projection runs
                    // low: the parallel spans' highest key is ahead of the
                    // rows read (Q3 projected 162 MB of ~200), so a range
                    // sized at 85% broke the budget again. At least two.
                    let proj = ctx.over.get();
                    let span = b as i128 - a as i128 + 1;
                    // Under the grace spill at 40%: the ranges after the
                    // first read the disk, so one more costs a build's
                    // statement, and the first range's probe reads the whole
                    // side from its server with the pipes a smaller build
                    // leaves (TPC-H Q13 10g seed: ranges of 990K customers held
                    // 68 MiB and read 69M orders on 2 pipes in 70 s; of 550K,
                    // 38 MiB and 6 pipes, 47 s).
                    if grace.is_none() {
                        grace = Some(grace_wanted(&p, &key_names).await);
                    }
                    let share = if grace == Some(true) {
                        0.4
                    } else if groups.keys.len() >= 255 {
                        // Non-Direct4/Direct8 builds hold `pairs` + `Direct16`/`Hash` concurrently;
                        // 0.42 keeps the simultaneous peak ~20 MiB lower (<= 205 MiB cage gate!).
                        0.42
                    } else {
                        0.6
                    };
                    let mut n = ((proj / (share * budget.max(1) as f64)).ceil() as i128).clamp(2, 64).min(span);
                    // When the build has < 15 groups (Direct4: 2 keys/byte), < 255 groups (Direct8:
                    // 1 byte/key), or < 65535 groups (Direct16: 2 bytes/key, 0 pairs), split into
                    // ranges that each fit in-place direct addressing AND snap boundaries to Iceberg
                    // manifest file clusters so zero snapshot files straddle two passes (1.00x reads)!
                    let dmax = ledger::direct_max();
                    let low_mem_cage = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
                    let max_direct_span: Option<u64> = if !p.key_groups && !preserve_build && grace != Some(true) {
                        if low_mem_cage {
                            let bcap = dmax.min(budget / 4 * 3);
                            if groups.keys.len() < 15 {
                                // Direct4 (0.5 B/key) + 0-byte Arc-shared KeyGate: 100M keys = 47.7 MiB held,
                                // giving 10 passes = EXACT 1.00x scans on BOTH 20M-cluster probe and 100M-cluster build!
                                Some(((bcap as u128) * 3 / 2).max(1) as u64)
                            } else if groups.keys.len() < 255 {
                                Some(((bcap as u128) * 3 / 4).max(1) as u64)
                            } else if groups.keys.len() < 65535 {
                                // Direct16 (2 B/key) + 0-byte Arc-shared KeyGate + build tight_mem reserve:
                                // 40M keys = 76.3 MiB held (25 passes, <= 190 MiB peak RSS!).
                                let d16_lim = budget.min(dmax.saturating_mul(5) / 4);
                                Some((d16_lim / 2).max(1))
                            } else {
                                None
                            }
                        } else if groups.keys.len() < 15 {
                            Some(((dmax.min(budget / 4 * 3) as u128) * 3 / 2).max(1) as u64)
                        } else if groups.keys.len() < 255 {
                            Some(((dmax.min(budget / 4 * 3) as u128) * 9 / 10).max(1) as u64)
                        } else if groups.keys.len() < 65535 {
                            let d16_lim = budget.min(dmax.saturating_mul(5) / 4);
                            Some((d16_lim / 2).max(1))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some(target) = max_direct_span {
                        let n_dir = ((span as u128).div_ceil(target as u128)).clamp(2, 64) as i128;
                        if n_dir < n {
                            n = n_dir;
                        }
                    }
                    let snapped = if let Some(target) = max_direct_span {
                        let ps = p.agg_side;
                        let pcol_n = &key_names[k.iter().position(|x| x.0 == ps).expect("both sides keyed")];
                        let bs = p.group_side;
                        let bcol_n = &key_names[k.iter().position(|x| x.0 == bs).expect("both sides keyed")];
                        let p_ice = crate::ice_read::is_iceberg_url(&p.sides[ps].url);
                        let b_ice = crate::ice_read::is_iceberg_url(&p.sides[bs].url);
                        let psnap = if p_ice {
                            crate::ice_read::snap_pass_ranges(&p.sides[ps].url, &p.sides[ps].table, pcol_n, a, b, target).await
                        } else {
                            None
                        };
                        let bsnap = if b_ice {
                            crate::ice_read::snap_pass_ranges(&p.sides[bs].url, &p.sides[bs].table, bcol_n, a, b, target).await
                        } else {
                            None
                        };
                        match (psnap, bsnap) {
                            (Some(pr), Some(br)) if br.len() >= 2 && br.len() <= pr.len() => Some(br),
                            (Some(pr), _) => Some(pr),
                            (None, Some(br)) => Some(br),
                            (None, None) => None,
                        }
                    } else {
                        None
                    };
                    if let Some(ranges) = snapped.filter(|r| r.len() >= 2 && r.len() <= 64) {
                        if dbg() {
                            eprintln!("[sql] build of {a}..{b} past {budget} B (whole range ~{} B): {} manifest-snapped ranges", proj as u64, ranges.len());
                        }
                        for (x, y) in ranges.into_iter().rev() {
                            todo.push((x, y));
                        }
                    } else {
                        if dbg() {
                            eprintln!("[sql] build of {a}..{b} past {budget} B (whole range ~{} B): {n} ranges", proj as u64);
                        }
                        for i in (0..n).rev() {
                            let x = a as i128 + span * i / n;
                            let y = a as i128 + span * (i + 1) / n - 1;
                            todo.push((x as i64, y as i64));
                        }
                    }
                }
                false => {
                    return Err(bad(format!(
                        "the build rows of one key ({a}) exceed the build budget ({budget} B)"
                    )))
                }
            }
        }
        if dbg() {
            eprintln!("[sql] join done in {passes} pass(es)");
        }
        let _ = BUILD_CACHE.try_with(|x| {
            let mut x = x.borrow_mut();
            if !x.0 {
                x.1 = None;
            }
        });
        if p.key_groups {
            (groups, accs, hit) = kept;
            shared_sql_release_group();
        } else if pgroup {
            groups = combine(&groups, std::mem::take(&mut cgroups))?;
            shared_sql_release_group();
        }
    } else if p.keys.is_none() {
        if try_fused_pg_agg(&p, t0, &mut groups, &mut accs).await? {
            // Fused single-table PG wire aggregator populated `groups` and `accs`.
        } else {
        // One table: group and aggregate as it streams.
        let s = p.group_side;
        let tys = side_tys(&p.sides[s]);
        // The groups seen lately, matched on their encoded key before the
        // map is asked (a GROUP BY of a few groups asks it a few times).
        let mut seen: Vec<(Vec<u8>, usize)> = Vec::new();
        // A plain SELECT … LIMIT n with no ORDER BY (`stage`): any n rows are
        // the answer, so the read stops at the n-th row that passes the
        // WHERE (W1 round P, L1: `SELECT a, b FROM lineitem LIMIT 5` grouped
        // the whole table and was refused past the group budget).
        let enough = ROWS_ENOUGH.try_with(|n| *n).ok().filter(|_| p.sides.len() == 1 && p.star.is_none());
        let mut taken = 0usize;
        // A plain SELECT … ORDER BY … LIMIT n (the rewrite's groups are rows,
        // `GROUPS_EXACT`): only the first n groups by the ORDER BY can be in
        // the answer, so past 2n they are cut back to n as the read streams
        // (W1 round P, L8): memory is n rows, not the table. Under a text key
        // whose order is not byte order the cut cannot be checked (`order`):
        // those keep every row and are refused by name past the budget.
        let top = p
            .limit
            .filter(|_| GROUPS_EXACT.try_with(|_| ()).is_ok() && !p.order.is_empty() && p.sides.len() == 1 && p.star.is_none() && p.keys.is_none());
        let guarded = order_guarded(&p);
        // Up front: n rows' groups priced from the schema (fixed widths as
        // they encode, text at a modest 32 B guess, the group's accumulators
        // and index), and the read's pipes with them (round P, p13; QA L8j2:
        // LIMIT 200K at 256 MiB held 217 MiB anon beside 8 pipes, and was
        // OOM-killed with APITAP_DEBUG). Between cuts the kept set holds up
        // to 2n rows (`tb`, counted); at a cut's peak, resident: those rows
        // at twice their count (their arrays and index grow by doubling),
        // the sort's values and row lists for each, and the n rows' copy.
        // The pipes get what that leaves (`read_pipes_for`), so a larger
        // cage reads with more; when not even one pipe fits, the LIMIT is
        // refused before the read, by name. One that slips past the guess
        // is refused by the same words as it streams.
        let mut tb = group_budget();
        let mut parallel = None;
        // The kept set's reservation (rows, key bytes), and its spare.
        let mut reserve: Option<(usize, usize)> = None;
        // A growth past the row estimate still to come (p18).
        let mut grow: Option<TopGrow> = None;
        if let Some(n) = top.filter(|_| !guarded) {
            let side = &p.sides[s];
            let kind = |g: usize| side.schema.get(side.read.get(g).copied().unwrap_or(usize::MAX)).map(|f| f.kind);
            let text = |g: usize| matches!(kind(g), Some(ArrowKind::Utf8) | Some(ArrowKind::Binary));
            let kinds: Vec<Option<ArrowKind>> = p.groups.iter().map(|&g| kind(g)).collect();
            let order_text: Vec<bool> =
                p.order.iter().map(|&(c, _)| matches!(&p.out[c].1, OutCol::Group(g) if text(p.groups[*g]))).collect();
            // A LIMIT past the table's rows keeps the table: reserved at the
            // server's row estimate (a quarter over, and a little), not at n
            // (architect, p16: LIMIT 500000 over 1K rows must answer, and
            // its reservation must not be resident). The estimate sizes the
            // first reservation only (p18, QA finding 4: 4000x-stale
            // statistics refused at 512 MiB what fresh ones answer): the
            // plan is admitted on the full n when that fits, and the kept
            // set grows once to n if the rows pass the estimate.
            let rows_est = row_estimate(&side.url, &side.table).await;
            let n_eff = topn_n_eff(n, rows_est);
            let (est, peak, key) = topn_price(&kinds, na, &order_text, n_eff as u64);
            let (est_full, peak_full, _) = topn_price(&kinds, na, &order_text, n as u64);
            tb = est.saturating_mul(2).max(1 << 20);
            let n2 = 2 * n_eff as u64;
            reserve = Some((n_eff, key as usize));
            let mut full_ok = n_eff >= n;
            let mut share_seen = 0u64;
            match crate::pipeline::mem_limit_bytes() {
                Some(m) => {
                    // The transaction cap's rule (round P p14, architect): the
                    // kept rows and the pipes share 7/8 of what the cage leaves
                    // past this process's measured anonymous memory (allocator
                    // slack, the kernel's socket buffers and page tables are
                    // charged to the cage too). Without it the plan filled the
                    // cage: 116 MiB priced + 5 pipes in 139 = 255 of 256, anon
                    // up to 230 MiB.
                    let floor = semi::anon_bytes().unwrap_or(0);
                    let (share, room) = topn_room(m, floor, peak);
                    let (_, room_full) = topn_room(m, floor, peak_full);
                    share_seen = share;
                    let one = crate::pipeline::READ_PIPE;
                    if room < one {
                        return Err(bad(format!(
                            "ORDER BY … LIMIT {n}: keeping the first {n} rows as the read streams holds about {} MiB at its \
                             peak (up to {n2} candidate rows, their sort and the kept copy), and the read needs {} MiB beside \
                             it: past this statement's share of the memory limit ({} MiB = 7/8 of ({} MiB limit - {} MiB \
                             this process holds)). Refused before reading; ask for fewer rows, or give the process more memory",
                            peak >> 20,
                            one >> 20,
                            share >> 20,
                            m >> 20,
                            floor >> 20
                        )));
                    }
                    // Full n admitted: the read takes the pipes it leaves, so
                    // a growth past the estimate always fits.
                    full_ok = room_full >= one;
                    parallel = Some(topn_pipes(if full_ok { room_full } else { room }));
                    if dbg() {
                        eprintln!(
                            "[sql] top {n}: kept rows priced {} MiB at a cut's peak ({} MiB counted between cuts; reserved for {n_eff} \
                             of {n}, full n {} MiB {}); {} pipe(s)",
                            peak >> 20,
                            tb >> 20,
                            peak_full >> 20,
                            if full_ok { "admitted" } else { "not admitted" },
                            parallel.unwrap_or(1)
                        );
                    }
                }
                None if est_full > group_budget() && est > group_budget() => {
                    return Err(bad(format!(
                        "ORDER BY … LIMIT {n}: the first {n} rows would hold about {est} B, past the memory budget ({} B); ask for fewer rows",
                        group_budget()
                    )));
                }
                None => full_ok = est_full <= group_budget(),
            }
            if n_eff < n {
                grow = Some(TopGrow {
                    n_eff,
                    key: key as usize,
                    full_ok,
                    tb_full: est_full.saturating_mul(2).max(1 << 20),
                    peak_full,
                    share: share_seen,
                    rows_est,
                });
            }
        }
        let mut skip_empty = false;
        let mut s_extra: Option<String> = None;
        let mut s_gates: Vec<Arc<KeyGate>> = Vec::new();
        let mut s_hint: Option<(String, i64, i64)> = None;
        if top.is_none() && enough.is_none() && !p.sides[s].semis.is_empty() {
            s_gates = semi::narrowing_gates(&p.sides[s]);
            let mut bcols: Vec<usize> = p.sides[s]
                .semis
                .iter()
                .filter(|n| !n.anti && !n.not_in && n.cmp.is_none())
                .map(|n| n.col)
                .collect();
            bcols.sort_unstable();
            bcols.dedup();
            let mut bpreds = Vec::new();
            for cpos in bcols {
                match semi::narrowing_bounds(&p.sides[s], cpos) {
                    Some(Kr::Empty) => {
                        skip_empty = true;
                        break;
                    }
                    Some(Kr::Known(a, b)) if p.sides[s].dialect != Dialect::Other => {
                        let cname = &p.sides[s].schema[p.sides[s].read[cpos]].name;
                        bpreds.push(format!("{} BETWEEN {a} AND {b}", quote(p.sides[s].dialect, cname)));
                        if p.sides[s].dialect == Dialect::My && s_hint.is_none() {
                            s_hint = Some((cname.clone(), a, b));
                        }
                    }
                    Some(Kr::Known(a, b)) if crate::ice_read::is_iceberg_url(&p.sides[s].url) => {
                        let cname = &p.sides[s].schema[p.sides[s].read[cpos]].name;
                        match &mut s_hint {
                            Some((cur_c, cur_a, cur_b)) if cur_c.eq_ignore_ascii_case(cname) => {
                                *cur_a = (*cur_a).max(a);
                                *cur_b = (*cur_b).min(b);
                                if *cur_a > *cur_b {
                                    skip_empty = true;
                                    break;
                                }
                            }
                            Some((_, cur_a, cur_b)) => {
                                if (b as i128 - a as i128) < (*cur_b as i128 - *cur_a as i128) {
                                    s_hint = Some((cname.clone(), a, b));
                                }
                            }
                            None => s_hint = Some((cname.clone(), a, b)),
                        }
                    }
                    _ => {}
                }
            }
            bpreds.extend(semi::sparse_in_clauses(&p.sides[s]));
            if !bpreds.is_empty() {
                s_extra = Some(bpreds.join(" AND "));
            }
            if !s_gates.is_empty() && parallel.is_none() {
                let held = semi::held_bytes().unwrap_or(0) + s_gates.iter().map(|g| g.bytes()).sum::<u64>();
                let dens = gate_density(&s_gates);
                let mut np = crate::pipeline::mem_limit_bytes().map(|m| {
                    let avail = m.saturating_sub(held + ledger::probe_headroom());
                    if dens <= 0.25 {
                        crate::pipeline::fit(SERVER_SCAN_PIPES, Some(1 << 20), Some(avail), &crate::pipeline::PipeCost::READ).pipes
                    } else {
                        crate::read_impl::read_pipes_for(avail)
                    }
                });
                if let Some(c) = crate::pipeline::cpu_limit_cores() {
                    let cap = probe_pipe_cap(c, &p.sides[s], held, dens);
                    np = Some(np.map_or(cap, |x| x.min(cap)));
                }
                if dens <= 0.25 && held <= ledger::held_thresholds()[4] {
                    np = np.map(|n| n.max(PROBE_MIN_PIPES));
                }
                parallel = np.map(|n| n.clamp(1, SERVER_SCAN_PIPES));
            }
        }
        if !skip_empty
            && crate::ice_read::is_iceberg_url(&p.sides[s].url)
            && !p.sides[s].conj_src.is_empty()
        {
            for f in &p.sides[s].schema {
                if !matches!(f.kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64) {
                    continue;
                }
                match key_bounds_from_conj(&p.sides[s].conj_src, &f.name) {
                    None => {
                        skip_empty = true;
                        break;
                    }
                    Some((lo_opt, hi_opt)) if lo_opt.is_some() || hi_opt.is_some() => {
                        let a = lo_opt.unwrap_or(i64::MIN);
                        let b = hi_opt.unwrap_or(i64::MAX);
                        match &mut s_hint {
                            Some((cur_c, cur_a, cur_b)) if cur_c.eq_ignore_ascii_case(&f.name) => {
                                *cur_a = (*cur_a).max(a);
                                *cur_b = (*cur_b).min(b);
                                if *cur_a > *cur_b {
                                    skip_empty = true;
                                    break;
                                }
                            }
                            Some((_, cur_a, cur_b)) => {
                                if (b as i128 - a as i128) < (*cur_b as i128 - *cur_a as i128) {
                                    s_hint = Some((f.name.clone(), a, b));
                                }
                            }
                            None => s_hint = Some((f.name.clone(), a, b)),
                        }
                    }
                    _ => {}
                }
            }
        }
        fn expr_is_only_int_range_on(e: &Expr, col: &str) -> bool {
            fn strip(mut e: &Expr) -> &Expr {
                while let Expr::Nested(inner) = e { e = inner; }
                e
            }
            fn mcol(e: &Expr, col: &str) -> bool {
                match strip(e) {
                    Expr::Identifier(id) => id.value.eq_ignore_ascii_case(col),
                    Expr::CompoundIdentifier(parts) => parts.last().is_some_and(|id| id.value.eq_ignore_ascii_case(col)),
                    _ => false,
                }
            }
            fn is_int(e: &Expr) -> bool {
                match strip(e) {
                    Expr::Value(v) => matches!(&v.value, Value::Number(s, _) if s.parse::<i64>().is_ok()),
                    Expr::UnaryOp { op: UnaryOperator::Minus | UnaryOperator::Plus, expr } => is_int(expr),
                    _ => false,
                }
            }
            match strip(e) {
                Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
                    expr_is_only_int_range_on(left, col) && expr_is_only_int_range_on(right, col)
                }
                Expr::BinaryOp { left, op, right } => {
                    matches!(op, BinaryOperator::Eq | BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq)
                        && ((mcol(left, col) && is_int(right)) || (mcol(right, col) && is_int(left)))
                }
                Expr::Between { expr, negated: false, low, high } => {
                    mcol(expr, col) && is_int(low) && is_int(high)
                }
                _ => false,
            }
        }
        let local_enforced_by_ice_hint = !skip_empty
            && p.sides.len() == 1
            && p.star.is_none()
            && p.sides[s].semis.is_empty()
            && p.sides[s].virt.is_empty()
            && p.sides[s].flags.is_empty()
            && p.sides[s].lookups.is_empty()
            && !p.sides[s].whole
            && crate::ice_read::is_iceberg_url(&p.sides[s].url)
            && !p.sides[s].conj_src.is_empty()
            && s_hint.as_ref().is_some_and(|(hcol, _, _)| {
                p.sides[s].conj_src.iter().all(|c| expr_is_only_int_range_on(c, hcol))
            });
        let mut h = if skip_empty {
            None
        } else {
            let mut omit_pos: Option<usize> = None;
            if local_enforced_by_ice_hint && p.groups.is_empty() && s_gates.is_empty() {
                if let Some((hcol, _, _)) = &s_hint {
                    if let Some(pos) = p.sides[s].read.iter().position(|&c| p.sides[s].schema[c].name.eq_ignore_ascii_case(hcol)) {
                        fn vexpr_uses(e: &VExpr, pos: usize) -> bool {
                            match e {
                                VExpr::Col(i, _) => *i == pos,
                                VExpr::Int(_) | VExpr::Dec(_, _) | VExpr::Float(_) => false,
                                VExpr::Neg(a) | VExpr::Cast(a, _) | VExpr::Scaled(a, _) => vexpr_uses(a, pos),
                                VExpr::Bin(a, _, b) => vexpr_uses(a, pos) || vexpr_uses(b, pos),
                                VExpr::Case { .. } | VExpr::CaseB { .. } => true,
                            }
                        }
                        let used = p.aggs.iter().any(|a| a.arg.as_ref().is_some_and(|e| vexpr_uses(e, pos)));
                        if !used {
                            omit_pos = Some(pos);
                        }
                    }
                }
            }
            if let Some(pos) = omit_pos {
                fn shift_vexpr(e: &mut VExpr, removed: usize) {
                    match e {
                        VExpr::Col(i, _) => {
                            if *i > removed {
                                *i -= 1;
                            }
                        }
                        VExpr::Neg(a) | VExpr::Cast(a, _) | VExpr::Scaled(a, _) => shift_vexpr(a, removed),
                        VExpr::Bin(a, _, b) => {
                            shift_vexpr(a, removed);
                            shift_vexpr(b, removed);
                        }
                        _ => {}
                    }
                }
                p.sides[s].read.remove(pos);
                for a in &mut p.aggs {
                    if let Some(arg) = a.arg.as_mut() {
                        shift_vexpr(arg, pos);
                    }
                }
            }
            Some(open_gated_hint_ex(&p.sides[s], s_extra, parallel, None, s_gates, s_hint, enough.is_some(), 0).await?)
        };
        let cut_at = top.filter(|_| !guarded);
        let mut spare = Groups::default();
        let mut spare_accs: Vec<Acc> = Vec::new();
        if let (Some(n), Some((ne, key))) = (top.filter(|_| !guarded), reserve) {
            let c = 2 * ne.max(64) + 1;
            groups = Groups::with_capacity(c, key);
            accs = Vec::with_capacity(c * na);
            if 2 * n.max(64) < c {
                spare = Groups::with_capacity(n.max(64), key);
                spare_accs = Vec::with_capacity(n.max(64) * na);
            }
        }
        let mut gids: Vec<u32> = Vec::new();
        let mut lut2: [(u16, u32); 16] = [(0, u32::MAX); 16];
        let mut lut2_len: usize = 0;
        let has_txt_agg = p.aggs.iter().any(|a| a.txt.is_some());
        'read: while let Some(b) = match h.as_mut() {
            Some(rd) => rd.recv().await?,
            None => None,
        } {
            // The rows passed the estimate and their bytes the reservation's
            // counted cap: grow (p18) before the cap's checks below refuse.
            if let Some(n) = top.filter(|_| {
                !guarded
                    && grow.as_ref().is_some_and(|g| groups.keys.len() > g.n_eff)
                    && groups_bytes(&groups, accs.len(), 0) > tb
            }) {
                let g = grow.take().expect("checked");
                tb = topn_grow(&p, n, &g, groups.keys.len(), &mut groups, &mut accs, &mut spare, &mut spare_accs)?;
            }
            if let Some(n) = top.filter(|_| !guarded) {
                let len = groups.keys.len();
                if len > 2 * n.max(64) || (len > n && groups_bytes(&groups, accs.len(), 0) > tb) {
                    topn_cut(&p, &mut groups, &mut accs, &mut spare, &mut spare_accs)?;
                    seen.clear();
                    let held = groups_bytes(&groups, accs.len(), 0);
                    if held > tb {
                        // Not GROUPS_OVER: answering in parts would not shrink it.
                        return Err(bad(format!(
                            "ORDER BY … LIMIT {n}: the first {n} rows alone hold {held} B, past the memory budget ({tb} B); \
                             ask for fewer rows"
                        )));
                    }
                }
            }
            // Short of n rows and past the budget already: the first n rows
            // alone cannot fit (named, not GROUPS_OVER: parts would not help).
            if let Some(n) = top.filter(|&n| !guarded && groups.keys.len() <= n) {
                let held = groups_bytes(&groups, accs.len(), 0);
                if held > tb {
                    return Err(bad(format!(
                        "ORDER BY … LIMIT {n}: {} rows already hold {held} B, past the memory budget ({tb} B), before the first \
                         {n}; ask for fewer rows",
                        groups.keys.len()
                    )));
                }
            }
            // A streaming top-N is bounded by its cuts against `tb` (its own
            // priced budget, above); every other read by the group budget.
            if top.is_none() || guarded {
                // A guarded top-N past the group budget falls to the parts
                // path when it has a column to part by (`part_group`): its
                // refusal keeps the GROUPS_OVER marker `run_one` answers in
                // parts on (p11 did; p12's clean message dropped it, and QA's
                // G4/G5/G7 — an ICU key beside a unique integer id, G7 with
                // statistics too stale for the up-front check — were refused
                // after the read instead of answered; round P p13).
                let parts = (0..p.groups.len()).any(|g| part_group(&p, g));
                groups_check(&groups, accs.len(), 0).map_err(|e| match top {
                    Some(n) if guarded => {
                        let (c, coll) = guarded_key(&p);
                        bad(format!(
                            "ORDER BY {c} … LIMIT {n}: the column's collation {coll} does not order by bytes, so the first rows \
                             cannot be kept as the read streams and every row would be held: {} rows so far hold {} MiB, past the \
                             memory budget ({} MiB). Order under a byte collation in the source (Postgres: COLLATE \"C\" in a view; \
                             MySQL: a _bin collation or BINARY), or by a column that is not text{}",
                            groups.keys.len(),
                            groups_bytes(&groups, accs.len(), 0) >> 20,
                            group_budget() >> 20,
                            // The marker `run_one` answers in parts on, and
                            // that `parts` names in its own refusal.
                            if parts { format!(" [{GROUPS_OVER}]") } else { String::new() }
                        ))
                    }
                    _ => e,
                })?;
            }
            let (epool, fast_args) = FastArg::bind_all(&p.aggs, &b, true);
            let has_local = (!local_enforced_by_ice_hint && !p.sides[s].local.is_empty()) || !p.sides[s].semis.is_empty();
            if top.is_none() && enough.is_none() && !has_txt_agg && !has_local {
                if b.rows > 0 && p.groups.is_empty() {
                    if groups.keys.is_empty() {
                        groups.id(&[])?;
                    }
                    if accs.len() < na {
                        accs.resize(na, Acc::None);
                    }
                    fold_col_global(&p.aggs, &fast_args, &epool, &b, &mut accs)?;
                    if let Some(rd) = h.as_ref() {
                        rd.recycle(b);
                    }
                    continue 'read;
                }
                if b.rows > 0 && !p.groups.is_empty() {
                    gids.clear();
                    gids.reserve(b.rows);
                    let mut fast_2b = false;
                    if p.groups.len() == 2 {
                        if let (
                            FinishedCol::Utf8 { validity: None, offsets: o0, data: d0 },
                            FinishedCol::Utf8 { validity: None, offsets: o1, data: d1 },
                        ) = (&b.cols[p.groups[0]], &b.cols[p.groups[1]])
                        {
                            fast_2b = true;
                            for r in 0..b.rows {
                                let (a0, b0) = (o0[r] as usize, o0[r + 1] as usize);
                                let (a1, b1) = (o1[r] as usize, o1[r + 1] as usize);
                                if b0 - a0 == 1 && b1 - a1 == 1 {
                                    let pair = ((d0[a0] as u16) << 8) | (d1[a1] as u16);
                                    let mut found = u32::MAX;
                                    for &(pk, pg) in &lut2[..lut2_len] {
                                        if pk == pair {
                                            found = pg;
                                            break;
                                        }
                                    }
                                    if found != u32::MAX {
                                        gids.push(found);
                                    } else {
                                        kb.clear();
                                        kb.extend_from_slice(&[5, 1, 0, 0, 0, d0[a0], 5, 1, 0, 0, 0, d1[a1]]);
                                        let g = groups.id(&kb)?;
                                        if lut2_len < lut2.len() {
                                            lut2[lut2_len] = (pair, g);
                                            lut2_len += 1;
                                        }
                                        gids.push(g);
                                    }
                                } else {
                                    kb.clear();
                                    encode_group(&b.cols[p.groups[0]], r, &mut kb);
                                    encode_group(&b.cols[p.groups[1]], r, &mut kb);
                                    let g = groups.id(&kb)?;
                                    gids.push(g);
                                }
                            }
                        }
                    }
                    if !fast_2b {
                        for r in 0..b.rows {
                            kb.clear();
                            for &g in &p.groups {
                                encode_group(&b.cols[g], r, &mut kb);
                            }
                            let g = match seen.iter().find(|x| x.0 == kb) {
                                Some(x) => x.1 as u32,
                                None => {
                                    let g = groups.id(&kb)?;
                                    if seen.len() < 64 {
                                        seen.push((kb.clone(), g as usize));
                                    }
                                    g
                                }
                            };
                            gids.push(g);
                        }
                    }
                    let ng = groups.keys.len();
                    if accs.len() < ng * na {
                        accs.resize(ng * na, Acc::None);
                    }
                    fold_col_grouped(&p.aggs, &fast_args, &epool, &b, &gids, &mut accs)?;
                    if let Some(rd) = h.as_ref() {
                        rd.recycle(b);
                    }
                    continue 'read;
                }
            }
            for r in 0..b.rows {
                if has_local && !local_ok(&p.sides[s], &tys, &b, r) {
                    continue;
                }
                if enough.is_some_and(|n| taken >= n) {
                    break 'read;
                }
                taken += 1;
                kb.clear();
                for &g in &p.groups {
                    encode_group(&b.cols[g], r, &mut kb);
                }
                // The cut at 2n checked a row at a time (p16): a batch of
                // narrow rows can hold 100K+ of them, and past the reserved
                // room the kept set would reallocate.
                if let Some(n) = cut_at.filter(|_| grow.as_ref().is_some_and(|g| groups.keys.len() >= 2 * g.n_eff.max(64))) {
                    let g = grow.take().expect("checked");
                    tb = topn_grow(&p, n, &g, groups.keys.len(), &mut groups, &mut accs, &mut spare, &mut spare_accs)?;
                }
                if let Some(n) = cut_at {
                    if groups.keys.len() >= 2 * n.max(64) {
                        topn_cut(&p, &mut groups, &mut accs, &mut spare, &mut spare_accs)?;
                        seen.clear();
                    }
                }
                let g = match seen.iter().find(|x| x.0 == kb) {
                    Some(x) => x.1,
                    None => {
                        let g = groups.id(&kb)? as usize;
                        if seen.len() < 64 {
                            seen.push((kb.clone(), g));
                        }
                        g
                    }
                };
                if accs.len() < (g + 1) * na {
                    accs.resize((g + 1) * na, Acc::None);
                }
                for (i, (a, fa)) in p.aggs.iter().zip(&fast_args).enumerate() {
                    match a.txt {
                        Some(pad) => fold_text(&mut accs[g * na + i], a.f, pad, text_at(a, &b, r)?)?,
                        None => fold(&mut accs[g * na + i], a.f, a.ty, fa.at(a, &b, &epool, r)?)?,
                    }
                }
            }
            if let Some(rd) = h.as_ref() {
                rd.recycle(b);
            }
        }
        }
    }
    // A star plan's check fields leave the group keys (per pass already when
    // the groups are a pass's own).
    if !p.key_groups {
        let (g, a, h) = strip(&p, std::mem::take(&mut groups), std::mem::take(&mut accs), std::mem::take(&mut hit))?;
        (groups, accs, hit) = collate(&p, g, a, h)?;
    }
    // A star plan's late GROUP BY columns, for the answer's rows only.
    if let Some(st) = p.star.as_ref().filter(|st| !st.late.is_empty()) {
        let rows: Vec<usize> = if p.limit.is_some() && !order_guarded(&p) {
            order_rows(&p, &groups, &accs, Some(&hit), true)?
        } else {
            (0..groups.keys.len()).filter(|&g| hit.get(g) == Some(&true)).collect()
        };
        (groups, accs, hit) = star::read_late(st, std::mem::take(&mut groups), std::mem::take(&mut accs), na, &rows).await?;
        if dbg() {
            eprintln!("[sql] late columns read for {} row(s) in {:.1}s", rows.len(), t0.elapsed().as_secs_f64());
        }
    }
    // A global aggregate over no rows is one row (COUNT 0, SUM NULL).
    let mut keep = p.keys.is_some().then_some(hit.as_slice());
    let no_groups = p.groups.is_empty() && p.star.as_ref().is_none_or(|st| st.gpos.is_empty());
    if no_groups && keep.is_none_or(|h| !h.iter().any(|&x| x)) && (keep.is_some() || groups.keys.is_empty()) {
        // A global aggregate over no (matched) rows: one row of empty
        // accumulators (COUNT 0, SUM NULL).
        groups = Groups::default();
        groups.id(&[])?;
        accs = vec![Acc::None; na];
        keep = None;
    }
    if dbg() {
        ledger::mark(
            "finalize",
            &[("groups", groups_bytes(&groups, 0, 0)), ("accs", (accs.len() * std::mem::size_of::<Acc>()) as u64), ("keys", semi::plan_bytes(&p))],
        );
    }
    let res = result(&p, &groups, &accs, keep)?;
    if dbg() {
        eprintln!("[sql] done: {} rows in {:.1}s", res.batch.rows, t0.elapsed().as_secs_f64());
    }
    Ok(res)
}

/// Decode one group-key field back to its column value.
/// Field `n` of an encoded key, without collecting the others.
#[inline]
fn nth_field(key: &[u8], n: usize) -> Option<(u8, &[u8])> {
    let mut i = 0;
    let mut at = 0;
    while i < key.len() {
        let tag = key[i];
        i += 1;
        let (lo, hi) = if tag == 0 {
            (i, i)
        } else {
            let len = u32::from_le_bytes(key.get(i..i + 4)?.try_into().ok()?) as usize;
            i += 4;
            (i, i + len)
        };
        if at == n {
            return Some((tag, key.get(lo..hi)?));
        }
        i = hi;
        at += 1;
    }
    None
}

/// A numeric literal of a HAVING (`-` allowed, parentheses too).
fn number_lit(e: &Expr) -> Option<VExpr> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => number(n).ok(),
            _ => None,
        },
        Expr::Nested(x) => number_lit(x),
        Expr::UnaryOp { op: sqlparser::ast::UnaryOperator::Minus, expr } => match number_lit(expr)? {
            VExpr::Int(i) => Some(VExpr::Int(-i)),
            VExpr::Dec(v, s) => Some(VExpr::Dec(-v, s)),
            VExpr::Float(f) => Some(VExpr::Float(-f)),
            _ => None,
        },
        _ => None,
    }
}

/// One HAVING conjunct on a group's accumulator: exact for integer and
/// decimal aggregates, by floats for the rest; NULL fails.
fn having_ok(acc: &Acc, ag: &Agg, op: star::Op, v: &VExpr) -> bool {
    use std::cmp::Ordering as O;
    let (lv, ls) = match v {
        VExpr::Int(i) => (Some(i128::from(*i)), 0i8),
        VExpr::Dec(m, s) => (Some(*m), *s),
        _ => (None, 0),
    };
    let fl = match v {
        VExpr::Int(i) => *i as f64,
        VExpr::Dec(m, s) => *m as f64 / pow10f(*s),
        VExpr::Float(f) => *f,
        _ => return false,
    };
    let ord = match *acc {
        Acc::None if matches!(ag.f, AggFn::Count | AggFn::CountStar) => lv.and_then(|l| dec_cmp(0, 0, l, ls)).or_else(|| 0f64.partial_cmp(&fl)),
        Acc::None => None,
        Acc::I(x) => lv.and_then(|l| dec_cmp(i128::from(x), 0, l, ls)).or_else(|| (x as f64).partial_cmp(&fl)),
        Acc::N(n) => lv.and_then(|l| dec_cmp(i128::from(n), 0, l, ls)).or_else(|| (n as f64).partial_cmp(&fl)),
        Acc::D(x) => {
            let sc = match ag.ty {
                Some(Ty::Dec(s)) => s,
                _ => 0,
            };
            lv.and_then(|l| dec_cmp(x, sc, l, ls)).or_else(|| (x as f64 / pow10f(sc)).partial_cmp(&fl))
        }
        Acc::F(x) => x.partial_cmp(&fl),
        Acc::Avg(s, n) => (s / n as f64).partial_cmp(&fl),
        Acc::AvgD(s, n) => avgd_f64(s, n, ag.ty).partial_cmp(&fl),
        // Refused at plan time.
        Acc::T(_) => None,
    };
    let Some(ord) = ord else { return false };
    match op {
        star::Op::Eq => ord == O::Equal,
        star::Op::Ne => ord != O::Equal,
        star::Op::Lt => ord == O::Less,
        star::Op::Le => ord != O::Greater,
        star::Op::Gt => ord == O::Greater,
        star::Op::Ge => ord != O::Less,
    }
}

/// Field `at` of a group key, without listing the others.
fn group_field(key: &[u8], at: usize) -> (u8, &[u8]) {
    let mut i = 0;
    let mut f = 0;
    while i < key.len() {
        let tag = key[i];
        i += 1;
        let n = if tag == 0 { 0 } else {
            let n = u32::from_le_bytes(key[i..i + 4].try_into().expect("4 bytes")) as usize;
            i += 4;
            n
        };
        if f == at {
            return (tag, &key[i..i + n]);
        }
        i += n;
        f += 1;
    }
    (0, &key[0..0])
}

fn group_fields_into<'a>(key: &'a [u8], out: &mut Vec<(u8, &'a [u8])>) {
    out.clear();
    let mut i = 0;
    while i < key.len() {
        let tag = key[i];
        i += 1;
        if tag == 0 {
            out.push((0, &key[i..i]));
            continue;
        }
        let n = u32::from_le_bytes(key[i..i + 4].try_into().expect("4 bytes")) as usize;
        i += 4;
        out.push((tag, &key[i..i + n]));
        i += n;
    }
}

fn group_fields(key: &[u8]) -> Vec<(u8, &[u8])> {
    let mut out = Vec::new();
    group_fields_into(key, &mut out);
    out
}

struct ColOut {
    valid: Vec<bool>,
    i64s: Vec<i64>,
    f64s: Vec<f64>,
    d128: Vec<i128>,
    strs: Vec<Vec<u8>>,
}

fn bitmap(v: &[bool]) -> Option<Vec<u8>> {
    if v.iter().all(|&x| x) {
        return None;
    }
    let mut bm = vec![0u8; v.len().div_ceil(8)];
    for (i, &x) in v.iter().enumerate() {
        if x {
            bm[i / 8] |= 1 << (i % 8);
        }
    }
    Some(bm)
}

/// `keep`: when set, only the groups it marks are rows of the answer.
/// A finished pass's matched groups into `kept`, in ORDER BY order; with a
/// LIMIT only the rows still among the first `limit` stay.
fn retain(p: &Plan, groups: &Groups, accs: &[Acc], hit: &[bool], kept: &mut (Groups, Vec<Acc>, Vec<bool>)) -> Result<()> {
    let na = p.aggs.len();
    for r in order_rows(p, groups, accs, Some(hit), true)? {
        let g = kept.0.id(&groups.keys[r])? as usize;
        if kept.1.len() < (g + 1) * na {
            kept.1.resize((g + 1) * na, Acc::None);
            kept.2.resize(g + 1, false);
        }
        kept.1[g * na..(g + 1) * na].clone_from_slice(&accs[r * na..(r + 1) * na]);
        kept.2[g] = true;
        if (p.limit.is_none() || order_guarded(p)) && g % 65536 == 65535 {
            groups_check(&kept.0, kept.1.len(), kept.2.len())?;
        }
    }
    if p.limit.is_none() || order_guarded(p) {
        groups_check(&kept.0, kept.1.len(), kept.2.len())?;
    }
    if let Some(l) = p.limit.filter(|_| !order_guarded(p)) {
        if kept.0.keys.len() > 2 * l.max(64) {
            // Down to the first `limit` again.
            let rows = order_rows(p, &kept.0, &kept.1, Some(&kept.2), true)?;
            let mut next: (Groups, Vec<Acc>, Vec<bool>) = (Groups::default(), Vec::new(), Vec::new());
            for r in rows {
                let g = next.0.id(&kept.0.keys[r])? as usize;
                next.1.extend_from_slice(&kept.1[r * na..(r + 1) * na]);
                next.2.push(true);
                debug_assert_eq!(next.2.len(), g + 1);
            }
            *kept = next;
        }
    }
    Ok(())
}

/// The answer's groups in ORDER BY order, LIMIT applied (`keep`: the groups
/// an inner join matched).
/// Whether an ORDER BY key is a text column the guard checks
/// ([`order`]): its order is not byte order at the source.
fn order_guarded(p: &Plan) -> bool {
    p.order.iter().any(|&(c, _)| matches!(&p.out[c].1, OutCol::Group(g) if p.gloc.get(*g).is_some_and(|l| l.is_some())))
}

/// The answer's rows in ORDER BY order, at most LIMIT of them. `built`:
/// an intermediate call (a pass's rows, a star plan's late columns); under a
/// guarded text key ([`order_guarded`]) those keep every row (a prune by
/// bytes could drop a row the collation keeps) and the final call checks
/// the whole sorted list before it cuts the LIMIT.
fn order_rows(p: &Plan, groups: &Groups, accs: &[Acc], keep: Option<&[bool]>, built: bool) -> Result<Vec<usize>> {
    let guarded = order_guarded(p);
    let na = p.aggs.len();
    let ng = groups.keys.len();
    // Row order.
    let mut rows: Vec<usize> = (0..ng).filter(|&g| keep.is_none_or(|k| k.get(g) == Some(&true))).collect();
    // A GROUP BY column's field in the key (a star plan lays them out by
    // table; `built`: the key as the passes build it, late columns not in).
    let fi = |g: usize| match &p.star {
        Some(st) if built => st.gpos_rt[g].expect("ORDER BY reads no late column"),
        Some(st) => st.gpos[g],
        None => g,
    };
    if let Some(res) = &p.residual {
        rows.retain(|&r| res.ok(&group_fields(&groups.keys[r]), &fi));
    }
    if !p.having.is_empty() {
        rows.retain(|&r| p.having.iter().all(|(a, op, v)| having_ok(&accs[r * na + a], &p.aggs[*a], *op, v)));
    }
    // A sort value: exact for integers and decimals (scaled i128, one scale
    // per column; f64 dropped digits past 2^53 and tied distinct sums),
    // f64 for floats and expressions, bytes for text.
    #[derive(PartialEq)]
    enum K {
        Null,
        I(i128),
        F(f64),
        B(Vec<u8>),
        /// Text compared with trailing spaces not counting (PAD SPACE).
        P(Vec<u8>),
        /// Decimal text, compared as the number (p20).
        N(Vec<u8>),
    }
    fn kcmp(a: &K, b: &K) -> std::cmp::Ordering {
        use std::cmp::Ordering as O;
        match (a, b) {
            (K::Null, K::Null) => O::Equal,
            (K::Null, _) => O::Greater,
            (_, K::Null) => O::Less,
            (K::I(x), K::I(y)) => x.cmp(y),
            (K::F(x), K::F(y)) => f_cmp(*x, *y),
            (K::I(x), K::F(y)) => (*x as f64).partial_cmp(y).unwrap_or(O::Equal),
            (K::F(x), K::I(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(O::Equal),
            (K::B(x), K::B(y)) => x.cmp(y),
            (K::P(x), K::P(y)) => txt_cmp(x, y, Pad::Space),
            (K::N(x), K::N(y)) => dec_cmp_text(x, y),
            (K::B(_) | K::P(_) | K::N(_), _) => O::Greater,
            (_, K::B(_) | K::P(_) | K::N(_)) => O::Less,
        }
    }
    let val = |r: usize, c: usize| -> K {
        match &p.out[c].1 {
            OutCol::Group(g) => {
                let (t, b) = group_field(&groups.keys[r], fi(*g));
                match t {
                    1 => K::I(i64::from_le_bytes(b.try_into().unwrap_or([0; 8])) as i128),
                    2 => K::F(f64::from_le_bytes(b.try_into().unwrap_or([0; 8]))),
                    3 => K::I(i128::from_le_bytes(b.try_into().unwrap_or([0; 16]))),
                    4 => K::I(i128::from(b[0])),
                    5 if p.gord.get(*g).is_some_and(|t| t.class == crate::read::TClass::Decimal) => K::N(b.to_vec()),
                    5 => match p.gcoll.get(*g) {
                        // MySQL PAD SPACE orders as if padded ('a\t' < 'a').
                        Some(c) if c.pad_rule() == Pad::Space => K::P(c.fold(b).into_owned()),
                        Some(c) => K::B(c.fold(b).into_owned()),
                        None => K::B(b.to_vec()),
                    },
                    _ => K::Null,
                }
            }
            OutCol::Expr(o) => match oeval(o, &accs[r * na..(r + 1) * na], &p.aggs) {
                Some(x) => K::F(x),
                None => K::Null,
            },
            OutCol::Agg(a) => match accs[r * na + a] {
                Acc::None => K::Null,
                Acc::I(x) => K::I(x as i128),
                Acc::D(x) => K::I(x),
                Acc::F(x) => K::F(x),
                Acc::Avg(s, n) => K::F(s / n as f64),
                Acc::AvgD(s, n) => K::F(avgd_f64(s, n, p.aggs[*a].ty)),
                Acc::N(n) => K::I(n as i128),
                // A text MIN/MAX: byte order is its column's (`Agg::txt`).
                Acc::T(ref t) => match p.aggs[*a].txt.unwrap_or_default() {
                    Pad::Space => K::P(t.v.to_vec()),
                    Pad::Strip => K::B(strip_spaces(&t.v).to_vec()),
                    Pad::No => K::B(t.v.to_vec()),
                    Pad::Dec => K::N(t.v.to_vec()),
                },
            },
        }
    };
    if !p.order.is_empty() {
        // Each row's sort values once (they were made again, a Vec each, at
        // every comparison: TPC-H Q10 sorted 550K groups for 20), then under
        // a LIMIT the first rows selected before they are sorted. Ties go by
        // the row's place, as the stable sort had them. NULLs sort last
        // ascending, first descending.
        //
        // One flat array, a row's values side by side (round P p13): a Vec a
        // row was a malloc and 40 B a row on top of the values, held beside
        // the groups at every top-N cut (QA L8j2: 2n rows of it).
        let nk = p.order.len();
        let keys: Vec<K> = rows.iter().flat_map(|&r| p.order.iter().map(move |&(c, _)| (r, c))).map(|(r, c)| val(r, c)).collect();
        let key = |i: usize| &keys[i * nk..(i + 1) * nk];
        let cmp = |x: &usize, y: &usize| {
            use std::cmp::Ordering as O;
            for (j, &(_, asc)) in p.order.iter().enumerate() {
                let nf = p.onull.get(j).copied().unwrap_or(!asc);
                let o = match (&key(*x)[j], &key(*y)[j]) {
                    (K::Null, K::Null) => O::Equal,
                    (K::Null, _) => if nf { O::Less } else { O::Greater },
                    (_, K::Null) => if nf { O::Greater } else { O::Less },
                    (a, b) => {
                        let o = kcmp(a, b);
                        if asc { o } else { o.reverse() }
                    }
                };
                if o != O::Equal {
                    return o;
                }
            }
            x.cmp(y)
        };
        let mut idx: Vec<usize> = (0..rows.len()).collect();
        if let Some(l) = p.limit.filter(|&l| !guarded && l > 0 && l < idx.len()) {
            idx.select_nth_unstable_by(l - 1, cmp);
            idx.truncate(l);
        }
        idx.sort_unstable_by(cmp);
        if guarded && !built {
            // Every adjacent pair whose order a guarded text key decides
            // (the keys before it tie) must be ordered the same by the
            // column's collation (`order` module doc: why that is enough).
            for w in idx.windows(2) {
                let (x, y) = (key(w[0]), key(w[1]));
                let Some(j) = (0..p.order.len()).find(|&j| kcmp(&x[j], &y[j]) != std::cmp::Ordering::Equal) else { continue };
                let OutCol::Group(g) = &p.out[p.order[j].0].1 else { continue };
                let Some(Some(coll)) = p.gloc.get(*g) else { continue };
                // A PAD SPACE key (`K::P`, MySQL `_ci`/`_bin` CHAR and VARCHAR)
                // is checked the same: its padding is applied inside the
                // comparison, never instead of the guard (QA, p10: a
                // general_ci ORDER BY answered in byte order).
                if let (K::B(a), K::B(b)) | (K::P(a), K::P(b)) = (&x[j], &y[j]) {
                    if !order::pair_ok(a, b, order::Locale::tailored(coll)) {
                        // Not provable here: the source's server orders the
                        // pair (its values as it holds them), after the sort
                        // and before the answer (`order::verify`); without a
                        // server, or past the cap, refused as before.
                        let col = &p.out[p.order[j].0].0;
                        let raw = |i: usize| group_field(&groups.keys[rows[i]], fi(*g)).1.to_vec();
                        // The server is asked "first no later than second"
                        // in ASCENDING terms: a DESC key's pair turned round.
                        let (ra, rb) = if p.order[j].1 { (raw(w[0]), raw(w[1])) } else { (raw(w[1]), raw(w[0])) };
                        let url = p.gsrc.get(*g).cloned().flatten();
                        let kept = url.is_some_and(|u| {
                            order::PENDING.try_with(|pd| pd.borrow_mut().push(col, coll, &u, &ra, &rb)).unwrap_or(false)
                        });
                        if !kept {
                            return Err(order::refuse(col, &order::Locale::shown(coll), a, b));
                        }
                    }
                }
            }
        }
        rows = idx.into_iter().map(|i| rows[i]).collect();
    }
    if let Some(l) = p.limit.filter(|_| !(guarded && built)) {
        rows.truncate(l);
    }
    Ok(rows)
}

fn result(p: &Plan, groups: &Groups, accs: &[Acc], keep: Option<&[bool]>) -> Result<SqlResult> {
    let na = p.aggs.len();
    // Output kinds.
    let gs = &p.sides[p.group_side];
    let kinds: Vec<ArrowKind> = p
        .out
        .iter()
        .map(|(_, oc)| match oc {
            OutCol::Group(g) => match &p.star {
                Some(st) => st.gkind[*g],
                None => gs.schema[gs.read[p.groups[*g]]].kind,
            },
            OutCol::Expr(_) => ArrowKind::Float64,
            OutCol::Agg(a) => {
                let ag = &p.aggs[*a];
                match (ag.f, ag.ty) {
                    _ if ag.txt.is_some() => ArrowKind::Utf8,
                    _ if ag.when.is_some() => ag.when.unwrap_or(ArrowKind::Int64),
                    (AggFn::Count | AggFn::CountStar, _) => ArrowKind::Int64,
                    (AggFn::Avg, _) | (_, Some(Ty::Float)) => ArrowKind::Float64,
                    (_, Some(Ty::Dec(s))) => ArrowKind::Decimal { p: 38, s },
                    _ => ArrowKind::Int64,
                }
            }
        })
        .collect();
    let rows = order_rows(p, groups, accs, keep, false)?;
    // A GROUP BY column's field in the key (a star plan lays them out by table).
    let fi = |g: usize| p.star.as_ref().map_or(g, |st| st.gpos[g]);
    let mut cols = Vec::new();
    let mut schema = Vec::new();
    for (c, (name, oc)) in p.out.iter().enumerate() {
        // Only the vector this column's kind reads is filled: five per row
        // (an empty Vec among them) cost ~57 bytes a cell, and 2M groups of
        // a staged GROUP BY died in the 256 MiB cage here (TPC-H Q11 10g seed).
        let k = kinds[c];
        let (wi, wf, wd, ws) = match k {
            ArrowKind::Float32 | ArrowKind::Float64 => (false, true, false, false),
            ArrowKind::Decimal { .. } => (false, false, true, false),
            ArrowKind::Bool | ArrowKind::Utf8 | ArrowKind::Binary => (false, false, false, true),
            _ => (true, false, false, false),
        };
        let mut o = ColOut {
            valid: Vec::with_capacity(rows.len()),
            i64s: Vec::with_capacity(if wi { rows.len() } else { 0 }),
            f64s: Vec::with_capacity(if wf { rows.len() } else { 0 }),
            d128: Vec::with_capacity(if wd { rows.len() } else { 0 }),
            strs: Vec::new(),
        };
        let push = |o: &mut ColOut, ok: bool, i: i64, f: f64, d: i128, st: Option<&[u8]>| {
            o.valid.push(ok);
            if wi {
                o.i64s.push(i);
            }
            if wf {
                o.f64s.push(f);
            }
            if wd {
                o.d128.push(d);
            }
            if ws {
                o.strs.push(st.map(<[u8]>::to_vec).unwrap_or_default());
            }
        };
        for &r in &rows {
            match oc {
                OutCol::Group(g) => {
                    let (t, b) = group_field(&groups.keys[r], fi(*g));
                    push(
                        &mut o,
                        t != 0,
                        if t == 1 { i64::from_le_bytes(b.try_into().unwrap_or([0; 8])) } else { 0 },
                        if t == 2 { f64::from_le_bytes(b.try_into().unwrap_or([0; 8])) } else { 0.0 },
                        if t == 3 { i128::from_le_bytes(b.try_into().unwrap_or([0; 16])) } else { 0 },
                        (t == 5 || t == 4).then_some(b),
                    );
                }
                OutCol::Expr(x) => {
                    let v = oeval(x, &accs[r * na..(r + 1) * na], &p.aggs);
                    push(&mut o, v.is_some(), 0, v.unwrap_or(0.0), 0, None);
                }
                OutCol::Agg(a) => {
                    let acc = &accs[r * na + a];
                    let ag = &p.aggs[*a];
                    if let Acc::T(t) = acc {
                        push(&mut o, true, 0, 0.0, 0, Some(&t.v));
                        continue;
                    }
                    let (ok, i, f, d) = match *acc {
                        Acc::None if matches!(ag.f, AggFn::Count | AggFn::CountStar) => (true, 0, 0.0, 0),
                        Acc::None => (false, 0, 0.0, 0),
                        Acc::I(x) => (true, x, x as f64, x as i128),
                        Acc::D(x) => (true, 0, 0.0, x),
                        Acc::F(x) => (true, 0, x, 0),
                        Acc::Avg(s, n) => (true, 0, s / n as f64, 0),
                        Acc::AvgD(s, n) => (true, 0, avgd_f64(s, n, ag.ty), 0),
                        Acc::N(n) => (true, i64::try_from(n).unwrap_or(i64::MAX), n as f64, 0),
                        Acc::T(_) => unreachable!("a text accumulator is pushed above"),
                    };
                    // AVG of a decimal: the sum was folded as f64 of the
                    // scaled value already (`as_f64`).
                    push(&mut o, ok, i, f, d, None);
                }
            }
        }
        let validity = bitmap(&o.valid);
        let col = match k {
            ArrowKind::Int16 => FinishedCol::I16 { validity, data: o.i64s.iter().map(|&x| x as i16).collect() },
            ArrowKind::Int32 | ArrowKind::Date32 => FinishedCol::I32 { validity, data: o.i64s.iter().map(|&x| x as i32).collect() },
            ArrowKind::Int64 | ArrowKind::TimestampUtc | ArrowKind::TimestampNaive => FinishedCol::I64 { validity, data: o.i64s },
            ArrowKind::Float32 => FinishedCol::F32 { validity, data: o.f64s.iter().map(|&x| x as f32).collect() },
            ArrowKind::Float64 => FinishedCol::F64 { validity, data: o.f64s },
            ArrowKind::Decimal { .. } => FinishedCol::Dec128 { validity, data: o.d128 },
            ArrowKind::Bool => {
                let mut bm = vec![0u8; rows.len().div_ceil(8)];
                for (i, s) in o.strs.iter().enumerate() {
                    if s.first() == Some(&1) {
                        bm[i / 8] |= 1 << (i % 8);
                    }
                }
                FinishedCol::Bool { validity, data: bm }
            }
            ArrowKind::Utf8 | ArrowKind::Binary => {
                let mut offsets = Vec::with_capacity(rows.len() + 1);
                let mut data = Vec::new();
                offsets.push(0i32);
                for s in &o.strs {
                    data.extend_from_slice(s);
                    offsets.push(i32::try_from(data.len()).map_err(|_| bad("result string column past 2 GiB"))?);
                }
                if k == ArrowKind::Utf8 {
                    FinishedCol::Utf8 { validity, offsets, data }
                } else {
                    FinishedCol::Bin { validity, offsets, data }
                }
            }
        };
        cols.push(col);
        // A GROUP BY text output keeps its column's collation: a stage of it
        // groups and orders as the source column does, and so does the sort
        // of an answer put together from parts (`order_limit`).
        let (coll, locale) = match oc {
            OutCol::Group(g) if matches!(k, ArrowKind::Utf8) => (p.gcoll.get(*g).copied().unwrap_or_default(), p.gloc.get(*g).cloned().flatten()),
            // A text MIN/MAX: its column's byte order, padding as it had.
            OutCol::Agg(a) if matches!(p.aggs[*a].txt, Some(Pad::Space | Pad::Strip)) => (Coll { pad: true, ..Coll::default() }, None),
            _ => (Coll::default(), None),
        };
        let nulls_low = p.nlow.get(schema.len()).copied().unwrap_or(false);
        // A GROUP BY text output is its source column's values unchanged:
        // a stage of it asks the same server how they order (`order`).
        let origin = match oc {
            OutCol::Group(g) if locale.is_some() => p.gsrc.get(*g).cloned().flatten(),
            _ => None,
        };
        // A GROUP BY output keeps its column's class (a stage of an enum is
        // still an enum); a text MIN/MAX of decimal text stays decimal.
        let tord = match oc {
            OutCol::Group(g) if matches!(k, ArrowKind::Utf8) => p.gord.get(*g).cloned().unwrap_or_default(),
            OutCol::Agg(a) if matches!(p.aggs[*a].txt, Some(Pad::Dec)) => crate::read::TypeOrder::new(crate::read::TClass::Decimal, "numeric"),
            _ => crate::read::TypeOrder::default(),
        };
        schema.push(ArrowField { name: name.clone(), kind: k, nullable: true, rewritten: false, padded: coll.pad, ci: coll.ci, ai: coll.ai, locale, nulls_low, origin, tord });
    }
    Ok(SqlResult { schema, batch: ArrowBatch { rows: rows.len(), cols, pre_gids: None } })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// p22: the dry pass runs only where a stage plans after another reads.
    #[test]
    fn the_dry_pass_runs_only_for_statements_with_stages() {
        assert!(!has_stages("SELECT id, v FROM pg.t ORDER BY id LIMIT 5"));
        assert!(!has_stages("SELECT a.k, COUNT(*) AS n FROM pg.a a JOIN my.b b ON a.id = b.id GROUP BY a.k"));
        assert!(has_stages("WITH w AS (SELECT e FROM pg.t) SELECT e FROM w ORDER BY e"));
        assert!(has_stages("SELECT x.e FROM (SELECT e FROM pg.t) x ORDER BY 1"));
        assert!(has_stages("SELECT id FROM pg.t WHERE id IN (SELECT id FROM my.u)"));
        assert!(has_stages("SELECT id FROM pg.t WHERE EXISTS (SELECT 1 FROM my.u WHERE u.id = t.id)"));
        assert!(has_stages("SELECT id FROM pg.t WHERE v > (SELECT max(v) FROM my.u)"));
        assert!(!has_stages("not sql"));
    }

    /// p20: decimal text (an unconstrained numeric) compares as the number,
    /// against an independent oracle (the value scaled to an i128) over
    /// mixed scales, signs, leading/trailing zeros and long digits; the
    /// specials order -Infinity < numbers < +Infinity < NaN = NaN.
    #[test]
    fn decimal_text_compares_as_its_number() {
        use std::cmp::Ordering as O;
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        // (text, value * 10^12) for |value| < 10^20.
        let mut gen = |next: &mut dyn FnMut() -> u64| -> (String, i128) {
            let int_digits = (next() % 20) as usize;
            let frac_digits = (next() % 13) as usize;
            let mut int = String::new();
            for _ in 0..int_digits {
                int.push((b'0' + (next() % 10) as u8) as char);
            }
            let mut frac = String::new();
            for _ in 0..frac_digits {
                frac.push((b'0' + (next() % 10) as u8) as char);
            }
            let neg = next() % 3 == 0;
            let lead = (next() % 3) as usize; // leading zeros the source would not print, still parsed
            let trail = (next() % 3) as usize;
            let mut t = String::new();
            if neg {
                t.push('-');
            }
            t.push_str(&"0".repeat(lead));
            t.push_str(if int.is_empty() && lead == 0 { "0" } else { &int });
            if !frac.is_empty() || trail > 0 {
                t.push('.');
                t.push_str(&frac);
                t.push_str(&"0".repeat(trail));
            }
            let iv: i128 = if int.is_empty() { 0 } else { int.parse().unwrap() };
            let mut fv: i128 = if frac.is_empty() { 0 } else { frac.parse().unwrap() };
            for _ in frac.len()..12 {
                fv *= 10;
            }
            let v = iv * 1_000_000_000_000 + fv;
            (t, if neg { -v } else { v })
        };
        let mut vals: Vec<(String, i128)> = (0..3000).map(|_| gen(&mut next)).collect();
        vals.extend([("0".into(), 0), ("-0".into(), 0), ("0.000".into(), 0), ("1.0".into(), 1_000_000_000_000), ("1.00".into(), 1_000_000_000_000), ("10".into(), 10_000_000_000_000), ("9".into(), 9_000_000_000_000)]);
        for (i, a) in vals.iter().enumerate() {
            let b = &vals[(i * 7919 + 13) % vals.len()];
            assert_eq!(dec_cmp_text(a.0.as_bytes(), b.0.as_bytes()), a.1.cmp(&b.1), "{} vs {}", a.0, b.0);
            // Equal values, one key; different values, different keys.
            assert_eq!(dec_norm(a.0.as_bytes()) == dec_norm(b.0.as_bytes()), a.1 == b.1, "{} vs {}", a.0, b.0);
        }
        assert_eq!(dec_cmp_text(b"10", b"9"), O::Greater, "not by bytes");
        assert_eq!(&*dec_norm(b"-0.00"), b"0");
        assert_eq!(&*dec_norm(b"001.2300"), b"1.23");
        let long = format!("1{}", "0".repeat(200));
        assert_eq!(dec_cmp_text(long.as_bytes(), b"99999999999999999999999999999999999999"), O::Greater, "no precision limit");
        let order = ["-Infinity", "-5", "-0.5", "0", "0.5", "5", "Infinity", "NaN"];
        for w in order.windows(2) {
            assert_eq!(dec_cmp_text(w[0].as_bytes(), w[1].as_bytes()), O::Less, "{} < {}", w[0], w[1]);
        }
        assert_eq!(dec_cmp_text(b"NaN", b"NaN"), O::Equal);
        let ex = |t: &str| sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {}).try_with_sql(t).unwrap().parse_expr().unwrap();
        assert!(matches!(dectext_lit(&ex("12.50")), Some(Lit::DecText(t)) if t == "12.50"));
        assert!(matches!(dectext_lit(&ex("-3")), Some(Lit::DecText(t)) if t == "-3"));
        assert!(matches!(dectext_lit(&ex("'7.5'")), Some(Lit::DecText(t)) if t == "7.5"));
        assert!(dectext_lit(&ex("'abc'")).is_none());
    }

    /// p20: floats group and order as Postgres does: -0 = 0, NaN = NaN and
    /// above every number; MAX is NaN when one is, MIN only when all are.
    #[test]
    fn floats_follow_the_source_with_nan_and_negative_zero() {
        use std::cmp::Ordering as O;
        assert_eq!(f_key(-0.0).to_bits(), f_key(0.0).to_bits());
        assert_eq!(f_key(f64::NAN).to_bits(), f_key(-f64::NAN).to_bits());
        assert_eq!(f_cmp(f64::NAN, f64::INFINITY), O::Greater);
        assert_eq!(f_cmp(f64::NAN, f64::NAN), O::Equal);
        assert_eq!(f_cmp(-0.0, 0.0), O::Equal);
        assert_eq!(f_cmp(1.0, 2.0), O::Less);
        assert!(f_max(1.0, f64::NAN).is_nan() && f_max(f64::NAN, 1.0).is_nan());
        assert_eq!(f_min(1.0, f64::NAN), 1.0);
        assert_eq!(f_min(f64::NAN, 1.0), 1.0);
        assert!(f_min(f64::NAN, f64::NAN).is_nan());
    }

    /// p20: every type refusal reads the same — the use, the column, its
    /// source type, why, and the remedy.
    #[test]
    fn a_type_refusal_names_column_type_use_and_remedy() {
        use crate::read::{TClass, TypeOrder};
        let e = type_refusal("e", &TypeOrder::new(TClass::Enum, "qa_pr_enum"), TypeUse::Order).to_string();
        assert!(e.contains("ORDER BY on e (qa_pr_enum) is refused") && e.contains("declaration") && e.contains("array_position"), "{e}");
        let g = type_refusal("iv", &TypeOrder::new(TClass::Opaque, "interval"), TypeUse::Group).to_string();
        assert!(g.contains("GROUP BY") && g.contains("interval") && g.contains("view on the source"), "{g}");
        let m = type_refusal("u", &TypeOrder::new(TClass::Byte, "uuid"), TypeUse::MinMax).to_string();
        assert!(m.contains("no MIN/MAX for uuid"), "{m}");
    }

    /// p19: the collation probe is skipped only when the statement can reach
    /// no column that may carry a collation. A wrong skip is a silent wrong
    /// ORDER BY / GROUP BY / MIN-MAX answer, so each reference kind is
    /// pinned, and the skip itself only for numeric/date-only statements.
    #[test]
    fn the_collation_probe_is_skipped_only_when_no_text_column_is_reachable() {
        let f = |name: &str, kind: ArrowKind| ArrowField { name: name.into(), kind, nullable: true, rewritten: false, padded: false, ci: false, ai: false, locale: None, nulls_low: false, origin: None, tord: Default::default() };
        // lineitem-like: numbers and dates, one text column.
        let t = vec![
            f("l_orderkey", ArrowKind::Int64),
            f("l_quantity", ArrowKind::Decimal { p: 15, s: 2 }),
            f("l_extendedprice", ArrowKind::Decimal { p: 15, s: 2 }),
            f("l_discount", ArrowKind::Decimal { p: 15, s: 2 }),
            f("l_shipdate", ArrowKind::Date32),
            f("l_ts", ArrowKind::TimestampUtc),
            f("l_ok", ArrowKind::Bool),
            f("l_f", ArrowKind::Float64),
            f("l_raw", ArrowKind::Binary),
            f("l_comment", ArrowKind::Utf8),
        ];
        let skip = |q: &str| assert!(!collation_probe_needed(&t, q), "must skip (no text column reachable): {q}");
        let ask = |q: &str| assert!(collation_probe_needed(&t, q), "must ask: {q}");
        // TPC-H Q6 and other numeric/date-only statements: skipped.
        skip("SELECT sum(l_extendedprice * l_discount) AS revenue FROM pg.lineitem WHERE l_shipdate >= DATE '1994-01-01' \
              AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24");
        skip("SELECT count(*) FROM pg.lineitem");
        skip("SELECT l_orderkey, min(l_shipdate), max(l_ts) FROM pg.lineitem GROUP BY l_orderkey ORDER BY 2 DESC LIMIT 5");
        skip("SELECT l_ok, count(*) FROM pg.lineitem WHERE l_f > 1 AND l_raw IS NOT NULL GROUP BY l_ok");
        // Every way a text column is referenced: asked.
        for q in [
            "SELECT l_comment FROM pg.lineitem",                                           // select list
            "SELECT l_orderkey FROM pg.lineitem WHERE l_comment > 'a'",                    // WHERE
            "SELECT count(*) FROM pg.lineitem a JOIN my.o b ON a.l_comment = b.c",         // join key
            "SELECT count(*) FROM pg.lineitem JOIN my.o USING (l_comment)",                // USING
            "SELECT l_orderkey FROM pg.lineitem GROUP BY l_comment, l_orderkey",           // GROUP BY
            "SELECT DISTINCT l_comment FROM pg.lineitem",                                  // DISTINCT
            "SELECT count(DISTINCT l_comment) FROM pg.lineitem",                           // DISTINCT aggregate
            "SELECT min(l_comment), max(l_comment) FROM pg.lineitem",                      // MIN/MAX
            "SELECT l_orderkey FROM pg.lineitem ORDER BY l_comment",                       // ORDER BY
            "SELECT l_comment AS c FROM pg.lineitem ORDER BY c",                           // ORDER BY an alias
            "SELECT l_comment AS c FROM pg.lineitem ORDER BY 1",                           // ORDER BY position
            "WITH w AS (SELECT l_comment AS c FROM pg.lineitem) SELECT c FROM w ORDER BY c", // CTE output
            "SELECT c FROM (SELECT l_comment AS c FROM pg.lineitem) d ORDER BY c",         // derived table
            "SELECT upper(l_comment) FROM pg.lineitem ORDER BY 1",                         // expression
            "SELECT CAST(l_comment AS varchar(10)) FROM pg.lineitem",                      // cast
            "SELECT l_comment::text FROM pg.lineitem",                                     // :: cast
            "SELECT \"L_COMMENT\" FROM pg.lineitem",                                       // quoted, other case
            "SELECT L_Comment FROM pg.lineitem",                                           // unquoted, other case
            "SELECT lineitem.l_comment FROM pg.lineitem",                                  // qualified
            "SELECT * FROM pg.lineitem",                                                   // *
            "SELECT * EXCLUDE (l_orderkey) FROM pg.lineitem",                              // * with options
            "SELECT t.* FROM pg.lineitem t",                                               // t.*
            "SELECT count(*), max(l_orderkey) FROM pg.lineitem t WHERE (t.*) IS NOT NULL", // t.* in an expression
            "SELECT row_to_json(t.*) FROM pg.lineitem t",                                  // t.* as an argument
            "SELECT count(*) FROM pg.lineitem NATURAL JOIN my.o",                          // NATURAL JOIN
            "SELECT b FROM pg.lineitem AS x(a, b) ORDER BY b",                             // alias renames columns
            "SELECT U&\"l_c\\006Fmment\" FROM pg.lineitem",                                // U& escaped identifier
            "SELECT not sql at all FROM",                                                  // does not parse
        ] {
            ask(q);
        }
        // A type that might be text (anything outside the provably non-text
        // kinds) counts as text.
        let odd = vec![f("id", ArrowKind::Int64), f("tags", ArrowKind::Utf8)];
        assert!(collation_probe_needed(&odd, "SELECT max(tags) FROM pg.t"));
        assert!(!collation_probe_needed(&odd, "SELECT max(id) FROM pg.t"));
        // A column name with a quote in it: always asked.
        let quoted = vec![f("id", ArrowKind::Int64), f("we\"ird", ArrowKind::Utf8)];
        assert!(collation_probe_needed(&quoted, "SELECT max(id) FROM pg.t"));
        // No text column at all: never asked.
        let nums = vec![f("id", ArrowKind::Int64), f("d", ArrowKind::Date32)];
        assert!(!collation_probe_needed(&nums, "SELECT * FROM pg.t ORDER BY d"));
        // A word, not a substring: `l_comment` inside `l_comments` is not it,
        // but a mention in a literal asks (needlessly, harmlessly).
        assert!(!collation_probe_needed(&t, "SELECT count(*) AS l_comments FROM pg.lineitem"));
        assert!(collation_probe_needed(&t, "SELECT count(*) FROM pg.lineitem WHERE 'l_comment' <> ''"));
    }

    /// p14 calibration of the streaming top-N price against the cgroup's
    /// anon (1 GiB cage, 8 pipes, 4M rows shaped like QA's qa_tn: id bigint,
    /// k2 int, kn int, tc text "C" of 32 bytes; one COUNT accumulator; LIMIT
    /// 10 .. 400K, the slope over LIMIT 10): ordered by (tc, id) 469 B a kept
    /// row, by (kn, id) 414 B. The price stays at or above each and within
    /// 1.3x on p14 (610 B; p16's reserved layout prices 628); p13 priced the text shape at ~1220 B
    /// and refused QA's LIMIT 200K that fits.
    /// p16: a reserved kept set fills to its room and clears without
    /// reallocating (no freed blocks for glibc to keep between cuts).
    /// p18 (QA finding 4): the row estimate sizes only the first
    /// reservation; a missing or unusable one (never analyzed: -1, 0, NaN)
    /// reserves for the LIMIT; a stale one's refusal names the estimate.
    #[test]
    fn a_row_estimate_only_sizes_the_first_reservation() {
        assert_eq!(topn_n_eff(500_000, None), 500_000);
        for bad in [-1.0, 0.0, f64::NAN, f64::INFINITY] {
            assert_eq!(topn_n_eff(500_000, Some(bad)), 500_000, "{bad}");
        }
        assert_eq!(topn_n_eff(500_000, Some(1000.0)), 2274);
        assert_eq!(topn_n_eff(500_000, Some(4_000_000.0)), 500_000);
        assert_eq!(topn_n_eff(10, Some(1000.0)), 64);
        let m = topn_stale(500_000, Some(1000.0), "public.qa_tns", 381_309, 290 << 20, 215 << 20);
        assert!(m.contains("estimates 1000 rows for public.qa_tns") && m.contains("381309 read so far") && m.contains("ANALYZE"), "{m}");
        let mut g = Groups::with_capacity(100, 8);
        for i in 0..100u64 {
            g.id(&i.to_le_bytes()).unwrap();
        }
        g.reserve_to(1000, 8);
        assert!(g.keys.ends.capacity() >= 1000 && g.keys.data.capacity() >= 8000);
        assert_eq!(g.id(&7u64.to_le_bytes()).unwrap(), 7, "the index survives the growth");
    }

    #[test]
    fn a_reserved_kept_set_does_not_reallocate() {
        let mut g = Groups::with_capacity(1000, 16);
        let (d, e) = (g.keys.data.as_ptr(), g.keys.ends.as_ptr());
        for round in 0..3u64 {
            for i in 0..1000u64 {
                let k = (i + round).to_le_bytes();
                g.id(&[k.as_slice(), &[0u8; 8]].concat()).unwrap();
            }
            assert_eq!(g.keys.len(), 1000);
            assert!(std::ptr::eq(d, g.keys.data.as_ptr()) && std::ptr::eq(e, g.keys.ends.as_ptr()), "round {round} reallocated");
            g.clear();
            assert_eq!((g.keys.len(), g.bytes), (0, 0));
        }
    }

    #[test]
    fn the_topn_price_tracks_the_measured_peak() {
        let kinds = [Some(ArrowKind::Int64), Some(ArrowKind::Int32), Some(ArrowKind::Int32), Some(ArrowKind::Utf8)];
        let n = 400_000u64;
        let (_, text, _) = topn_price(&kinds, 1, &[true, false], n);
        let (counted, int, _) = topn_price(&kinds, 1, &[false, false], n);
        let (t, i) = (text / n, int / n);
        // Re-measured on p16's reserved layout (1 GiB, 8 pipes fixed, anon
        // against LIMIT 200K..800K, linear fit, residuals <= 10 MiB): text
        // 568 B a kept row, integer 456, N1 351. Priced 628 / 532 / 380.
        assert!((568..=738).contains(&t), "text-ordered {t} B a row");
        assert!((456..=592).contains(&i), "integer-ordered {i} B a row");
        // QA's N1 (k2 int, id bigint; ORDER BY k2 DESC, id): 432 B a kept row
        // on p15 at its worst, 37 MiB of it freed heap glibc kept, which the
        // reserved layout no longer makes; live bytes ~380.
        let (_, n1, _) = topn_price(&[Some(ArrowKind::Int32), Some(ArrowKind::Int64)], 1, &[false, false], n);
        assert!((351..=456).contains(&(n1 / n)), "N1 {} B a row", n1 / n);
        // The plan keeps 1/8 of what the cage leaves as slack (p14): at 256
        // MiB with 12 held and the text shape at 200K, 97 MiB for pipes (4 at
        // p17's price; 3 on p16, which charged the process reserve twice),
        // not the 139 (5) that filled the cage to 255 MiB.
        let (share, room) = topn_room(256 << 20, 12 << 20, 116 << 20);
        assert_eq!((share >> 20, room >> 20), (213, 97));
        assert_eq!(topn_pipes(room), 4);
        // One pipe needs READ_PIPE beside the kept rows, not READ_RESERVE as
        // well (p17): 22 MiB left is one pipe.
        assert_eq!(topn_pipes(22 << 20), 1);
        // The kept rows' count is groups_bytes' measure: what the cuts hold to.
        assert!(counted / n >= 76 + 24 + 32, "{}", counted / n);
    }

    fn f(name: &str, kind: ArrowKind) -> ArrowField {
        ArrowField { name: name.into(), kind, nullable: true, rewritten: false, padded: false, ci: false, ai: false, locale: None, nulls_low: false, origin: None, tord: Default::default() }
    }

    fn schemas() -> impl FnMut(&str, &str) -> Result<Vec<ArrowField>> {
        |_u: &str, t: &str| {
            Ok(match t {
                "lineitem" => vec![
                    f("l_orderkey", ArrowKind::Int64),
                    f("l_extendedprice", ArrowKind::Decimal { p: 15, s: 2 }),
                    f("l_discount", ArrowKind::Decimal { p: 15, s: 2 }),
                    f("l_shipdate", ArrowKind::Date32),
                    f("l_shipmode", ArrowKind::Utf8),
                    f("l_commitdate", ArrowKind::Date32),
                    f("l_receiptdate", ArrowKind::Date32),
                    f("l_suppkey", ArrowKind::Int64),
                    f("l_returnflag", ArrowKind::Utf8),
                    f("l_quantity", ArrowKind::Decimal { p: 15, s: 2 }),
                    f("l_partkey", ArrowKind::Int64),
                    f("l_shipinstruct", ArrowKind::Utf8),
                ],
                "orders" => vec![
                    f("o_orderkey", ArrowKind::Int64),
                    f("o_orderdate", ArrowKind::Date32),
                    f("o_orderpriority", ArrowKind::Utf8),
                    f("o_custkey", ArrowKind::Int64),
                    f("o_shippriority", ArrowKind::Int32),
                    f("o_totalprice", ArrowKind::Decimal { p: 15, s: 2 }),
                ],
                "customer" => vec![
                    f("c_custkey", ArrowKind::Int64),
                    f("c_nationkey", ArrowKind::Int32),
                    f("c_mktsegment", ArrowKind::Utf8),
                    f("c_name", ArrowKind::Utf8),
                    f("c_acctbal", ArrowKind::Decimal { p: 15, s: 2 }),
                    f("c_phone", ArrowKind::Utf8),
                    f("c_address", ArrowKind::Utf8),
                    f("c_comment", ArrowKind::Utf8),
                ],
                "supplier" => vec![f("s_suppkey", ArrowKind::Int64), f("s_nationkey", ArrowKind::Int32), f("s_name", ArrowKind::Utf8)],
                "nation" => vec![f("n_nationkey", ArrowKind::Int32), f("n_regionkey", ArrowKind::Int32), f("n_name", ArrowKind::Utf8)],
                "region" => vec![f("r_regionkey", ArrowKind::Int32), f("r_name", ArrowKind::Utf8)],
                "part" => vec![
                    f("p_partkey", ArrowKind::Int64),
                    f("p_type", ArrowKind::Utf8),
                    f("p_brand", ArrowKind::Utf8),
                    f("p_container", ArrowKind::Utf8),
                    f("p_size", ArrowKind::Int32),
                    f("p_name", ArrowKind::Utf8),
                ],
                "partsupp" => vec![
                    f("ps_partkey", ArrowKind::Int64),
                    f("ps_suppkey", ArrowKind::Int64),
                    f("ps_supplycost", ArrowKind::Decimal { p: 15, s: 2 }),
                ],
                _ => return Err(bad("no such table")),
            })
        }
    }

    fn srcs() -> HashMap<String, String> {
        HashMap::from([
            ("pg".to_string(), "postgres://u@h/db".to_string()),
            ("my".to_string(), "mysql://u@h/db".to_string()),
        ])
    }

    const Q: &str = "SELECT o_orderpriority, SUM(l_extendedprice * (1 - l_discount)) AS revenue, COUNT(*) AS n \
        FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey \
        WHERE l.l_shipdate > DATE '1995-03-15' AND o_orderdate < DATE '1995-03-15' \
        GROUP BY 1 ORDER BY 1";

    /// ORDER BY a decimal SUM is exact: two sums 1 apart past 2^53 compared
    /// equal as f64 and kept their arrival order.
    #[test]
    fn order_by_a_decimal_sum_is_exact_past_f64() {
        let q = Q.replace("ORDER BY 1", "ORDER BY 2 DESC");
        let p = plan(&q, &srcs(), &mut schemas()).unwrap();
        let mut g = Groups::default();
        for t in [&b"1-URGENT"[..], &b"2-HIGH"[..]] {
            let mut k = vec![5u8];
            k.extend_from_slice(&(t.len() as u32).to_le_bytes());
            k.extend_from_slice(t);
            g.id(&k).unwrap();
        }
        let big = 1i128 << 60;
        let accs = [Acc::D(big), Acc::N(1), Acc::D(big + 1), Acc::N(1)];
        assert_eq!(order_rows(&p, &g, &accs, None, false).unwrap(), vec![1, 0]);
    }

    /// GROUP BY a MySQL `_ai_ci` column: values equal under it are one group,
    /// shown as the first value met, its aggregates merged; ORDER BY folds.
    #[test]
    fn groups_equal_under_the_collation_are_one() {
        let mut p = plan(Q, &srcs(), &mut schemas()).unwrap();
        p.gcoll = vec![Coll { ci: true, ai: true, ..Coll::default() }];
        let mut g = Groups::default();
        for t in ["Brazil", "banana", "BRAZIL", "Brésil", "bresil", "Apple"] {
            let mut k = vec![5u8];
            k.extend_from_slice(&(t.len() as u32).to_le_bytes());
            k.extend_from_slice(t.as_bytes());
            g.id(&k).unwrap();
        }
        let accs: Vec<Acc> = (1..=6u64).flat_map(|n| [Acc::D(i128::from(n)), Acc::N(n)]).collect();
        let (g2, a2, h2) = collate(&p, g, accs, vec![true; 6]).unwrap();
        let names: Vec<String> = g2.keys.iter().map(|k| String::from_utf8(group_fields(k)[0].1.to_vec()).unwrap()).collect();
        assert_eq!(names, ["Brazil", "banana", "Brésil", "Apple"]);
        assert!(matches!(a2[1], Acc::N(4)), "Brazil + BRAZIL counted 1 + 3");
        assert!(matches!(a2[5], Acc::N(9)), "Brésil + bresil counted 4 + 5");
        // ORDER BY 1 under the collation: Apple, banana, Brazil, Brésil.
        assert_eq!(order_rows(&p, &g2, &a2, Some(&h2), false).unwrap(), vec![3, 1, 0, 2]);
    }

    /// ORDER BY a text column under a locale (W1 round P): sorted by bytes
    /// and checked; a pair the collation may order otherwise is refused by
    /// name, LIMIT or not; pairs the check vouches for answer as before.
    #[test]
    fn order_by_text_under_a_locale_is_checked() {
        let mut p = plan(Q, &srcs(), &mut schemas()).unwrap();
        let rows = |vals: &[&str]| {
            let mut g = Groups::default();
            for t in vals {
                let mut k = vec![5u8];
                k.extend_from_slice(&(t.len() as u32).to_le_bytes());
                k.extend_from_slice(t.as_bytes());
                g.id(&k).unwrap();
            }
            let accs: Vec<Acc> = (1..=vals.len() as u64).flat_map(|n| [Acc::D(i128::from(n)), Acc::N(n)]).collect();
            (g, accs)
        };
        p.gloc = vec![Some("default (en_US.utf8)".into())];
        let (g, a) = rows(&["B", "a", "c"]);
        let e = order_rows(&p, &g, &a, None, false).unwrap_err().to_string();
        assert!(e.contains("ORDER BY") && e.contains("en_US") && e.contains("\"B\"") && e.contains("\"a\""), "{e}");
        p.limit = Some(1);
        assert!(order_rows(&p, &g, &a, None, false).is_err(), "a LIMIT does not hide the pair");
        let (g, a) = rows(&["AIR", "MAIL", "FOB", "RAIL"]);
        assert_eq!(order_rows(&p, &g, &a, None, false).unwrap(), vec![0], "uppercase ASCII words: vouched, LIMIT 1");
        p.limit = None;
        p.gloc = vec![None];
        let (g, a) = rows(&["B", "a"]);
        assert_eq!(order_rows(&p, &g, &a, None, false).unwrap(), vec![0, 1], "a byte collation: not checked");
    }

    /// The headline query plans as designed: the GROUP BY side builds, the
    /// other probes, each side gets its own conjunct (qualifier dropped) and
    /// only the columns it needs, and the aggregate is exact decimal at scale 4.
    #[test]
    fn the_headline_query_plans_build_probe_and_pushdown() {
        let p = plan(Q, &srcs(), &mut schemas()).unwrap();
        assert_eq!(p.group_side, 1, "orders holds the GROUP BY column");
        assert_eq!(p.agg_side, 0);
        assert_eq!(p.sides[0].conj, vec!["l_shipdate > DATE '1995-03-15'".to_string()]);
        assert_eq!(p.sides[1].conj, vec!["o_orderdate < DATE '1995-03-15'".to_string()]);
        let names = |s: &Side| s.read.iter().map(|&c| s.schema[c].name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&p.sides[0]), ["l_orderkey", "l_extendedprice", "l_discount"]);
        assert_eq!(names(&p.sides[1]), ["o_orderkey", "o_orderpriority"]);
        assert_eq!(p.aggs[0].ty, Some(Ty::Dec(4)));
        assert_eq!(p.aggs[1].f, AggFn::CountStar);
        assert_eq!(p.out.len(), 3);
        assert_eq!(p.order, vec![(0, true)]);
    }

    /// The probe side's aggregate argument is computed by Postgres as one
    /// scaled int8; the probe reads the key and that column only.
    #[test]
    fn the_headline_probe_ships_its_argument_as_one_scaled_int8() {
        let mut p = plan(Q, &srcs(), &mut schemas()).unwrap();
        // Off unless asked for: the plan is left as it was.
        if std::env::var("APITAP_SQL_PUSH_ARGS").is_err() {
            let before = p.sides[0].read.clone();
            assert!(!pushdown_args(&mut p));
            assert_eq!(p.sides[0].read, before);
        }
        assert!(rewrite_args(&mut p));
        let s = &p.sides[0];
        let names: Vec<&str> = s.read.iter().map(|&c| s.schema[c].name.as_str()).collect();
        assert_eq!(names, ["l_orderkey", "_apitap_a0"]);
        assert_eq!(
            s.computed,
            vec![(
                "_apitap_a0".to_string(),
                "(((\"l_extendedprice\") * (((1::numeric) - (\"l_discount\"))))) * 10000::numeric".to_string()
            )]
        );
        assert!(matches!(p.aggs[0].arg, Some(VExpr::Scaled(_, 4))));
        assert_eq!(p.keys.unwrap()[0], (0, 0));
        // A MySQL probe side, or a float argument, keeps the columns.
        let q2 = Q.replace("SUM(l_extendedprice * (1 - l_discount))", "SUM(l_extendedprice / 2)");
        let mut p2 = plan(&q2, &srcs(), &mut schemas()).unwrap();
        assert!(!rewrite_args(&mut p2));
    }

    /// TPC-H Q12's shape plans (the GROUP BY on lineitem, the CASE sums over
    /// orders), and a CASE evaluates to its first true arm, else its ELSE,
    /// else NULL, a NULL condition not true, its branches at one type.
    #[test]
    fn a_case_aggregate_plans_and_evaluates_per_row() {
        let q12 = "SELECT l_shipmode, \
            SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count, \
            SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count \
            FROM my.orders o JOIN pg.lineitem l ON o.o_orderkey = l.l_orderkey \
            WHERE l.l_shipmode IN ('MAIL', 'SHIP') AND l.l_commitdate < l.l_receiptdate AND l.l_shipdate < l.l_commitdate \
            AND l.l_receiptdate >= DATE '1994-01-01' AND l.l_receiptdate < DATE '1995-01-01' \
            GROUP BY l_shipmode ORDER BY l_shipmode";
        let p = plan(q12, &srcs(), &mut schemas()).unwrap();
        let os = p.agg_side;
        assert_eq!(p.sides[os].table, "orders");
        assert_eq!(p.sides[p.group_side].table, "lineitem");
        assert!(matches!(p.aggs[0].arg, Some(VExpr::Case { .. })));
        assert_eq!(p.aggs[0].ty, Some(Ty::Int));
        // A batch of the orders side's read columns: one priority per row,
        // the fourth NULL.
        let side = &p.sides[os];
        let prio = ["1-URGENT", "3-MEDIUM", "2-HIGH", "", "5-LOW"];
        let cols: Vec<FinishedCol> = side
            .read
            .iter()
            .map(|&c| match side.schema[c].name.as_str() {
                "o_orderpriority" => {
                    let mut offsets = vec![0i32];
                    let mut data = Vec::new();
                    for x in prio {
                        data.extend_from_slice(x.as_bytes());
                        offsets.push(data.len() as i32);
                    }
                    FinishedCol::Utf8 { validity: Some(vec![0b1_0111]), offsets, data }
                }
                _ => FinishedCol::I64 { validity: None, data: vec![1, 2, 3, 4, 5] },
            })
            .collect();
        let b = ArrowBatch { rows: prio.len(), cols, pre_gids: None };
        let val = |e: &VExpr, r: usize| match eval(e, &b, r).unwrap() {
            Num::Int(x) => Some(x as i128),
            Num::Dec(x) => Some(x),
            Num::Null => None,
            Num::Float(_) => panic!("float"),
        };
        let high: Vec<_> = (0..5).map(|r| val(p.aggs[0].arg.as_ref().unwrap(), r)).collect();
        let low: Vec<_> = (0..5).map(|r| val(p.aggs[1].arg.as_ref().unwrap(), r)).collect();
        assert_eq!(high, [Some(1), Some(0), Some(1), Some(0), Some(0)]);
        // NULL <> '1-URGENT' is not true: the NULL row lands in the ELSE.
        assert_eq!(low, [Some(0), Some(1), Some(0), Some(0), Some(1)]);
        // No ELSE: NULL; an integer branch beside a decimal one, at its
        // scale; the simple form (CASE x WHEN v).
        let q = |agg: &str| format!("SELECT l_shipmode, {agg} FROM my.orders o JOIN pg.lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY 1");
        let p2 = plan(&q("SUM(CASE o_orderpriority WHEN '2-HIGH' THEN 7 END)"), &srcs(), &mut schemas()).unwrap();
        let e2 = p2.aggs[0].arg.clone().unwrap();
        assert_eq!((0..5).map(|r| val(&e2, r)).collect::<Vec<_>>(), [None, None, Some(7), None, None]);
        let p3 = plan(&q("SUM(CASE WHEN o_orderpriority = '5-LOW' THEN 2.50 ELSE 1 END)"), &srcs(), &mut schemas()).unwrap();
        assert_eq!(p3.aggs[0].ty, Some(Ty::Dec(2)));
        let e3 = p3.aggs[0].arg.clone().unwrap();
        assert_eq!((0..5).map(|r| val(&e3, r)).collect::<Vec<_>>(), [Some(100), Some(100), Some(100), Some(100), Some(250)]);
        // A CASE naming both tables is refused by name.
        // Conditions on orders, results on lineitem, grouped by lineitem: the
        // conditions are not the build table's, refused.
        assert!(plan(&q("SUM(CASE WHEN o_orderpriority = '5-LOW' THEN l_discount ELSE 0 END)"), &srcs(), &mut schemas()).is_err());
    }

    /// TPC-H Q3 and Q5 as written (comma joins, the join conditions in the
    /// WHERE) plan as stars: lineitem streams, orders builds, the rest are
    /// dimensions; Q3's l_orderkey groups as o_orderkey; Q5's nation hangs
    /// under customer and the supplier's nation is a check across the parts.
    #[test]
    fn tpch_q3_and_q5_plan_as_stars() {
        let q3 = "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority \
            FROM pg.customer, my.orders, pg.lineitem \
            WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey \
            AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' \
            GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate LIMIT 10";
        let p = plan(q3, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert_eq!((p.sides[0].table.as_str(), p.sides[1].table.as_str()), ("orders", "lineitem"));
        assert_eq!((p.group_side, p.agg_side), (0, 1));
        assert_eq!(st.dims.len(), 1);
        assert_eq!(st.dims[0].side.table, "customer");
        assert_eq!(st.dims[0].side.conj.len(), 1, "c_mktsegment goes to customer's server");
        assert_eq!(st.bkids, vec![0]);
        assert!(st.pkids.is_empty() && st.cross.is_empty());
        assert_eq!(st.gkind, vec![ArrowKind::Int64, ArrowKind::Date32, ArrowKind::Int32]);
        let bnames: Vec<&str> = st.bfields.iter().map(|&i| p.sides[0].schema[p.sides[0].read[i]].name.as_str()).collect();
        assert_eq!(bnames, ["o_orderkey", "o_orderdate", "o_shippriority"]);
        assert_eq!(p.limit, Some(10));

        let q5 = "SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue \
            FROM pg.customer, my.orders, pg.lineitem, my.supplier, my.nation, my.region \
            WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey \
            AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey \
            AND r_name = 'ASIA' AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01' \
            GROUP BY n_name ORDER BY revenue DESC";
        let p = plan(q5, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert_eq!((p.sides[0].table.as_str(), p.sides[1].table.as_str()), ("orders", "lineitem"));
        let names: Vec<&str> = st.dims.iter().map(|d| d.side.table.as_str()).collect();
        assert_eq!(names, ["customer", "supplier", "nation", "region"]);
        assert_eq!(st.dims[2].up, star::Up::Dim(0), "nation under customer");
        assert_eq!(st.dims[3].up, star::Up::Dim(2), "region under nation");
        assert_eq!(st.dims[1].up, star::Up::Main(1), "supplier under lineitem");
        assert_eq!(st.cross.len(), 1, "the supplier's nation checked against the customer's");
        assert_eq!(st.hidden.iter().filter(|&&h| h).count(), 1);
        assert_eq!(st.gkind, vec![ArrowKind::Utf8]);

        // GROUP BY s_name alone builds on supplier instead (lineitem still
        // streams; orders, customer hang under it).
        let by_s = q5.replace("SELECT n_name,", "SELECT s_name,").replace("GROUP BY n_name", "GROUP BY s_name");
        let p = plan(&by_s, &srcs(), &mut schemas()).unwrap();
        assert_eq!((p.sides[0].table.as_str(), p.sides[1].table.as_str()), ("supplier", "lineitem"));
        // GROUP BY columns of two branches under the aggregated table: no
        // one table to build them on, refused by name.
        // GROUP BY columns of two branches under the aggregated table: the
        // build part holds one, the probe part groups the other.
        let two = q5.replace("SELECT n_name,", "SELECT s_name, o_orderpriority,").replace("GROUP BY n_name", "GROUP BY s_name, o_orderpriority");
        let p = plan(&two, &srcs(), &mut schemas()).unwrap();
        assert_eq!(p.star.as_ref().expect("a star").pgroup.len(), 1);
    }

    /// TPC-H Q10 plans with the customer's key from the order's FK and its
    /// wide columns read late (one value per customer, ORDER BY on revenue
    /// only); the nation's name stays in the payload (25 of them).
    #[test]
    fn tpch_q10_reads_the_customer_columns_late() {
        let q10 = "SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name, c_address, c_phone, c_comment \
            FROM pg.customer, my.orders, pg.lineitem, my.nation \
            WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01' \
            AND l_returnflag = 'R' AND c_nationkey = n_nationkey \
            GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment ORDER BY revenue DESC LIMIT 20";
        let p = plan(q10, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        let c = st.dims.iter().position(|d| d.side.table == "customer").expect("customer");
        assert!(st.dims[c].key_first);
        assert_eq!(st.late.len(), 1);
        let late: Vec<&str> = st.late[0].cols.iter().map(|&(_, i)| st.late[0].side.schema[st.late[0].side.read[i]].name.as_str()).collect();
        assert_eq!(late, ["c_name", "c_acctbal", "c_phone", "c_address", "c_comment"]);
        // c_custkey and n_name are built; the five are not.
        assert_eq!(st.gpos_rt.iter().filter(|x| x.is_some()).count(), 2);
        let cust_fields: Vec<&str> = st.dims[c].fields.iter().map(|&i| st.dims[c].side.schema[st.dims[c].side.read[i]].name.as_str()).collect();
        assert!(cust_fields.is_empty(), "the customer's payload is its nation's: {cust_fields:?}");
        // ORDER BY a wide column before the LIMIT: read with the rows.
        let by_name = q10.replace("ORDER BY revenue DESC", "ORDER BY c_name");
        let p = plan(&by_name, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert!(st.late.iter().all(|l| l.cols.iter().all(|&(g, _)| g != 1)), "c_name is not late");
    }

    /// TPC-H Q4's correlated EXISTS and Q18's IN (SELECT … GROUP BY …
    /// HAVING …) plan as key-set filters of orders: the subquery's own WHERE
    /// goes to its server, the correlation stays here.
    #[test]
    fn tpch_q4_and_q18_subqueries_filter_by_key_sets() {
        let q4 = "SELECT o_orderpriority, COUNT(*) AS order_count FROM my.orders \
            WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01' \
            AND EXISTS (SELECT * FROM pg.lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) \
            GROUP BY o_orderpriority ORDER BY o_orderpriority";
        let p = plan(q4, &srcs(), &mut schemas()).unwrap();
        assert_eq!(p.sides.len(), 1);
        let s = &p.sides[0].semis;
        assert_eq!(s.len(), 1);
        assert!(!s[0].anti && !s[0].not_in && s[0].sub.having.is_none());
        assert_eq!(s[0].sub.side.table, "lineitem");
        assert_eq!(s[0].sub.side.conj.len(), 1, "l_commitdate < l_receiptdate goes to lineitem's server");
        assert_eq!(p.sides[0].conj.len(), 2, "the dates go to orders' server");
        let not_q = q4.replace("AND EXISTS", "AND NOT EXISTS");
        assert!(plan(&not_q, &srcs(), &mut schemas()).unwrap().sides[0].semis[0].anti);

        let q18 = "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity) \
            FROM pg.customer, my.orders, pg.lineitem \
            WHERE o_orderkey IN (SELECT l_orderkey FROM pg.lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300) \
            AND c_custkey = o_custkey AND o_orderkey = l_orderkey \
            GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice \
            ORDER BY o_totalprice DESC, o_orderdate LIMIT 100";
        let p = plan(q18, &srcs(), &mut schemas()).unwrap();
        assert_eq!(p.sides[0].table, "orders");
        let s = &p.sides[0].semis;
        assert_eq!(s.len(), 1);
        let h = s[0].sub.having.as_ref().expect("a HAVING");
        assert_eq!(h.agg.f, AggFn::Sum);
        assert!(p.key_groups, "o_orderkey groups: each pass is final");
        // A correlated IN, or a subquery over a join, is refused by name.
        let bad_q = q4.replace(
            "EXISTS (SELECT * FROM pg.lineitem WHERE",
            "o_orderkey IN (SELECT l_orderkey FROM pg.lineitem l JOIN my.orders o2 ON l.l_orderkey = o2.o_orderkey WHERE",
        );
        assert!(plan(&bad_q, &srcs(), &mut schemas()).is_err());
    }

    /// LIKE by characters: `%` any run (empty too), `_` exactly one.
    /// A pass scans the pages of the parts its keys meet, bounded above
    /// too: the open-ended last part is not taken when its keys lie past
    /// the pass (it was, and every pass scanned to the table's end).
    #[test]
    fn a_pass_scans_only_its_pages() {
        let parts = vec![
            Part { pages: (0, Some(100)), keys: Some((1, 1000)) },
            Part { pages: (100, Some(200)), keys: Some((1001, 2000)) },
            Part { pages: (200, None), keys: Some((2001, 3000)) },
        ];
        assert_eq!(ctid_span(&parts, 1, 1500).as_deref(), Some("ctid >= '(0,0)'::tid AND ctid < '(200,0)'::tid"));
        assert_eq!(ctid_span(&parts, 1500, 2500).as_deref(), Some("ctid >= '(100,0)'::tid"));
        assert_eq!(ctid_span(&parts, 1, 3000), None);
        assert_eq!(ctid_span(&parts, 5000, 6000).as_deref(), Some("false"));
    }

    /// COUNT of a text or date column counts its non-NULL rows (it was
    /// refused as arithmetic on the column); SUM of one is still refused.
    #[test]
    fn count_of_a_text_column_counts_non_null_rows() {
        let p = plan("SELECT o_orderpriority, COUNT(o_orderpriority) FROM my.orders GROUP BY o_orderpriority", &srcs(), &mut schemas()).unwrap();
        let a = &p.aggs[0];
        assert_eq!(a.ty, Some(Ty::Int));
        let Some(e) = &a.arg else { panic!("an argument") };
        let at = match e {
            VExpr::Case { arms, .. } => match arms[0].0 {
                PExpr::IsNull(i, true) => i,
                _ => panic!("IS NOT NULL"),
            },
            _ => panic!("a CASE"),
        };
        let mut cols: Vec<FinishedCol> = (0..at).map(|_| FinishedCol::I64 { validity: None, data: vec![0, 0] }).collect();
        cols.push(FinishedCol::Utf8 { validity: Some(vec![0b01]), offsets: vec![0, 5, 5], data: b"1-URG".to_vec() });
        let b = ArrowBatch { rows: 2, cols, pre_gids: None };
        assert!(matches!(eval(e, &b, 0).unwrap(), Num::Int(1)));
        assert!(matches!(eval(e, &b, 1).unwrap(), Num::Null));
        assert!(plan("SELECT SUM(o_orderpriority) FROM my.orders", &srcs(), &mut schemas()).is_err());
    }

    #[test]
    fn like_matches_sql() {
        for (t, p, want) in [
            ("PROMO BURNISHED COPPER", "PROMO%", true),
            ("STANDARD PROMO", "PROMO%", false),
            ("STANDARD PROMO", "%PROMO", true),
            ("abc", "a_c", true),
            ("abbc", "a_c", false),
            ("", "%", true),
            ("x", "", false),
            ("forest green", "%green%", true),
            ("ä1b", "_1%", true),
            ("aXbXc", "a%b%c", true),
            ("aXbXd", "a%b%c", false),
        ] {
            assert_eq!(like(t, p), want, "{t:?} LIKE {p:?}");
        }
    }

    /// TPC-H Q14: the CASE's condition is part's (a flag bit at the build),
    /// its results lineitem's; the SELECT is arithmetic over two sums.
    #[test]
    fn tpch_q14_plans_a_build_side_case_and_an_output_expression() {
        let q14 = "SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END) \
            / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue \
            FROM pg.lineitem, my.part WHERE l_partkey = p_partkey \
            AND l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'";
        let p = plan(q14, &srcs(), &mut schemas()).unwrap();
        assert_eq!(p.sides[p.group_side].table, "part");
        assert_eq!(p.sides[p.group_side].flags.len(), 1);
        assert!(matches!(p.aggs[0].arg, Some(VExpr::CaseB { .. })));
        assert_eq!(p.aggs[0].ty, Some(Ty::Dec(4)));
        assert!(matches!(p.out[0].1, OutCol::Expr(_)));
        // The answer of two groups (flag set or not) merged: 100 * 30 / 120.
        let aggs = p.aggs.clone();
        let accs = [Acc::D(300_000), Acc::D(1_200_000)];
        let OutCol::Expr(o) = &p.out[0].1 else { panic!("expr") };
        assert_eq!(oeval(o, &accs, &aggs), Some(25.0));
        assert_eq!(oeval(o, &[Acc::D(1), Acc::D(0)], &aggs), None, "a division by zero is NULL");
        // A CASE over part inside an expression is refused by name.
        let bad_q = q14.replace("SUM(CASE WHEN", "SUM(2 * CASE WHEN");
        assert!(plan(&bad_q, &srcs(), &mut schemas()).is_err());
    }

    /// A date's civil year, either side of the epoch and of leap days.
    #[test]
    fn year_of_days_is_the_civil_year() {
        for (d, y) in [(0, 1970), (-1, 1969), (9131, 1995), (10956, 1999), (10957, 2000), (11016, 2000), (11322, 2000), (11323, 2001), (-719_468, 0)] {
            assert_eq!(year_of_days(d), y, "day {d}");
        }
    }

    /// A derived table in FROM is inlined, and EXTRACT(YEAR …) in it is a
    /// virtual column the GROUP BY (by alias) groups on.
    #[test]
    fn a_derived_table_and_extract_year_plan() {
        let q = "SELECT o_year, SUM(volume) AS v FROM \
            (SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume \
             FROM my.orders o JOIN pg.lineitem l ON o.o_orderkey = l.l_orderkey WHERE o_orderdate < DATE '1996-01-01') AS t \
            GROUP BY o_year ORDER BY o_year";
        let p = plan(q, &srcs(), &mut schemas()).unwrap();
        let gs = &p.sides[p.group_side];
        assert_eq!(gs.table, "orders");
        assert_eq!(gs.virt.len(), 1);
        let g = gs.read[p.groups[0]];
        assert_eq!(gs.schema[g].name, "__year_o_orderdate");
        assert_eq!(gs.conj.len(), 1, "the inner WHERE reaches orders' server");
        assert_eq!(p.out[0].0, "o_year");
        // The server is never asked for the virtual column.
        assert!(gs.read.iter().any(|&c| gs.schema[c].name == "o_orderdate"));
    }

    /// TPC-H Q7: a derived table of six tables (nation twice), GROUP BY on
    /// both parts (the customer's nation at the build, the supplier's and the
    /// ship year at the probe), the nation pair a condition on the groups.
    #[test]
    fn tpch_q7_groups_on_both_parts_with_a_residual() {
        let q7 = "SELECT supp_nation, cust_nation, l_year, SUM(volume) AS revenue FROM \
            (SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation, EXTRACT(YEAR FROM l_shipdate) AS l_year, \
              l_extendedprice * (1 - l_discount) AS volume \
             FROM my.supplier, pg.lineitem, my.orders, pg.customer, my.nation n1, my.nation n2 \
             WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey \
               AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey \
               AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')) \
               AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31') AS shipping \
            GROUP BY supp_nation, cust_nation, l_year ORDER BY supp_nation, cust_nation, l_year";
        let p = plan(q7, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert_eq!((p.sides[0].table.as_str(), p.sides[1].table.as_str()), ("orders", "lineitem"));
        assert_eq!(st.pgroup.len(), 2, "the supplier's nation and the year group at the probe");
        assert!(p.residual.is_some(), "the nation pair filters the groups");
        assert_eq!(p.sides[1].virt.len(), 1, "l_year is lineitem's virtual column");
        let names: Vec<&str> = st.dims.iter().map(|d| d.side.name.as_str()).collect();
        assert!(names.contains(&"n1") && names.contains(&"n2"), "{names:?}");
        assert_eq!(st.gkind, vec![ArrowKind::Utf8, ArrowKind::Utf8, ArrowKind::Int32]);
        // The nation pair's OR implies each nation's own filter, pushed to
        // its server: two nations of 25 load, not all of them.
        for n in ["n1", "n2"] {
            let d = st.dims.iter().find(|d| d.side.name == n).expect("the nation");
            assert_eq!(d.side.conj.len(), 1, "{n}: {:?}", d.side.conj);
            assert!(d.side.conj[0].contains("FRANCE") && d.side.conj[0].contains("GERMANY") && d.side.conj[0].contains(" OR "), "{:?}", d.side.conj);
        }
    }

    /// Two tables grouped on columns of both plan as a star whose probe
    /// part groups (it was refused before probe-side GROUP BY).
    #[test]
    fn two_tables_grouped_on_both_plan_as_a_star() {
        let q = "SELECT o_orderpriority, l_shipdate, COUNT(*) FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey GROUP BY 1, 2";
        let p = plan(q, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert_eq!(st.pgroup.len() + st.gpos.len(), 3, "one GROUP BY column at the probe, two in all");
    }

    /// TPC-H Q8: eight tables, the CASE's condition on the supplier's
    /// nation (a probe-part dimension: a flag in its payload), the year of
    /// the order the GROUP BY.
    #[test]
    fn tpch_q8_flags_a_probe_dimension() {
        let q8 = "SELECT o_year, SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share FROM \
            (SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume, n2.n_name AS nation \
             FROM my.part, my.supplier, pg.lineitem, my.orders, pg.customer, my.nation n1, my.nation n2, my.region \
             WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey AND o_custkey = c_custkey \
               AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' \
               AND s_nationkey = n2.n_nationkey AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31' \
               AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations \
            GROUP BY o_year ORDER BY o_year";
        let p = plan(q8, &srcs(), &mut schemas()).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert_eq!((p.sides[0].table.as_str(), p.sides[1].table.as_str()), ("orders", "lineitem"));
        assert_eq!(st.pflags.len(), 1, "n2's BRAZIL bit rides its payload");
        let d = st.pflags[0].0;
        assert_eq!(st.dims[d].side.name, "n2");
        assert!(st.dims[d].flag);
        assert!(matches!(p.aggs[0].arg, Some(VExpr::CaseB { .. })));
        assert!(matches!(p.out[1].1, OutCol::Expr(_)));
    }

    /// TPC-H Q19: the join repeated in each OR branch comes out; each
    /// server gets the OR of its own branches' conditions; part's become
    /// flag bits, lineitem's are checked per row.
    #[test]
    fn tpch_q19_lifts_the_join_and_matches_branches() {
        let q19 = "SELECT SUM(l_extendedprice * (1 - l_discount)) AS revenue FROM pg.lineitem, my.part WHERE \
            (p_partkey = l_partkey AND p_brand = 'Brand#12' AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') \
              AND l_quantity >= 1 AND l_quantity <= 1 + 10 AND p_size BETWEEN 1 AND 5 \
              AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON') \
            OR (p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK') \
              AND l_quantity >= 10 AND l_quantity <= 10 + 10 AND p_size BETWEEN 1 AND 10 \
              AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON') \
            OR (p_partkey = l_partkey AND p_brand = 'Brand#34' AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG') \
              AND l_quantity >= 20 AND l_quantity <= 20 + 10 AND p_size BETWEEN 1 AND 15 \
              AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON')";
        let p = plan(q19, &srcs(), &mut schemas()).unwrap();
        assert!(p.keys.is_some(), "the join came out of the OR");
        assert_eq!(p.orx.len(), 3);
        assert_eq!(p.sides[p.group_side].table, "part");
        assert_eq!(p.sides[p.group_side].flags.len(), 3);
        assert!(p.orx.iter().all(|x| x.0.is_some() && x.1.is_some()));
        assert_eq!(p.sides[p.group_side].conj.len(), 1, "part's server gets the OR of its branches");
        // lineitem's: the shipmode and shipinstruct every branch shares come
        // out as plain filters, beside the OR of its quantity ranges.
        assert_eq!(p.sides[p.agg_side].conj.len(), 3, "lineitem's too");
    }

    /// The part filter `ABS(x % n) = k` evaluates locally (a stage table
    /// has no server to send it to): negatives by their absolute
    /// remainder, a NULL unknown.
    #[test]
    fn part_filter_evaluates_locally() {
        let e: Expr = sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {})
            .try_with_sql("ABS(t.x % 4) = 1")
            .unwrap()
            .parse_expr()
            .unwrap();
        let Expr::BinaryOp { left, right, .. } = &e else { panic!() };
        let (x, n, k) = part_of(left, right).expect("a part filter");
        assert_eq!((x.to_string().as_str(), n, k), ("t.x", 4, 1));
        assert!(part_of(left, &Expr::Value(Value::Boolean(true).into())).is_none());
        let b = ArrowBatch { rows: 4, cols: vec![FinishedCol::I64 { validity: Some(vec![0b0111]), data: vec![5, -7, 8, 1] }], pre_gids: None };
        let pe = PExpr::Part(0, 4, 1);
        let got: Vec<Option<bool>> = (0..4).map(|r| peval(&pe, &b, r, &[Some(Ty::Int)])).collect();
        assert_eq!(got, vec![Some(true), Some(false), Some(false), None]);
        assert_eq!(peval(&PExpr::Part(0, 4, 3), &b, 1, &[Some(Ty::Int)]), Some(true), "-7 % 4 = -3, ABS 3");
    }

    /// Folded constants, BETWEEN, and trailing spaces in text compares.
    #[test]
    fn local_predicates_fold_and_pad() {
        assert!(matches!(lit(&sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {}).try_with_sql("1 + 10").unwrap().parse_expr().unwrap()), Some(Lit::Num(x)) if x == 11.0));
        let b = ArrowBatch { rows: 1, cols: vec![FinishedCol::Utf8 { validity: None, offsets: vec![0, 10], data: b"AIR       ".to_vec() }], pre_gids: None };
        let pad = Coll { pad: true, ..Coll::default() };
        let pe = PExpr::In(0, vec![Lit::Coll("AIR".into(), pad), Lit::Coll("AIR REG".into(), pad)], false);
        assert_eq!(peval(&pe, &b, 0, &[None]), Some(true), "CHAR(10) 'AIR' padded equals 'AIR'");
        let pe = PExpr::In(0, vec![Lit::Str("AIR".into())], false);
        assert_eq!(peval(&pe, &b, 0, &[None]), Some(false), "VARCHAR 'AIR       ' is not 'AIR'");
        assert_eq!(peval(&PExpr::Like(0, "%R".into(), false, pad), &b, 0, &[None]), Some(true), "CHAR LIKE ignores the padding");
        assert_eq!(peval(&PExpr::Like(0, "%R".into(), false, Coll::default()), &b, 0, &[None]), Some(false), "VARCHAR LIKE does not");
        // A MySQL _ci column: case folds in =, <, IN and LIKE.
        let ci = Coll { ci: true, ..Coll::default() };
        let b = ArrowBatch { rows: 1, cols: vec![FinishedCol::Utf8 { validity: None, offsets: vec![0, 6], data: b"BRAZIL".to_vec() }], pre_gids: None };
        assert_eq!(peval(&PExpr::Cmp(0, BinaryOperator::Eq, Lit::Coll("brazil".into(), ci)), &b, 0, &[None]), Some(true));
        assert_eq!(peval(&PExpr::Cmp(0, BinaryOperator::Eq, Lit::Str("brazil".into())), &b, 0, &[None]), Some(false), "a case-sensitive column does not fold");
        assert_eq!(peval(&PExpr::Cmp(0, BinaryOperator::Lt, Lit::Coll("canada".into(), ci)), &b, 0, &[None]), Some(true));
        assert_eq!(peval(&PExpr::Like(0, "bra%".into(), false, ci), &b, 0, &[None]), Some(true));
        let b = ArrowBatch { rows: 1, cols: vec![FinishedCol::Utf8 { validity: None, offsets: vec![0, "ÉCOLE".len() as i32], data: "ÉCOLE".as_bytes().to_vec() }], pre_gids: None };
        assert_eq!(peval(&PExpr::Cmp(0, BinaryOperator::Eq, Lit::Coll("école".into(), ci)), &b, 0, &[None]), Some(true), "non-ASCII case folds too");
        assert_eq!(peval(&PExpr::Cmp(0, BinaryOperator::Eq, Lit::Coll("ecole".into(), ci)), &b, 0, &[None]), Some(false), "_as_ci keeps accents");
        let ai = Coll { ci: true, ai: true, ..Coll::default() };
        assert_eq!(peval(&PExpr::Cmp(0, BinaryOperator::Eq, Lit::Coll("ecole".into(), ai)), &b, 0, &[None]), Some(true), "_ai_ci: 'ÉCOLE' = 'ecole'");
        assert_eq!(ai.cmp("Straße".as_bytes(), b"STRASSE"), std::cmp::Ordering::Equal, "ß weighs as ss");
        assert_eq!(ai.cmp("Ærø".as_bytes(), b"aero"), std::cmp::Ordering::Equal);
        assert_eq!(peval(&PExpr::Like(0, "%cole".into(), false, ai), &b, 0, &[None]), Some(true), "LIKE folds accents too");
    }

    /// TPC-H Q9: lineitem streams (it joins the most tables), orders builds
    /// (the largest by the catalogs' estimates), partsupp hangs under
    /// lineitem by its two-column key and is filtered by part as it loads,
    /// and the profit reads partsupp's supply cost off its payload.
    #[test]
    fn tpch_q9_plans_a_two_column_key_and_a_lookup() {
        let q9 = "SELECT nation, o_year, SUM(amount) AS sum_profit FROM \
            (SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year, \
              l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount \
             FROM my.part, my.supplier, pg.lineitem, pg.partsupp, my.orders, my.nation \
             WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey \
               AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey \
               AND p_name LIKE '%green%') AS profit \
            GROUP BY nation, o_year ORDER BY nation, o_year DESC";
        let est = |t: &str| match t {
            "lineitem" => 60e6,
            "orders" => 70e6,
            "partsupp" => 52e6,
            "part" => 13e6,
            "supplier" => 6e5,
            _ => 25.0,
        };
        let p = plan_with(q9, &srcs(), &mut schemas(), &mut |_, t| Ok(Some(est(t)))).unwrap();
        let st = p.star.as_ref().expect("a star");
        assert_eq!((p.sides[0].table.as_str(), p.sides[1].table.as_str()), ("orders", "lineitem"));
        let ps = st.dims.iter().position(|d| d.side.table == "partsupp").expect("partsupp");
        assert!(st.dims[ps].key2.is_some(), "partsupp joins by (partkey, suppkey)");
        let part = st.dims.iter().position(|d| d.side.table == "part").expect("part");
        assert!(st.dims[ps].filters.iter().any(|f| f.1 == part), "part filters partsupp as it loads");
        assert_eq!(st.plookups.len(), 1, "ps_supplycost is a lookup column of lineitem");
        assert_eq!(st.pgroup.len(), 1, "nation groups at the probe, the year at the build");
    }

    /// What v1 cannot run is refused before any read, naming it.
    /// HAVING `aggregate op number` is planned (a hidden aggregate when the
    /// SELECT lacks it) and compared exactly on decimals.
    #[test]
    fn having_filters_final_groups_exactly() {
        let p = plan(
            "SELECT o_orderpriority, COUNT(*) FROM my.orders GROUP BY o_orderpriority HAVING SUM(o_shippriority) >= 2 AND COUNT(*) > 1",
            &srcs(),
            &mut schemas(),
        )
        .unwrap();
        assert_eq!(p.having.len(), 2);
        assert_eq!(p.aggs.len(), 2, "the SUM is hidden; the HAVING COUNT(*) is the SELECT's");
        assert_eq!(p.having[1].0, 0, "COUNT(*) reuses the SELECT's accumulator");
        let dec = Agg { f: AggFn::Sum, arg: None, ty: Some(Ty::Dec(2)), txt: None, when: None };
        // 1000.01 > 1000.005 by its last digit; f64 alone would say so too,
        // but 10^20 + 1 vs 10^20 it would not.
        assert!(having_ok(&Acc::D(100001), &dec, star::Op::Gt, &VExpr::Dec(1000005, 3)));
        assert!(!having_ok(&Acc::D(100000), &dec, star::Op::Gt, &VExpr::Dec(1000005, 3)));
        assert!(having_ok(&Acc::D(10i128.pow(22) + 1), &dec, star::Op::Gt, &VExpr::Dec(10i128.pow(20), 0)));
        assert!(!having_ok(&Acc::None, &dec, star::Op::Gt, &VExpr::Int(0)), "NULL fails");
        let cnt = Agg { f: AggFn::CountStar, arg: None, ty: None, txt: None, when: None };
        assert!(having_ok(&Acc::None, &cnt, star::Op::Eq, &VExpr::Int(0)), "an empty COUNT is 0");
        assert!(plan("SELECT o_orderpriority, COUNT(*) FROM my.orders GROUP BY o_orderpriority HAVING COUNT(*) > o_shippriority", &srcs(), &mut schemas()).is_err());
    }

    /// EXTRACT fields and date_trunc units as Postgres defines them (round P
    /// p9, L13a): ISO weeks across a year's edge, days of the week, quarters,
    /// a timestamp's hour and minute, either side of the epoch.
    #[test]
    fn date_parts_and_truncs_are_postgres_s() {
        let d = |y, m, dd| days_of_civil(y, m, dd);
        for (y, m, dd) in [(1970, 1, 1), (1969, 12, 31), (2000, 2, 29), (2024, 2, 29), (1900, 3, 1), (2100, 12, 31)] {
            assert_eq!(civil_of_days(d(y, m, dd)), (y, m, dd));
        }
        let leap = d(2024, 2, 29); // a Thursday
        for (p, want) in [(DPart::Year, 2024), (DPart::Quarter, 1), (DPart::Month, 2), (DPart::Day, 29), (DPart::Dow, 4),
                          (DPart::Isodow, 4), (DPart::Doy, 60), (DPart::Week, 9)] {
            assert_eq!(date_part(p, leap, 0), want, "{p:?}");
        }
        let sun = d(2021, 1, 3);
        assert_eq!((date_part(DPart::Dow, sun, 0), date_part(DPart::Isodow, sun, 0), date_part(DPart::Week, sun, 0)), (0, 7, 53));
        assert_eq!(date_part(DPart::Week, d(2021, 1, 4), 0), 1);
        assert_eq!(date_part(DPart::Week, d(2019, 12, 30), 0), 1, "2019-12-30 is in 2020's week 1");
        assert_eq!(date_part(DPart::Dow, d(1969, 12, 31), 0), 3);
        // MySQL WEEK(d, 0): 2021-01-01 (Fri) before the first Sunday is week
        // 0, 2021-01-03 (Sun) week 1; 2023-01-01 is a Sunday: week 1.
        assert_eq!(date_part(DPart::MyWeek, d(2021, 1, 1), 0), 0);
        assert_eq!(date_part(DPart::MyWeek, d(2021, 1, 3), 0), 1);
        assert_eq!(date_part(DPart::MyWeek, d(2023, 1, 1), 0), 1);
        assert_eq!(date_part(DPart::MyWeek, d(2020, 12, 31), 0), 52);
        let us = (13 * 3600 + 47 * 60 + 5) * 1_000_000;
        assert_eq!((date_part(DPart::Hour, leap, us), date_part(DPart::Minute, leap, us)), (13, 47));
        assert_eq!(date_trunc_of(DPart::Week, sun, 0).0, d(2020, 12, 28));
        assert_eq!(date_trunc_of(DPart::Quarter, d(2024, 8, 15), 0).0, d(2024, 7, 1));
        assert_eq!(date_trunc_of(DPart::Year, d(1969, 12, 31), 0).0, d(1969, 1, 1));
        assert_eq!(date_trunc_of(DPart::Hour, leap, us), (leap, 13 * 3_600_000_000));
        // A timestamp before the epoch: its day and time of day by floor.
        let c = dpart_col(&FinishedCol::I64 { validity: None, data: vec![-1] }, true, DPart::Hour, false);
        assert!(matches!(c, FinishedCol::I32 { ref data, .. } if data == &vec![23]));
        let t = dpart_col(&FinishedCol::I64 { validity: None, data: vec![leap * DAY_US + us] }, true, DPart::Minute, true);
        assert!(matches!(t, FinishedCol::I64 { ref data, .. } if data == &vec![leap * DAY_US + (13 * 3600 + 47 * 60) * 1_000_000]));
        // Planned as virtual columns; GROUP BY the expression, its alias or its
        // position; ORDER BY the expression.
        for q in [
            "SELECT EXTRACT(MONTH FROM o_orderdate) AS m, COUNT(*) FROM my.orders GROUP BY m ORDER BY m",
            "SELECT EXTRACT(QUARTER FROM o_orderdate), COUNT(*) FROM my.orders GROUP BY EXTRACT(QUARTER FROM o_orderdate) \
             ORDER BY EXTRACT(QUARTER FROM o_orderdate) DESC LIMIT 2",
            "SELECT date_trunc('month', o_orderdate) AS mo, SUM(o_totalprice) FROM my.orders GROUP BY 1 ORDER BY 1",
        ] {
            let p = plan(q, &srcs(), &mut schemas()).unwrap_or_else(|e| panic!("{q}: {e}"));
            assert_eq!(p.sides[p.group_side].virt.len(), 1, "{q}");
            assert_eq!(p.order.len(), 1, "{q}");
        }
        for (q, want) in [
            ("SELECT EXTRACT(HOUR FROM o_orderdate) AS h, COUNT(*) FROM my.orders GROUP BY h", "has no time of day"),
            ("SELECT EXTRACT(EPOCH FROM o_orderdate) AS h, COUNT(*) FROM my.orders GROUP BY h", "EXTRACT(EPOCH)"),
            ("SELECT date_trunc('decade', o_orderdate) AS h, COUNT(*) FROM my.orders GROUP BY h", "date_trunc takes a unit"),
            ("SELECT EXTRACT(MONTH FROM o_custkey) AS h, COUNT(*) FROM my.orders GROUP BY h", "of the Int64 column"),
            ("SELECT EXTRACT(DOW FROM o_orderdate) AS h, COUNT(*) FROM my.orders GROUP BY h", "MySQL's EXTRACT has no Dow"),
            ("SELECT date_trunc('week', o_orderdate) AS h, COUNT(*) FROM my.orders GROUP BY h", "MySQL has no date_trunc"),
        ] {
            let e = plan(q, &srcs(), &mut schemas()).err().map(|e| e.to_string()).unwrap_or_default();
            assert!(e.contains(want), "{q}: {e}");
        }
    }

    /// MIN/MAX of text (round P p8): answered under a byte collation, by
    /// bytes (PAD SPACE: trailing spaces do not count), NULLs skipped, a
    /// group of NULLs NULL; refused by name under a locale, a case-insensitive
    /// collation, in arithmetic and in HAVING.
    #[test]
    fn min_max_of_text_under_a_byte_collation() {
        use std::cmp::Ordering as O;
        assert_eq!(txt_cmp(b"a", b"a  ", Pad::Space), O::Equal);
        assert_eq!(txt_cmp(b"a", b"a  ", Pad::Strip), O::Equal);
        assert_eq!(txt_cmp(b"a", b"a  ", Pad::No), O::Less);
        assert_eq!(txt_cmp(b"a\t", b"a", Pad::Space), O::Less, "MySQL PAD SPACE: below a space is lower");
        assert_eq!(txt_cmp(b"a", b"a\t", Pad::Space), O::Greater);
        assert_eq!(txt_cmp(b"a\t", b"a", Pad::Strip), O::Greater, "Postgres bpchar: spaces stripped, then bytes");
        assert_eq!(txt_cmp(b"", b"\t    ", Pad::Strip), O::Less, "QA: '' before a tab in bpchar");
        assert_eq!(txt_cmp(b"", b"\t    ", Pad::Space), O::Greater);
        assert_eq!(txt_cmp(b"ab", b"a b", Pad::Space), O::Greater);
        assert_eq!(txt_cmp(b"B", b"a", Pad::No), O::Less, "bytes, not case");
        let c = Coll { pad: true, ..Coll::default() };
        assert_ne!(c.fold(b"a\t"), c.fold(b"a"), "a trailing tab is not padding");
        assert_eq!(c.fold(b"a  "), c.fold(b"a"));
        let led = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(TEXT_BYTES.scope(led.clone(), async {
            for (f, want) in [(AggFn::Min, &b"B"[..]), (AggFn::Max, &b"z"[..])] {
                let mut a = Acc::None;
                for v in [None, Some(&b"m"[..]), Some(b"z"), None, Some(b"B"), Some(b"a")] {
                    fold_text(&mut a, f, Pad::No, v).unwrap();
                }
                let Acc::T(t) = &a else { panic!("a text accumulator") };
                assert_eq!(&*t.v, want);
                assert_eq!(text_bytes(), txt_cost(1));
                // Merged with another group's: the lower (higher) wins.
                let ag = Agg { f, arg: None, ty: None, txt: Some(Pad::No), when: None };
                let mut b = Acc::None;
                fold_text(&mut b, f, Pad::No, Some(b"A")).unwrap();
                merge_acc(&mut a, b, &ag).unwrap();
                let Acc::T(t) = &a else { panic!("a text accumulator") };
                assert_eq!(&*t.v, if f == AggFn::Min { &b"A"[..] } else { &b"z"[..] });
                let mut n = Acc::None;
                fold_text(&mut n, f, Pad::No, None).unwrap();
                assert!(matches!(n, Acc::None), "only NULLs: NULL");
                merge_acc(&mut n, a, &ag).unwrap();
                assert!(matches!(n, Acc::T(_)));
            }
        }));
        assert_eq!(led.load(std::sync::atomic::Ordering::Relaxed), 0, "every value given back when dropped");
        let mut schemas = |_u: &str, t: &str| -> Result<Vec<ArrowField>> {
            let b = f("s", ArrowKind::Utf8);
            let mut l = f("s", ArrowKind::Utf8);
            l.locale = Some("en_US.utf8".into());
            let mut c = f("s", ArrowKind::Utf8);
            c.ci = true;
            Ok(vec![f("k", ArrowKind::Int64), match t { "byt" => b, "loc" => l, _ => c }, f("d", ArrowKind::Date32)])
        };
        let src = srcs();
        let p = plan("SELECT k, MIN(s), MAX(s) FROM pg.byt GROUP BY k", &src, &mut schemas).unwrap();
        assert_eq!(p.aggs[0].txt, Some(Pad::No));
        assert_eq!(p.aggs[1].f, AggFn::Max);
        // MIN/MAX of a date answers in its own kind (p11), not as arithmetic.
        let p = plan("SELECT k, MIN(d) AS lo, MAX(d) AS hi FROM pg.byt GROUP BY k", &src, &mut schemas).unwrap();
        assert_eq!((p.aggs[0].when, p.aggs[0].ty), (Some(ArrowKind::Date32), Some(Ty::Int)));
        assert!(plan("SELECT k, MAX(d) + 1 FROM pg.byt GROUP BY k", &src, &mut schemas).is_err(), "a date is not a number");
        for (q, want) in [
            ("SELECT MIN(s) FROM pg.loc", "en_US.utf8 does not order text by its bytes"),
            ("SELECT MAX(s) FROM pg.ci", "case-insensitive does not order"),
            ("SELECT k, MIN(s) || 'x' FROM pg.byt GROUP BY k", ""),
            ("SELECT k, MIN(s) + 1 FROM pg.byt GROUP BY k", "in arithmetic"),
            ("SELECT k, COUNT(*) FROM pg.byt GROUP BY k HAVING MAX(s) > 3", "a timestamp against a number"),
        ] {
            let e = plan(q, &src, &mut schemas).err().map(|e| e.to_string()).unwrap_or_default();
            assert!(!e.is_empty() && e.contains(want), "{q}: {e}");
        }
    }

    #[test]
    fn unsupported_shapes_are_refused_by_name() {
        for (q, want) in [
            ("SELECT * FROM pg.lineitem", "SELECT *"),
            ("SELECT l_orderkey FROM pg.lineitem", "neither aggregated nor in GROUP BY"),
            ("SELECT COUNT(*) FROM pg.lineitem l LEFT JOIN my.orders o ON l.l_orderkey = o.o_orderkey", "INNER JOIN"),
            ("SELECT COUNT(*) FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey WHERE l.l_discount + 1 > o.o_orderkey", "names more than one table"),
            ("SELECT COUNT(*) FROM xx.lineitem", "not in sources="),
            ("SELECT COUNT(*) FROM pg.lineitem; DROP TABLE x", "exactly one SELECT"),
        ] {
            let e = plan(q, &srcs(), &mut schemas()).err().map(|e| e.to_string()).unwrap_or_default();
            assert!(e.contains(want), "{q}: {e}");
        }
    }

    /// A comparison of a column of each table runs only between kinds that
    /// compare as the servers would: numbers (exact or float), two dates,
    /// two timestamps of one kind. A date against an integer, or text under
    /// collations apitap does not apply here, is refused by name.
    #[test]
    fn a_cross_table_compare_of_unlike_kinds_is_refused() {
        let j = "SELECT COUNT(*) FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey WHERE ";
        for c in ["l.l_shipdate > o.o_orderkey", "l.l_shipmode <> o.o_orderpriority", "l.l_shipmode < o.o_orderpriority",
                  "l.l_suppkey <> o.o_orderpriority", "o.o_orderdate < l.l_extendedprice"] {
            let e = plan(&format!("{j}{c}"), &srcs(), &mut schemas()).err().map(|e| e.to_string()).unwrap_or_default();
            assert!(e.contains("a comparison of") && e.contains("is not supported"), "{c}: {e}");
        }
        for c in ["l.l_shipdate > o.o_orderdate", "l.l_extendedprice > o.o_totalprice", "l.l_suppkey <> o.o_custkey",
                  "l.l_quantity < o.o_shippriority"] {
            assert!(plan(&format!("{j}{c}"), &srcs(), &mut schemas()).is_ok(), "{c}");
        }
    }

    /// A join key is an integer on a server's side: a text key there was
    /// matched as an integer range (0 rows, or the server's own `text >=
    /// integer` error) — D2. Text keys from a source without a server (a
    /// sheet, a CSV) are read as integers and stay allowed.
    #[test]
    fn a_text_join_key_on_a_server_is_refused() {
        let j = "SELECT COUNT(*) FROM pg.lineitem l JOIN my.orders o ON ";
        for on in ["l.l_shipmode = o.o_orderpriority", "l.l_orderkey = o.o_orderpriority", "o.o_orderpriority = l.l_orderkey"] {
            let e = plan(&format!("{j}{on}"), &srcs(), &mut schemas()).err().map(|e| e.to_string()).unwrap_or_default();
            assert!(e.contains("a join key") && e.contains("is not supported"), "{on}: {e}");
        }
        assert!(plan(&format!("{j}l.l_orderkey = o.o_orderkey"), &srcs(), &mut schemas()).is_ok());
    }

    /// Decimal arithmetic is exact: 1234.56 * (1 - 0.07) = 1148.1408 at scale 4.
    #[test]
    fn decimal_arithmetic_is_exact() {
        let b = ArrowBatch {
            rows: 1,
            cols: vec![
                FinishedCol::Dec128 { validity: None, data: vec![123456] },
                FinishedCol::Dec128 { validity: None, data: vec![7] },
            ],
         pre_gids: None };
        let e = VExpr::Bin(
            Box::new(VExpr::Col(0, ArrowKind::Decimal { p: 15, s: 2 })),
            '*',
            Box::new(VExpr::Bin(Box::new(VExpr::Int(1)), '-', Box::new(VExpr::Col(1, ArrowKind::Decimal { p: 15, s: 2 })))),
        );
        assert_eq!(type_of(&e).unwrap(), Ty::Dec(4));
        match eval(&e, &b, 0).unwrap() {
            Num::Dec(v) => assert_eq!(v, 11481408),
            other => panic!("{other:?}"),
        }
    }

    /// The batch-at-once evaluation gives the row way's value, NULL and
    /// error on every row: decimal and integer columns with NULLs, nested
    /// arithmetic, a negation, literals, and an integer overflow.
    #[test]
    fn exact_batch_eval_equals_the_row_way() {
        let d = ArrowKind::Decimal { p: 15, s: 2 };
        let n = 300;
        let mut seed = 7u64;
        let mut next = |m: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % m
        };
        let bm = |v: &[bool]| {
            let mut b = vec![0u8; v.len().div_ceil(8)];
            for (i, &x) in v.iter().enumerate() {
                if x {
                    b[i / 8] |= 1 << (i % 8);
                }
            }
            b
        };
        let (va, vb, vc): (Vec<bool>, Vec<bool>, Vec<bool>) =
            ((0..n).map(|_| next(9) != 0).collect(), (0..n).map(|_| next(7) != 0).collect(), (0..n).map(|_| next(5) != 0).collect());
        let b = ArrowBatch {
            rows: n,
            cols: vec![
                FinishedCol::Dec128 { validity: Some(bm(&va)), data: (0..n).map(|_| next(2_000_000) as i128 - 1_000_000).collect() },
                FinishedCol::Dec128 { validity: Some(bm(&vb)), data: (0..n).map(|_| next(100) as i128).collect() },
                FinishedCol::I64 { validity: Some(bm(&vc)), data: (0..n).map(|_| next(1000) as i64 - 500).collect() },
                FinishedCol::I64 { validity: None, data: (0..n).map(|r| if r == 17 { i64::MAX } else { 3 }).collect() },
            ],
            pre_gids: None,
        };
        let col = |i: usize, k| Box::new(VExpr::Col(i, k));
        let bin = |l, o, r| Box::new(VExpr::Bin(l, o, r));
        let cases: Vec<VExpr> = vec![
            *bin(col(0, d), '*', bin(Box::new(VExpr::Int(1)), '-', col(1, d))),
            *bin(bin(col(0, d), '+', col(2, ArrowKind::Int64)), '-', Box::new(VExpr::Dec(125, 3))),
            VExpr::Neg(bin(col(2, ArrowKind::Int64), '*', col(2, ArrowKind::Int64))),
            *bin(col(2, ArrowKind::Int64), '-', Box::new(VExpr::Neg(col(1, d)))),
            *bin(Box::new(VExpr::Dec(-31, 1)), '*', col(0, d)),
            *bin(Box::new(VExpr::Dec(7, 1)), '+', col(2, ArrowKind::Int64)),
            *bin(col(1, d), '-', Box::new(VExpr::Int(2))),
            *bin(col(3, ArrowKind::Int64), '*', Box::new(VExpr::Int(5))),
        ];
        for (ci, e) in cases.iter().enumerate() {
            let fast = eval_exact(e, &b);
            let rows: Result<Vec<Num>> = (0..n).map(|r| eval(e, &b, r)).collect();
            match (fast, rows) {
                (Ok(Some((v, ok))), Ok(rows)) => {
                    for r in 0..n {
                        match rows[r] {
                            Num::Null => assert!(!ok[r], "case {ci} row {r}: NULL"),
                            Num::Int(x) => assert!(ok[r] && v[r] == i128::from(x), "case {ci} row {r}"),
                            Num::Dec(x) => assert!(ok[r] && v[r] == x, "case {ci} row {r}"),
                            Num::Float(_) => panic!("case {ci}: a float"),
                        }
                    }
                }
                (Err(a), Err(c)) => assert_eq!(a.to_string(), c.to_string(), "case {ci}"),
                (f, r) => panic!("case {ci}: batch {:?} vs rows {:?}", f.map(|x| x.is_some()), r.map(|x| x.len())),
            }
        }
        // The overflow case did fail both ways.
        assert!(eval_exact(&cases[cases.len() - 1], &b).is_err());
    }

    /// The build budget prices the structure the build would pick: the 5 GB
    /// case's 3.66M keys over a 30.1M range with 5 groups cost the pairs plus
    /// a 30 MB direct array (fits a 256 MiB cage's 40%), not a hash entry each.
    #[test]
    fn build_cost_prices_the_direct_array() {
        let n = 3_661_626;
        let c = build_cost(n, n, 5, 1, 30_140_292, 64 << 20);
        assert!(c < 102 << 20, "{c}");
        assert_eq!(c, 16 * n as u64 + 30_140_292);
        // A sparse range prices the hash map.
        assert_eq!(build_cost(10, 10, 5, 0, 1 << 40, 64 << 20), 160 + 240);
    }

    /// The build structure: a dense key range goes direct at the narrowest
    /// width; a sparse one hashes; repeated keys map to every group they carry.
    #[test]
    fn direct4_pack_lookup_bounds_and_odd_even_lengths() {
        for len in [1usize, 2, 7, 8, 17, 100] {
            let mut nibs = vec![0xFFu8; len.div_ceil(2)];
            let lo = 1000i64;
            let mut expected: Vec<(i64, u32)> = Vec::new();
            for i in (0..len).step_by(3) {
                let g = (i % 15) as u32;
                let sh = (i & 1) << 2;
                nibs[i >> 1] = (nibs[i >> 1] & !(0x0F << sh)) | ((g as u8) << sh);
                expected.push((lo + i as i64, g));
            }
            let km = KeyMap::Direct4(lo, len, Arc::new(nibs));
            assert_eq!(km.keys(), expected.len());
            assert_eq!(km.get(lo - 1), None);
            assert_eq!(km.get(lo + len as i64), None);
            for i in 0..len {
                let k = lo + i as i64;
                let want = expected.iter().find(|&&(ek, _)| ek == k).map(|&(_, g)| g);
                assert_eq!(km.get(k), want, "len={len} i={i}");
            }
            let mut seen = Vec::new();
            km.for_each_key(|k| seen.push(k));
            let exp_keys: Vec<i64> = expected.iter().map(|&(k, _)| k).collect();
            assert_eq!(seen, exp_keys);
            assert_eq!(km.key_bounds(), Some((*exp_keys.first().unwrap(), *exp_keys.last().unwrap())));
        }
        let empty = KeyMap::Direct4(50, 11, Arc::new(vec![0xFFu8; 6]));
        assert_eq!(empty.keys(), 0);
        assert_eq!(empty.key_bounds(), None);
    }

    #[test]
    fn build_map_picks_direct_or_hash_and_keeps_every_match() {
        let m = build_map(&mut [(10, 0), (11, 1), (13, 2)], 3);
        assert!(m.multi.is_none() && matches!(m.map, KeyMap::Direct8(10, _)));
        assert!(matches!(m.look(13), Look::One(2)) && matches!(m.look(12), Look::Miss));
        let m = build_map(&mut [(0, 0), (1 << 40, 1)], 2);
        assert!(matches!(m.map, KeyMap::Hash(_)) && matches!(m.look(1 << 40), Look::One(1)));
        let m = build_map(&mut [(5, 0), (7, 2), (5, 1), (5, 0)], 3);
        match m.look(5) {
            Look::Many(g) => assert_eq!(g, [0, 1, 0]),
            _ => panic!("key 5 repeats"),
        }
        assert!(matches!(m.look(7), Look::Many(&[2])) && matches!(m.look(6), Look::Miss));
    }

    #[test]
    fn key_col_and_fast_arg_match_key_at_and_eval_with_nulls() {
        let b = ArrowBatch {
            rows: 3,
            cols: vec![
                FinishedCol::I32 { validity: Some(vec![0b101]), data: vec![10, 99, -5] },
                FinishedCol::I64 { validity: None, data: vec![100, 200, 300] },
                FinishedCol::Dec128 { validity: Some(vec![0b011]), data: vec![125, 250, 999] },
                FinishedCol::Utf8 { validity: None, offsets: vec![0, 2, 2, 4], data: b"42-7".to_vec() },
            ],
         pre_gids: None };
        for c in [0usize, 1, 3] {
            let kc = KeyCol::new(&b.cols[c]);
            for r in 0..b.rows {
                assert_eq!(kc.get(r).unwrap(), key_at(&b.cols[c], r).unwrap(), "col={c} r={r}");
            }
        }
        let aggs = vec![
            Agg { f: AggFn::CountStar, arg: None, ty: Some(Ty::Int), txt: None, when: None },
            Agg { f: AggFn::Sum, arg: Some(VExpr::Col(1, ArrowKind::Int64)), ty: Some(Ty::Int), txt: None, when: None },
            Agg { f: AggFn::Sum, arg: Some(VExpr::Col(2, ArrowKind::Decimal { p: 18, s: 2 })), ty: Some(Ty::Dec(2)), txt: None, when: None },
        ];
        let (epool, fas) = FastArg::bind_all(&aggs, &b, true);
        for (a, fa) in aggs.iter().zip(&fas) {
            for r in 0..b.rows {
                let got = fa.at(a, &b, &epool, r).unwrap();
                let want = a.arg.as_ref().map_or(Num::Null, |e| eval(e, &b, r).unwrap());
                assert_eq!(format!("{got:?}"), format!("{want:?}"), "r={r}");
            }
        }
    }

    #[test]
    fn where_key_bounds_clamp_join_range() {
        let parse_where = |sql: &str| -> Vec<Expr> {
            let mut stmts = sqlparser::parser::Parser::parse_sql(
                &sqlparser::dialect::PostgreSqlDialect {},
                sql,
            )
            .unwrap();
            let Statement::Query(q) = stmts.remove(0) else { panic!() };
            let SetExpr::Select(sel) = *q.body else { panic!() };
            sel.selection.into_iter().collect()
        };
        let c1 = parse_where("SELECT 1 FROM t p WHERE p.id <= 5000000");
        let b1 = key_bounds_from_conj(&c1, "id");
        assert_eq!(b1, Some((None, Some(5_000_000))));
        assert!(matches!(clamp_kr(Kr::Known(1, 11_800_000), b1), Kr::Known(1, 5_000_000)));
        assert!(matches!(clamp_kr(Kr::Unknown, b1), Kr::Unknown));

        let c2 = parse_where("SELECT 1 FROM t WHERE id > 10 AND 100 >= id");
        let b2 = key_bounds_from_conj(&c2, "id");
        assert_eq!(b2, Some((Some(11), Some(100))));
        assert!(matches!(clamp_kr(Kr::Known(1, 1000), b2), Kr::Known(11, 100)));

        let c3 = parse_where("SELECT 1 FROM t WHERE id BETWEEN -5 AND 50 AND id > 60");
        assert_eq!(key_bounds_from_conj(&c3, "id"), None);
        assert!(matches!(clamp_kr(Kr::Known(1, 100), None), Kr::Empty));
    }

    #[test]
    fn b225_unit_source_timeout_sql_and_error_mapping() {
        // Postgres SQL uses transaction-local `set_config(..., true)` and preserves
        // shorter customer-configured `statement_timeout` via `s > 0 AND s < ms`.
        let pg_sql = crate::source::postgres::pg_local_timeout_sql(75_000);
        assert!(pg_sql.contains("set_config('statement_timeout'"), "{pg_sql}");
        assert!(pg_sql.contains("s > 0 AND s < 75000"), "{pg_sql}");
        assert!(pg_sql.contains(", true)"), "{pg_sql}");

        // MySQL SQL uses `max_execution_time` in ms and preserves shorter session limit.
        let my_sql = crate::source::mysql::mysql_set_timeout_sql(false, 75_000);
        assert!(my_sql.contains("@@SESSION.max_execution_time"), "{my_sql}");
        assert!(my_sql.contains("< 75000"), "{my_sql}");
        assert!(crate::source::mysql::mysql_restore_timeout_sql(false).contains("max_execution_time"));

        // MariaDB SQL uses `max_statement_time` in seconds and preserves shorter session limit.
        let md_sql = crate::source::mysql::mysql_set_timeout_sql(true, 1_500);
        assert!(md_sql.contains("@@SESSION.max_statement_time"), "{md_sql}");
        assert!(md_sql.contains("1.500"), "{md_sql}");
        assert!(crate::source::mysql::mysql_restore_timeout_sql(true).contains("max_statement_time"));

        // Source timeout messages normalize cleanly when deadline is active, and stay raw when None.
        let dl_expired = Some(std::time::Instant::now() - std::time::Duration::from_secs(1));
        let dl_future = Some(std::time::Instant::now() + std::time::Duration::from_secs(60));
        for raw in [
            "pg read: ERROR: canceling statement due to statement timeout (SQLSTATE 57014)",
            "mysql read: Query execution was interrupted, maximum statement execution time exceeded (3024)",
            "mysql read: Query execution was interrupted (max_statement_time exceeded) (1969)",
        ] {
            assert!(crate::read::is_source_timeout_message(raw), "must detect: {raw}");
            let mapped = crate::read::map_source_timeout_err(Error::Transfer(raw.into()), dl_expired);
            assert!(mapped.to_string().contains("sql: query timed out"), "{mapped}");
            let mapped_shorter = crate::read::map_source_timeout_err(Error::Transfer(raw.into()), dl_future);
            assert!(
                mapped_shorter.to_string().contains("stopped by source database statement timeout limit"),
                "{mapped_shorter}"
            );
            let untouched = crate::read::map_source_timeout_err(Error::Transfer(raw.into()), None);
            assert_eq!(untouched.to_string(), Error::Transfer(raw.into()).to_string());
        }
    }

    #[tokio::test]
    #[ignore = "requires live Postgres 16 + MySQL 8.4 (TEST_PG_DSN, TEST_MY_DSN)"]
    async fn b225_real_db_source_timeouts_and_zero_leakage() {
        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let pg_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&pg_dsn)
            .await
            .unwrap();
        let my_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .unwrap();

        let tag = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 100_000;
        let pg_tbl = format!("b225_pg_{tag}");
        let my_tbl = format!("b225_my_{tag}");

        // Setup small PG & MySQL tables with a slow view / slow predicate
        sqlx::query(&format!("DROP VIEW IF EXISTS public.\"{pg_tbl}_slow\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{pg_tbl}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{pg_tbl}\" (id INT PRIMARY KEY, v INT)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO public.\"{pg_tbl}\" SELECT g, g FROM generate_series(1, 5) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        // View that sleeps 2s per row (total 10s for 5 rows)
        sqlx::query(&format!(
            "CREATE VIEW public.\"{pg_tbl}_slow\" AS SELECT id, v FROM public.\"{pg_tbl}\" WHERE pg_sleep(2.0) IS NOT NULL"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();

        sqlx::query(&format!("DROP VIEW IF EXISTS `{my_tbl}_slow`"))
            .execute(&my_pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_tbl}`"))
            .execute(&my_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_tbl}` (id INT PRIMARY KEY, v INT)"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_tbl}` VALUES (1,1),(2,2),(3,3),(4,4),(5,5)"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        // View that sleeps 2s per row (total 10s for 5 rows)
        sqlx::query(&format!(
            "CREATE VIEW `{my_tbl}_slow` AS SELECT id, v FROM `{my_tbl}` WHERE SLEEP(2) = 0"
        ))
        .execute(&my_pool)
        .await
        .unwrap();

        let mut sources = HashMap::new();
        sources.insert("pg".to_string(), pg_dsn.clone());
        sources.insert("my".to_string(), my_dsn.clone());

        // 1. Postgres slow query with 1.5s timeout -> stops cleanly ~1.5s, 0 lingering queries on PG
        let t0 = std::time::Instant::now();
        let pg_err = match run_with_timeout(
            &format!("SELECT SUM(v) FROM pg.{pg_tbl}_slow"),
            &sources,
            Some(std::time::Duration::from_millis(1500)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("PG slow view must time out at 1.5s"),
        };
        let pg_elapsed = t0.elapsed().as_secs_f64();
        assert!(pg_err.contains("sql: query timed out"), "unexpected PG err: {pg_err}");
        assert!(pg_elapsed < 6.0, "PG timeout took too long: {pg_elapsed:.2}s");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let (pg_active,): (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%{pg_tbl}_slow%' AND pid <> pg_backend_pid()"
        ))
        .fetch_one(&pg_pool)
        .await
        .unwrap();
        assert_eq!(pg_active, 0, "PG query must not linger after timeout");
        eprintln!("[b225] PASS 1: Postgres timed out in {pg_elapsed:.2}s, 0 active lingering queries");

        // 2. Untimed query on Postgres right after (running > 1.5s, ~2.2s with 1 row) -> succeeds (no timeout leak!)
        sqlx::query(&format!(
            "CREATE OR REPLACE VIEW public.\"{pg_tbl}_slow\" AS SELECT id, v FROM public.\"{pg_tbl}\" WHERE id = 1 AND pg_sleep(2.2) IS NOT NULL"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let pg_ok = run(&format!("SELECT SUM(v) FROM pg.{pg_tbl}_slow"), &sources)
            .await
            .expect("untimed PG query after timed query must not inherit 1.5s timeout");
        assert_eq!(pg_ok.batch.rows, 1);
        eprintln!("[b225] PASS 2: Postgres untimed query (>2.2s) succeeded with zero timeout leakage");

        // 3. MySQL slow query with 1.5s timeout -> stops cleanly ~1.5s, 0 lingering queries on MySQL
        let t1 = std::time::Instant::now();
        let my_err = match run_with_timeout(
            &format!("SELECT SUM(v) FROM my.{my_tbl}_slow"),
            &sources,
            Some(std::time::Duration::from_millis(1500)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("MySQL slow view must time out at 1.5s"),
        };
        let my_elapsed = t1.elapsed().as_secs_f64();
        assert!(my_err.contains("sql: query timed out"), "unexpected MySQL err: {my_err}");
        assert!(my_elapsed < 6.0, "MySQL timeout took too long: {my_elapsed:.2}s");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let (my_active,): (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%{my_tbl}_slow%' AND ID <> CONNECTION_ID()"
        ))
        .fetch_one(&my_pool)
        .await
        .unwrap();
        assert_eq!(my_active, 0, "MySQL query must not linger after timeout");
        eprintln!("[b225] PASS 3: MySQL timed out in {my_elapsed:.2}s, 0 active lingering queries");

        // 4. Untimed query on MySQL right after (~2.2s) -> succeeds (no timeout leak!)
        sqlx::query(&format!(
            "CREATE OR REPLACE VIEW `{my_tbl}_slow` AS SELECT id, v FROM `{my_tbl}` WHERE id = 1 AND SLEEP(2.2) = 0"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        let my_ok = run(&format!("SELECT SUM(v) FROM my.{my_tbl}_slow"), &sources)
            .await
            .expect("untimed MySQL query after timed query must not inherit 1.5s timeout");
        assert_eq!(my_ok.batch.rows, 1);
        eprintln!("[b225] PASS 4: MySQL untimed query (>2.2s) succeeded with zero timeout leakage");

        // 5. Cross-source JOIN with 1.5s timeout -> stops cleanly
        sqlx::query(&format!(
            "CREATE OR REPLACE VIEW public.\"{pg_tbl}_slow\" AS SELECT id, v FROM public.\"{pg_tbl}\" WHERE pg_sleep(2.0) IS NOT NULL"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let join_err = match run_with_timeout(
            &format!("SELECT SUM(b.v) FROM pg.{pg_tbl}_slow a JOIN my.{my_tbl} b ON a.id = b.id"),
            &sources,
            Some(std::time::Duration::from_millis(1500)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("Cross-source JOIN must time out at 1.5s"),
        };
        assert!(join_err.contains("sql: query timed out"), "unexpected JOIN err: {join_err}");
        eprintln!("[b225] PASS 5: Cross-source JOIN timed out cleanly");

        // 6. Shorter customer PG role/session statement_timeout (1s via URL options) is
        //    preserved even when sql_run_with_timeout asks for 10s!
        let sep = if pg_dsn.contains('?') { '&' } else { '?' };
        let pg_short_dsn = format!("{pg_dsn}{sep}options=-c%20statement_timeout%3D900ms");
        let mut short_sources = HashMap::new();
        short_sources.insert("pg".to_string(), pg_short_dsn);
        let t2 = std::time::Instant::now();
        let short_err = match run_with_timeout(
            &format!("SELECT SUM(v) FROM pg.{pg_tbl}_slow"),
            &short_sources,
            Some(std::time::Duration::from_secs(10)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("shorter customer PG statement_timeout (900ms) must fire before 10s"),
        };
        let short_elapsed = t2.elapsed().as_secs_f64();
        assert!(
            short_err.contains("stopped by source database statement timeout limit"),
            "unexpected shorter-limit PG err: {short_err}"
        );
        assert!(short_elapsed < 4.0, "shorter customer PG limit took too long: {short_elapsed:.2}s");
        eprintln!("[b225] PASS 6: Shorter customer PG statement_timeout (900ms vs 10s) preserved ({short_elapsed:.2}s)");

        // 7. IN (SELECT ...) slow subquery on Postgres -> times out cleanly, 0 lingering
        let t_in = std::time::Instant::now();
        let in_err = match run_with_timeout(
            &format!("SELECT SUM(v) FROM my.{my_tbl} WHERE id IN (SELECT id FROM pg.{pg_tbl}_slow)"),
            &sources,
            Some(std::time::Duration::from_millis(1500)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("IN (SELECT ...) over slow PG view must time out at 1.5s"),
        };
        let in_elapsed = t_in.elapsed().as_secs_f64();
        assert!(in_err.contains("sql: query timed out"), "unexpected IN err: {in_err}");
        assert!(in_elapsed < 6.0, "IN subquery timeout took too long: {in_elapsed:.2}s");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let (pg_in_active,): (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%{pg_tbl}_slow%' AND pid <> pg_backend_pid()"
        ))
        .fetch_one(&pg_pool)
        .await
        .unwrap();
        assert_eq!(pg_in_active, 0, "PG IN subquery must not linger");
        eprintln!("[b225] PASS 7: IN (SELECT ...) timed out in {in_elapsed:.2}s, 0 active lingering");

        // 8. HAVING subquery on Postgres -> times out cleanly, 0 lingering
        let t_hav = std::time::Instant::now();
        let hav_err = match run_with_timeout(
            &format!("SELECT SUM(v) FROM my.{my_tbl} WHERE id IN (SELECT id FROM pg.{pg_tbl}_slow GROUP BY id HAVING SUM(v) > 0)"),
            &sources,
            Some(std::time::Duration::from_millis(1500)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("HAVING subquery over slow PG view must time out at 1.5s"),
        };
        let hav_elapsed = t_hav.elapsed().as_secs_f64();
        assert!(hav_err.contains("sql: query timed out"), "unexpected HAVING err: {hav_err}");
        assert!(hav_elapsed < 6.0, "HAVING subquery timeout took too long: {hav_elapsed:.2}s");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let (pg_hav_active,): (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%{pg_tbl}_slow%' AND pid <> pg_backend_pid()"
        ))
        .fetch_one(&pg_pool)
        .await
        .unwrap();
        assert_eq!(pg_hav_active, 0, "PG HAVING subquery must not linger");
        eprintln!("[b225] PASS 8: HAVING subquery timed out in {hav_elapsed:.2}s, 0 active lingering");

        // 9. Spawned unindexed probe MIN/MAX (`tokio::spawn(key_range_of(..., dl))`) -> times out cleanly, 0 lingering
        let t_kr = std::time::Instant::now();
        let dl_kr = Some(std::time::Instant::now() + std::time::Duration::from_millis(1500));
        let kr_res = tokio::spawn(key_range_of(
            Dialect::Pg,
            "pg".to_string(),
            pg_dsn.clone(),
            format!("public.{pg_tbl}_slow"),
            "id".to_string(),
            dl_kr,
        ))
        .await
        .unwrap();
        let kr_err = kr_res.expect_err("spawned slow probe MIN/MAX must time out at 1.5s").to_string();
        let kr_elapsed = t_kr.elapsed().as_secs_f64();
        assert!(kr_err.contains("sql: query timed out"), "unexpected key_range_of err: {kr_err}");
        assert!(kr_elapsed < 6.0, "spawned key_range_of timeout took too long: {kr_elapsed:.2}s");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let (pg_kr_active,): (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%{pg_tbl}_slow%' AND pid <> pg_backend_pid()"
        ))
        .fetch_one(&pg_pool)
        .await
        .unwrap();
        assert_eq!(pg_kr_active, 0, "PG spawned key_range_of query must not linger");
        eprintln!("[b225] PASS 9: Spawned probe MIN/MAX timed out in {kr_elapsed:.2}s, 0 active lingering");

        // 10. Optional real MariaDB (TEST_MARIADB_DSN): max_statement_time fires at ~1.5s, 0 lingering, 0 leak
        if let Ok(md_dsn) = std::env::var("TEST_MARIADB_DSN") {
            let md_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(4)
                .connect(&md_dsn)
                .await
                .unwrap();
            let md_tbl = format!("b225_md_{tag}");
            sqlx::query(&format!("DROP VIEW IF EXISTS `{md_tbl}_slow`")).execute(&md_pool).await.unwrap();
            sqlx::query(&format!("DROP TABLE IF EXISTS `{md_tbl}`")).execute(&md_pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{md_tbl}` (id INT PRIMARY KEY, v INT)")).execute(&md_pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{md_tbl}` VALUES (1,1),(2,2),(3,3),(4,4),(5,5)")).execute(&md_pool).await.unwrap();
            sqlx::query(&format!("CREATE VIEW `{md_tbl}_slow` AS SELECT id, v FROM `{md_tbl}` WHERE SLEEP(2) = 0")).execute(&md_pool).await.unwrap();
            let mut md_sources = HashMap::new();
            md_sources.insert("md".to_string(), md_dsn.clone());
            let t_md = std::time::Instant::now();
            let md_err = match run_with_timeout(
                &format!("SELECT SUM(v) FROM md.{md_tbl}_slow"),
                &md_sources,
                Some(std::time::Duration::from_millis(1500)),
            )
            .await
            {
                Err(e) => e.to_string(),
                Ok(_) => panic!("MariaDB slow view must time out at 1.5s"),
            };
            let md_elapsed = t_md.elapsed().as_secs_f64();
            assert!(md_err.contains("sql: query timed out"), "unexpected MariaDB err: {md_err}");
            assert!(md_elapsed < 6.0, "MariaDB timeout took too long: {md_elapsed:.2}s");
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let (md_active,): (i64,) = sqlx::query_as(&format!(
                "SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%{md_tbl}_slow%' AND ID <> CONNECTION_ID()"
            ))
            .fetch_one(&md_pool)
            .await
            .unwrap();
            assert_eq!(md_active, 0, "MariaDB query must not linger after timeout");
            // Untimed query right after (>2.2s) -> succeeds (0 session leakage!)
            sqlx::query(&format!("CREATE OR REPLACE VIEW `{md_tbl}_slow` AS SELECT id, v FROM `{md_tbl}` WHERE id = 1 AND SLEEP(2.2) = 0")).execute(&md_pool).await.unwrap();
            let md_ok = run(&format!("SELECT SUM(v) FROM md.{md_tbl}_slow"), &md_sources)
                .await
                .expect("untimed MariaDB query (>2.2s) must succeed without timeout leakage");
            assert_eq!(md_ok.batch.rows, 1);
            let _ = sqlx::query(&format!("DROP VIEW IF EXISTS `{md_tbl}_slow`")).execute(&md_pool).await;
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{md_tbl}`")).execute(&md_pool).await;
            eprintln!("[b225] PASS 10: Real MariaDB timed out in {md_elapsed:.2}s, 0 lingering, untimed >2.2s succeeded (0 leak)");
        }

        // Cleanup
        let _ = sqlx::query(&format!("DROP VIEW IF EXISTS public.\"{pg_tbl}_slow\"")).execute(&pg_pool).await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{pg_tbl}\"")).execute(&pg_pool).await;
        let _ = sqlx::query(&format!("DROP VIEW IF EXISTS `{my_tbl}_slow`")).execute(&my_pool).await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_tbl}`")).execute(&my_pool).await;
    }

    #[tokio::test]
    async fn b231_unit_shared_budget_off_by_default_and_raii_cleanup_all_exits() {
        const MB: u64 = 1 << 20;
        // Condition 2: Disabled by default in apitap-lib.
        set_sql_shared_budget_bytes(None);
        assert_eq!(sql_shared_budget_bytes(), None);

        // When disabled, tracking is a no-op and counter stays 0.
        statement_scope_with_deadline(None, async {
            shared_sql_track_build(200 * MB).unwrap();
            shared_sql_track_group(200 * MB).unwrap();
            assert_eq!(sql_shared_used_bytes(), 0);
        })
        .await;
        assert_eq!(sql_shared_used_bytes(), 0);
        assert_eq!(ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire), 0);

        // Enable 80 MiB shared budget (as the 256 MB VPC agent does).
        set_sql_shared_budget_bytes(Some(80 * MB));

        // Lead point 3: A SINGLE query running alone (active == 1) with 70 MiB build +
        // 25 MiB groups (= 95 MiB > 80 MiB cap) MUST NEVER be refused by the shared cap!
        statement_scope_with_deadline(None, async {
            assert!(!shared_sql_concurrent_active());
            shared_sql_track_build(70 * MB).unwrap();
            shared_sql_track_group(25 * MB).unwrap();
            assert_eq!(sql_shared_used_bytes(), 95 * MB);
            // Lead point 2: SharedSqlEngineGuard releases both build + group on exit
            // (e.g. after GROUPS_OVER before partitioned() retry or stage transition).
            {
                let _g = SharedSqlEngineGuard;
            }
            assert_eq!(sql_shared_used_bytes(), 0);
        })
        .await;
        assert_eq!(sql_shared_used_bytes(), 0);
        assert_eq!(ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire), 0);

        // Condition 4: With 2 concurrent queries (active == 2), combined cap 80 MiB IS enforced,
        // and counter + active count ALWAYS return to 0 on normal completion, error, cancel, and panic.
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let (held_tx, held_rx) = tokio::sync::oneshot::channel::<()>();
        let t1 = tokio::spawn(statement_scope_with_deadline(None, async move {
            shared_sql_track_build(30 * MB).unwrap();
            shared_sql_track_group(25 * MB).unwrap();
            assert_eq!(sql_shared_used_bytes(), 55 * MB);
            let _ = held_tx.send(());
            let _ = done_rx.await;
        }));
        held_rx.await.unwrap();
        let err = statement_scope_with_deadline(None, async {
            assert!(shared_sql_concurrent_active());
            shared_sql_track_build(10 * MB).unwrap();
            assert_eq!(sql_shared_used_bytes(), 65 * MB);
            // 65 + 20 = 85 MiB > 80 MiB -> refused cleanly while active == 2!
            shared_sql_track_group(20 * MB)
        })
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("exceeded shared memory budget"), "unexpected err: {err}");
        // Second statement's 10 MiB build was released on drop; only t1's 55 MiB remains.
        assert_eq!(sql_shared_used_bytes(), 55 * MB);
        let _ = done_tx.send(());
        t1.await.unwrap();
        assert_eq!(sql_shared_used_bytes(), 0);
        assert_eq!(ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire), 0);

        // 4b. Cancellation / abort
        let (c_tx, c_rx) = tokio::sync::oneshot::channel::<()>();
        let t_cancel = tokio::spawn(statement_scope_with_deadline(None, async move {
            shared_sql_track_build(20 * MB).unwrap();
            shared_sql_track_group(15 * MB).unwrap();
            let _ = c_tx.send(());
            std::future::pending::<()>().await;
        }));
        c_rx.await.unwrap();
        assert_eq!(sql_shared_used_bytes(), 35 * MB);
        t_cancel.abort();
        let _ = t_cancel.await;
        assert_eq!(sql_shared_used_bytes(), 0);
        assert_eq!(ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire), 0);

        // 4c. Panic unwind
        let t_panic = tokio::spawn(statement_scope_with_deadline(None, async move {
            shared_sql_track_build(12 * MB).unwrap();
            shared_sql_track_group(18 * MB).unwrap();
            assert_eq!(sql_shared_used_bytes(), 30 * MB);
            panic!("simulated panic during SQL execution");
        }));
        assert!(t_panic.await.is_err());
        assert_eq!(sql_shared_used_bytes(), 0);
        assert_eq!(ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire), 0);

        // Leave disabled for other unit tests.
        set_sql_shared_budget_bytes(None);
    }

    #[test]
    fn b231_unit_large_text_keys_trigger_by_bytes_before_1024_groups() {
        // Condition 3: Rows with large text/JSON payloads (~256 KiB each) cross a 1 MiB
        // boundary after only 4 groups, so byte-based checking triggers well before 1024 groups.
        let mut g = Groups::default();
        let big = vec![b'x'; 256 << 10];
        let mut checks_triggered = 0usize;
        for i in 0..20u32 {
            let mut key = Vec::with_capacity(4 + big.len());
            key.extend_from_slice(&i.to_le_bytes());
            key.extend_from_slice(&big);
            let prev_len = g.keys.len();
            let prev_mb = g.bytes >> 20;
            let _ = g.id(&key).unwrap();
            if g.keys.len() > prev_len && ((g.keys.len() & 1023) == 0 || (g.bytes >> 20) > prev_mb) {
                checks_triggered += 1;
            }
        }
        assert!(g.keys.len() < 1024);
        assert!(
            checks_triggered >= 4,
            "expected byte-threshold checks every +1 MiB well before 1024 groups, got {checks_triggered}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires live Postgres 16 + MySQL 8.4 + ClickHouse 24.8 (TEST_PG_DSN, TEST_MY_DSN, TEST_CH_DSN)"]
    async fn b231_real_db_concurrent_joins_with_cdc_and_full_load() {
        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let budget_mib: u64 = std::env::var("B231_SHARED_BUDGET_MIB")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(80);
        let phase = std::env::var("B231_PHASE").unwrap_or_else(|_| "run".to_string());
        let tbl = std::env::var("B231_TABLE").unwrap_or_else(|_| "b231_berat".to_string());

        if phase == "prep" || phase == "all" {
            let pg_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(4)
                .connect(&pg_dsn)
                .await
                .unwrap();
            let my_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(4)
                .connect(&my_dsn)
                .await
                .unwrap();
            sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\"")).execute(&pg_pool).await.unwrap();
            sqlx::query(&format!(
                "CREATE TABLE public.\"{tbl}\" (id INT PRIMARY KEY, k INT NOT NULL, isi TEXT NOT NULL)"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();
            sqlx::query(&format!(
                "INSERT INTO public.\"{tbl}\" SELECT g, (g % 20) + 1, 'pg_' || lpad(g::text, 10, '0') || '_' || repeat('x', 40) FROM generate_series(1, 60000) g"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();
            sqlx::query("DROP TABLE IF EXISTS public.b231_copy_src").execute(&pg_pool).await.unwrap();
            sqlx::query("CREATE TABLE public.b231_copy_src (id INT PRIMARY KEY, payload TEXT NOT NULL)")
                .execute(&pg_pool)
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO public.b231_copy_src SELECT g, repeat('c', 120) || '_' || g::text FROM generate_series(1, 100000) g",
            )
            .execute(&pg_pool)
            .await
            .unwrap();

            sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`")).execute(&my_pool).await.unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{tbl}` (id INT PRIMARY KEY, k INT NOT NULL, isi VARCHAR(80) NOT NULL)"
            ))
            .execute(&my_pool)
            .await
            .unwrap();
            let mut vals = Vec::with_capacity(1000);
            for start in (1..=60000).step_by(1000) {
                vals.clear();
                for g in start..start + 1000 {
                    vals.push(format!("({g},{},'my_{g:010}_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')", (g % 20) + 1));
                }
                let q = format!("INSERT INTO `{tbl}` VALUES {}", vals.join(","));
                sqlx::query(&q).execute(&my_pool).await.unwrap();
            }

            sqlx::query("DROP TABLE IF EXISTS b231_cdc_live").execute(&my_pool).await.unwrap();
            sqlx::query("CREATE TABLE b231_cdc_live (id INT PRIMARY KEY, v INT NOT NULL, note VARCHAR(100) NOT NULL)")
                .execute(&my_pool)
                .await
                .unwrap();
            sqlx::query("INSERT INTO b231_cdc_live VALUES (1,1,'seed'),(2,2,'seed'),(3,3,'seed')")
                .execute(&my_pool)
                .await
                .unwrap();
            eprintln!("[b231-c5] PREP done");
            if phase == "prep" {
                return;
            }
        }

        // Enable shared SQL memory budget just like the VPC agent does.
        set_sql_shared_budget_bytes(Some(budget_mib << 20));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut sources = HashMap::new();
        sources.insert("pg".to_string(), pg_dsn.clone());
        sources.insert("my".to_string(), my_dsn.clone());

        // Seed CDC initial copy first so CDC loop is actively streaming binlog deltas
        let cdc_opts = crate::TransferOptions {
            mode: crate::Mode::LogBased,
            ..Default::default()
        };
        let _ = crate::transfer(&my_dsn, &ch_dsn, "b231_cdc_live", &cdc_opts)
            .await
            .expect("CDC seed transfer must succeed");

        // Continuous MySQL writer feeding CDC
        let my_writer_dsn = my_dsn.clone();
        let stop_w = Arc::clone(&stop);
        let writer = tokio::spawn(async move {
            let pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(2)
                .connect(&my_writer_dsn)
                .await
                .unwrap();
            let mut next_id = 100i32;
            while !stop_w.load(std::sync::atomic::Ordering::Acquire) {
                let _ = sqlx::query("INSERT INTO b231_cdc_live VALUES (?, ?, 'live_write') ON DUPLICATE KEY UPDATE v = v + 1")
                    .bind(next_id)
                    .bind(next_id)
                    .execute(&pool)
                    .await;
                next_id += 1;
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            next_id - 100
        });

        // Workload A: Continuous CDC loop on its own blocking worker sharing the SAME tokio runtime
        let rt_handle = tokio::runtime::Handle::current();
        let cdc_my = my_dsn.clone();
        let cdc_ch = ch_dsn.clone();
        let stop_c = Arc::clone(&stop);
        let h_cdc = rt_handle.clone();
        let cdc_thread = tokio::task::spawn_blocking(move || {
            h_cdc.block_on(async move {
                let opts = crate::TransferOptions {
                    mode: crate::Mode::LogBased,
                    ..Default::default()
                };
                let mut cycles = 0u64;
                let mut total_rows = 0u64;
                while !stop_c.load(std::sync::atomic::Ordering::Acquire) {
                    let rep = crate::transfer(&cdc_my, &cdc_ch, "b231_cdc_live", &opts)
                        .await
                        .expect("CDC must NEVER fail due to SQL Studio shared budget");
                    cycles += 1;
                    total_rows += rep.rows;
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                }
                (cycles, total_rows)
            })
        });

        // Workload B: Concurrent initial Full load (100k rows PG -> CH)
        let copy_pg = pg_dsn.clone();
        let copy_ch = ch_dsn.clone();
        let h_copy = rt_handle.clone();
        let copy_thread = tokio::task::spawn_blocking(move || {
            h_copy.block_on(async move {
                let opts = crate::TransferOptions {
                    mode: crate::Mode::Replace,
                    ..Default::default()
                };
                crate::transfer(&copy_pg, &copy_ch, "public.b231_copy_src", &opts)
                    .await
                    .expect("Initial Full load must NEVER fail due to SQL Studio shared budget")
            })
        });

        // Workloads C & D: TWO concurrent heavy many-to-many JOINs on blocking workers
        // sharing the same tokio runtime (exact match for agent-rs `run_sql_blocking_with_outer_timeout`)
        let heavy_sql = format!(
            "SELECT a.isi, b.isi AS isi2 FROM pg.{tbl} a JOIN my.{tbl} b ON a.k = b.k ORDER BY a.isi DESC, b.isi LIMIT 5"
        );
        let s1 = sources.clone();
        let q1 = heavy_sql.clone();
        let h1 = rt_handle.clone();
        let j1 = tokio::task::spawn_blocking(move || {
            h1.block_on(run_with_timeout(&q1, &s1, Some(std::time::Duration::from_secs(30))))
        });
        let s2 = sources.clone();
        let q2 = heavy_sql.clone();
        let h2 = rt_handle.clone();
        let j2 = tokio::task::spawn_blocking(move || {
            h2.block_on(run_with_timeout(&q2, &s2, Some(std::time::Duration::from_secs(30))))
        });

        let (r1, r2, copy_rep) = tokio::join!(j1, j2, copy_thread);
        let e1 = match r1.unwrap() {
            Err(e) => e.to_string(),
            Ok(_) => panic!("heavy JOIN #1 must be refused cleanly"),
        };
        let e2 = match r2.unwrap() {
            Err(e) => e.to_string(),
            Ok(_) => panic!("heavy JOIN #2 must be refused cleanly"),
        };
        let copy_rep = copy_rep.unwrap();
        assert_eq!(copy_rep.rows, 100_000, "Full load must copy all 100,000 rows");
        stop.store(true, std::sync::atomic::Ordering::Release);
        let (cdc_cycles, cdc_rows) = cdc_thread.await.unwrap();
        let written = writer.await.unwrap();
        assert!(cdc_cycles >= 1, "CDC must complete at least one cycle concurrently");
        assert_eq!(sql_shared_used_bytes(), 0, "shared SQL counter must return to 0");

        // Normal queries that succeeded before at 256 MB MUST still succeed!
        let normal_join = run_with_timeout(
            &format!(
                "SELECT a.k, COUNT(*) AS cnt FROM pg.{tbl} a JOIN my.{tbl} b ON a.k = b.k WHERE a.id <= 4000 AND b.id <= 4000 GROUP BY a.k ORDER BY a.k"
            ),
            &sources,
            Some(std::time::Duration::from_secs(30)),
        )
        .await
        .expect("normal filtered cross-source JOIN must still succeed at 256 MB");
        assert_eq!(normal_join.batch.rows, 20);
        let normal_agg = run_with_timeout(
            &format!("SELECT k, COUNT(*) AS cnt, MAX(id) AS mx FROM pg.{tbl} GROUP BY k ORDER BY k"),
            &sources,
            Some(std::time::Duration::from_secs(30)),
        )
        .await
        .expect("normal single-table 60k-row aggregate must still succeed at 256 MB");
        assert_eq!(normal_agg.batch.rows, 20);
        // Lead point 2 + 3: single query alone that triggers GROUPS_OVER and retries via
        // `partitioned()` MUST succeed cleanly without stale `lease.group` bytes causing
        // a false shared-budget error! (Use a tight APITAP_SQL_GROUP_BYTES=1M just for this
        // partitioned-retry check, then clear it.)
        std::env::set_var("APITAP_SQL_GROUP_BYTES", "1M");
        let part_res = run_with_timeout(
            &format!("SELECT id, COUNT(*) AS cnt FROM pg.{tbl} GROUP BY id ORDER BY id DESC LIMIT 10"),
            &sources,
            Some(std::time::Duration::from_secs(30)),
        )
        .await;
        std::env::remove_var("APITAP_SQL_GROUP_BYTES");
        let part_ok = part_res.expect("single query partitioned() retry after GROUPS_OVER must succeed");
        assert_eq!(part_ok.batch.rows, 10);
        assert_eq!(sql_shared_used_bytes(), 0);
        assert_eq!(ACTIVE_SQL_STATEMENTS.load(std::sync::atomic::Ordering::Acquire), 0);
        set_sql_shared_budget_bytes(None);

        eprintln!(
            "[b231-c5] PASS ({budget_mib} MiB cap): J1='{e1}' | J2='{e2}' | FullLoad={} rows | CDC={} cycles ({} rows, {} written) | normal_join=20 normal_agg=20 partitioned_retry=10 | used_after=0",
            copy_rep.rows, cdc_cycles, cdc_rows, written
        );
    }

    #[tokio::test]
    #[ignore = "requires live Postgres 16 + MySQL 8.4 (TEST_PG_DSN, TEST_MY_DSN)"]
    async fn b231_real_db_many_to_many_join_refused_without_oom() {
        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let phase = std::env::var("B231_PHASE").unwrap_or_else(|_| "all".to_string());
        let tbl = std::env::var("B231_TABLE").unwrap_or_else(|_| "b231_berat".to_string());

        if phase == "prep" || phase == "all" {
            let pg_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(4)
                .connect(&pg_dsn)
                .await
                .unwrap();
            let my_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(4)
                .connect(&my_dsn)
                .await
                .unwrap();
            sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\""))
                .execute(&pg_pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE public.\"{tbl}\" (id INT PRIMARY KEY, k INT NOT NULL, isi TEXT NOT NULL)"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();
            sqlx::query(&format!(
                "INSERT INTO public.\"{tbl}\" SELECT g, (g % 20) + 1, 'pg_' || lpad(g::text, 10, '0') || '_' || repeat('x', 40) FROM generate_series(1, 60000) g"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();

            sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`"))
                .execute(&my_pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{tbl}` (id INT PRIMARY KEY, k INT NOT NULL, isi VARCHAR(80) NOT NULL)"
            ))
            .execute(&my_pool)
            .await
            .unwrap();
            let mut vals = Vec::with_capacity(1000);
            for start in (1..=60000).step_by(1000) {
                vals.clear();
                for g in start..start + 1000 {
                    vals.push(format!("({g},{},'my_{g:010}_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')", (g % 20) + 1));
                }
                let q = format!("INSERT INTO `{tbl}` VALUES {}", vals.join(","));
                sqlx::query(&q).execute(&my_pool).await.unwrap();
            }
            eprintln!("[b231] PREP done: 60000 PG + 60000 MySQL rows with 20 keys on {tbl}");
            if phase == "prep" {
                return;
            }
        }

        let mut sources = HashMap::new();
        sources.insert("pg".to_string(), pg_dsn);
        sources.insert("my".to_string(), my_dsn);

        // 1. Exact QA B231 repro: 60k x 60k on 20 keys (180M pairs) + ORDER BY + LIMIT 5
        //    MUST be refused cleanly with "groups past their memory budget" (0 OOM!)
        let t0 = std::time::Instant::now();
        let err = match run_with_timeout(
            &format!(
                "SELECT a.isi, b.isi AS isi2 FROM pg.{tbl} a JOIN my.{tbl} b ON a.k = b.k ORDER BY a.isi DESC, b.isi LIMIT 5"
            ),
            &sources,
            Some(std::time::Duration::from_secs(30)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("B231 runaway many-to-many join must be refused by group memory budget"),
        };
        let elapsed = t0.elapsed().as_secs_f64();
        assert!(
            err.contains(GROUPS_OVER),
            "expected '{GROUPS_OVER}', got: {err}"
        );
        eprintln!(
            "[b231] PASS 1: runaway JOIN refused cleanly in {elapsed:.2}s (mem_limit={:?}): {err}",
            crate::pipeline::mem_limit_bytes()
        );

        // 2. Cooperative CPU-bound JOIN timeout (B225/B230): 180M-pair aggregated
        //    JOIN with 2s timeout stops cooperatively inside `fold_probe` at ~2s!
        let t_cpu = std::time::Instant::now();
        let cpu_err = match run_with_timeout(
            &format!(
                "SELECT a.k, COUNT(*) AS cnt FROM pg.{tbl} a JOIN my.{tbl} b ON a.k = b.k GROUP BY a.k ORDER BY a.k"
            ),
            &sources,
            Some(std::time::Duration::from_secs(2)),
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("CPU-heavy 180M-pair join in debug mode should time out at 2s"),
        };
        let cpu_elapsed = t_cpu.elapsed().as_secs_f64();
        assert!(
            cpu_err.contains("sql: query timed out"),
            "expected cooperative timeout, got: {cpu_err}"
        );
        assert!(cpu_elapsed < 8.0, "cooperative join timeout took too long: {cpu_elapsed:.2}s");
        eprintln!("[b231] PASS 2: cooperative CPU join timeout fired cleanly in {cpu_elapsed:.2}s");

        // 3. Safe aggregated JOIN on the same 20 keys (filtered slice) MUST still succeed!
        let ok = run_with_timeout(
            &format!(
                "SELECT a.k, COUNT(*) AS cnt FROM pg.{tbl} a JOIN my.{tbl} b ON a.k = b.k WHERE a.id <= 2000 AND b.id <= 2000 GROUP BY a.k ORDER BY a.k"
            ),
            &sources,
            Some(std::time::Duration::from_secs(30)),
        )
        .await
        .expect("safe aggregated GROUP BY a.k join on 20 keys must still succeed");
        assert_eq!(ok.batch.rows, 20);
        eprintln!("[b231] PASS 3: safe GROUP BY a.k join succeeded (20 rows)");
    }
}
