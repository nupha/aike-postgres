// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! PostgreSQL wire/type conversions that never touch JS values.
//!
//! Values crossing the worker boundary are Rust-only: `PgParam` (JS → PG) and
//! `PgVal` (PG → JS). Both are `Send`; the JS thread does the actual JS value
//! construction.

use std::error::Error;

use bytes::BytesMut;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use half::f16;
use serde_json::Value as Json;
use tokio_postgres::{
    types::{Format, FromSql, IsNull, Kind, ToSql, Type},
    Row,
};
use uuid::Uuid;

/// An error produced while preparing/executing a statement.
#[derive(Debug)]
pub(crate) enum PgError {
    /// JS binding count disagrees with the statement's parameter count.
    ParamCount { expected: usize, got: usize },
    /// A PostgreSQL server error, with its SQLSTATE when available.
    Db { code: Option<String>, msg: String },
    /// Any other (client-side) failure.
    Other(String),
}

impl PgError {
    pub(crate) fn other(msg: impl Into<String>) -> Self {
        PgError::Other(msg.into())
    }

    pub(crate) fn db(e: &tokio_postgres::Error) -> Self {
        match e.as_db_error() {
            Some(db) => PgError::Db {
                code: Some(db.code().code().to_string()),
                msg: db.message().to_string(),
            },
            None => PgError::Other(e.to_string()),
        }
    }
}

/// Sparse vector contents (`sparsevec`). `indices` are 0-based, ascending.
#[derive(Debug, Clone)]
pub(crate) struct SparseData {
    pub dim: i32,
    pub indices: Vec<i32>,
    pub values: Vec<f32>,
}

/// A bound parameter. Plain values use PostgreSQL text format (the server casts
/// the text using the parameter type inferred at prepare time); pgvector types
/// use their binary format — a 1024-d text literal is ~10 KB and needs
/// server-side parsing, while the binary form is ~4 KB with none.
#[derive(Debug)]
pub(crate) enum BoundParam {
    /// PostgreSQL text format; `None` is SQL `NULL`.
    Text(Option<String>),
    /// `vector`: i16 dimension, i16 unused, then f32 big-endian.
    Vector(Vec<f32>),
    /// `halfvec`: i16 dimension, i16 unused, then f16 big-endian.
    Half(Vec<u16>),
    /// `sparsevec`: i32 dim, i32 nnz, i32 unused, i32 indices[], f32 values[].
    Sparse(SparseData),
    /// `bit` / `varbit`: i32 bit length, then MSB-first packed bytes.
    Bits { len: i32, data: Vec<u8> },
}

impl ToSql for BoundParam {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            BoundParam::Text(None) => Ok(IsNull::Yes),
            BoundParam::Text(Some(s)) => {
                out.extend_from_slice(s.as_bytes());
                Ok(IsNull::No)
            }
            BoundParam::Vector(v) => {
                out.extend_from_slice(&(v.len() as i16).to_be_bytes());
                out.extend_from_slice(&0i16.to_be_bytes());
                for x in v {
                    out.extend_from_slice(&x.to_be_bytes());
                }
                Ok(IsNull::No)
            }
            BoundParam::Half(v) => {
                out.extend_from_slice(&(v.len() as i16).to_be_bytes());
                out.extend_from_slice(&0i16.to_be_bytes());
                for x in v {
                    out.extend_from_slice(&x.to_be_bytes());
                }
                Ok(IsNull::No)
            }
            BoundParam::Sparse(s) => {
                out.extend_from_slice(&s.dim.to_be_bytes());
                out.extend_from_slice(&(s.indices.len() as i32).to_be_bytes());
                out.extend_from_slice(&0i32.to_be_bytes());
                for i in &s.indices {
                    out.extend_from_slice(&i.to_be_bytes());
                }
                for v in &s.values {
                    out.extend_from_slice(&v.to_be_bytes());
                }
                Ok(IsNull::No)
            }
            BoundParam::Bits { len, data } => {
                out.extend_from_slice(&len.to_be_bytes());
                out.extend_from_slice(data);
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(_ty: &Type) -> bool {
        // Text is cast by the server; pgvector values use their own binary
        // layout. Accepting everything lets the server report a real mismatch.
        true
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.to_sql(ty, out)
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        match self {
            BoundParam::Text(_) => Format::Text,
            _ => Format::Binary,
        }
    }
}

/// A JS argument converted to a Rust-side parameter (still a JS value at the
/// call site). Rendering happens later, once the parameter type is known from
/// the prepared statement.
#[derive(Debug)]
pub(crate) enum PgParam {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
    /// A plain object: its JSON text, plus a parsed sparse vector when the
    /// object looks like `{ dim, indices, values }` (used if the target type
    /// is `sparsevec`, ignored otherwise).
    Object {
        json: String,
        sparse: Option<SparseData>,
    },
    /// A JS array, kept both structured (for PG array params) and as JSON
    /// text (for json/jsonb params).
    Array {
        items: Vec<PgParam>,
        json: String,
    },
}

/// A PostgreSQL value converted to a Rust-side value, ready to be turned into
/// a JS value on the JS thread.
#[derive(Debug)]
pub(crate) enum PgVal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Numeric(String),
    Text(String),
    Bytes(Vec<u8>),
    Json(Json),
    Array(Vec<PgVal>),
    /// pgvector `vector` (also elements of `vector[]`).
    Vector(Vec<f32>),
    /// pgvector `halfvec` (raw f16 bits).
    Half(Vec<u16>),
    /// pgvector `sparsevec`.
    Sparse(SparseData),
    /// `bit` / `varbit`: MSB-first packed bytes.
    Bits(Vec<u8>),
}

// ── Custom-type binary decoders ──

/// `vector`: i16 dimension, i16 unused, `dimension` f32 big-endian.
#[derive(Debug)]
pub(crate) struct Vector(pub Vec<f32>);

impl<'a> FromSql<'a> for Vector {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        if raw.len() < 4 {
            return Err("invalid vector value".into());
        }
        let dim = i16::from_be_bytes([raw[0], raw[1]]) as usize;
        if raw.len() < 4 + dim * 4 {
            return Err("invalid vector value".into());
        }
        let mut v = Vec::with_capacity(dim);
        for i in 0..dim {
            let o = 4 + i * 4;
            v.push(f32::from_be_bytes([
                raw[o],
                raw[o + 1],
                raw[o + 2],
                raw[o + 3],
            ]));
        }
        Ok(Vector(v))
    }

    fn accepts(ty: &Type) -> bool {
        ty.name() == "vector"
    }
}

/// `halfvec`: i16 dimension, i16 unused, `dimension` f16 big-endian.
#[derive(Debug)]
pub(crate) struct Half(pub Vec<u16>);

impl<'a> FromSql<'a> for Half {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        if raw.len() < 4 {
            return Err("invalid halfvec value".into());
        }
        let dim = i16::from_be_bytes([raw[0], raw[1]]) as usize;
        if raw.len() < 4 + dim * 2 {
            return Err("invalid halfvec value".into());
        }
        let mut v = Vec::with_capacity(dim);
        for i in 0..dim {
            let o = 4 + i * 2;
            v.push(u16::from_be_bytes([raw[o], raw[o + 1]]));
        }
        Ok(Half(v))
    }

    fn accepts(ty: &Type) -> bool {
        ty.name() == "halfvec"
    }
}

/// `sparsevec`: i32 dim, i32 nnz, i32 unused, i32 indices[] (0-based),
/// f32 values[].
#[derive(Debug)]
pub(crate) struct Sparse(pub SparseData);

impl<'a> FromSql<'a> for Sparse {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        if raw.len() < 12 {
            return Err("invalid sparsevec value".into());
        }
        let i32_at = |o: usize| i32::from_be_bytes([raw[o], raw[o + 1], raw[o + 2], raw[o + 3]]);
        let dim = i32_at(0);
        let nnz = i32_at(4).max(0) as usize;
        let need = 12 + nnz * 8;
        if raw.len() < need {
            return Err("invalid sparsevec value".into());
        }
        let mut indices = Vec::with_capacity(nnz);
        let mut values = Vec::with_capacity(nnz);
        for i in 0..nnz {
            indices.push(i32_at(12 + i * 4));
        }
        for i in 0..nnz {
            let o = 12 + nnz * 4 + i * 4;
            values.push(f32::from_be_bytes([
                raw[o],
                raw[o + 1],
                raw[o + 2],
                raw[o + 3],
            ]));
        }
        Ok(Sparse(SparseData {
            dim,
            indices,
            values,
        }))
    }

    fn accepts(ty: &Type) -> bool {
        ty.name() == "sparsevec"
    }
}

/// `bit` / `varbit`: i32 bit length, then MSB-first packed bytes.
#[derive(Debug)]
pub(crate) struct Bits(pub Vec<u8>);

impl<'a> FromSql<'a> for Bits {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        if raw.len() < 4 {
            return Err("invalid bit value".into());
        }
        let len = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]).max(0) as usize;
        let bytes = len.div_ceil(8);
        if raw.len() < 4 + bytes {
            return Err("invalid bit value".into());
        }
        Ok(Bits(raw[4..4 + bytes].to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::BIT || *ty == Type::VARBIT
    }
}

/// `NUMERIC` is not supported by `postgres-types`; parse the documented binary
/// format ourselves and keep the exact decimal string (no precision loss).
#[derive(Debug)]
pub(crate) struct Numeric(pub String);

impl<'a> FromSql<'a> for Numeric {
    fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Numeric(parse_numeric(raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

fn parse_numeric(raw: &[u8]) -> Result<String, Box<dyn Error + Sync + Send>> {
    if raw.len() < 8 {
        return Err("invalid numeric value".into());
    }
    let i16_at = |o: usize| i16::from_be_bytes([raw[o], raw[o + 1]]);
    let u16_at = |o: usize| u16::from_be_bytes([raw[o], raw[o + 1]]);

    let ndigits = i16_at(0) as usize;
    let weight = i16_at(2) as i32;
    let sign = u16_at(4);
    let dscale = u16_at(6) as usize;

    match sign {
        0xC000 => return Ok("NaN".to_string()),
        0xD000 => return Ok("Infinity".to_string()),
        0xF000 => return Ok("-Infinity".to_string()),
        _ => {}
    }
    let negative = sign == 0x4000;

    if 8 + ndigits * 2 > raw.len() {
        return Err("invalid numeric value".into());
    }
    let digits: Vec<i16> = (0..ndigits).map(|i| i16_at(8 + i * 2)).collect();

    // Base-10000 digit at position `group` (0 = units, -1 = first fractional).
    let get = |group: i32| -> u32 {
        let i = weight - group;
        if i >= 0 && (i as usize) < digits.len() {
            digits[i as usize] as u32
        } else {
            0
        }
    };

    let mut int_part = String::new();
    if weight >= 0 {
        for g in (0..=weight).rev() {
            let d = get(g);
            if int_part.is_empty() {
                if d != 0 {
                    int_part.push_str(&d.to_string());
                }
            } else {
                int_part.push_str(&format!("{d:04}"));
            }
        }
    }
    if int_part.is_empty() {
        int_part.push('0');
    }

    let groups = dscale.div_ceil(4);
    let mut frac = String::new();
    for k in 0..groups {
        frac.push_str(&format!("{:04}", get(-(k as i32) - 1)));
    }
    frac.truncate(dscale);

    let is_zero = int_part == "0" && frac.bytes().all(|b| b == b'0');
    let mut out = String::new();
    if negative && !is_zero {
        out.push('-');
    }
    out.push_str(&int_part);
    if !frac.is_empty() {
        out.push('.');
        out.push_str(&frac);
    }
    Ok(out)
}

fn conv<T: Into<PgVal>>(o: Option<T>) -> PgVal {
    match o {
        Some(v) => v.into(),
        None => PgVal::Null,
    }
}

/// Column names of `row`, in order.
///
/// Only the one-shot paths (`queryOne`) need these: the streaming path sends the
/// prepared statement's names once, up front, and reuses them for every row.
pub(crate) fn row_names(row: &Row) -> Vec<String> {
    row.columns().iter().map(|c| c.name().to_string()).collect()
}

/// Read every column of `row` into Rust-side values.
///
/// Names are deliberately not included — see [`row_names`]. Reading them here
/// would allocate one `String` per column per row only for the caller to drop
/// it again.
pub(crate) fn read_values(row: &Row) -> Result<Vec<PgVal>, PgError> {
    (0..row.len()).map(|i| read_cell(row, i)).collect()
}

fn read_cell(row: &Row, idx: usize) -> Result<PgVal, PgError> {
    let ty = row.columns()[idx].type_();
    if let Kind::Array(elem) = ty.kind() {
        return read_array(row, idx, elem);
    }

    // Custom types (dynamic OID): match by name, not by `Type` constant.
    match ty.name() {
        "vector" => {
            let v: Option<Vector> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            return Ok(match v {
                Some(x) => PgVal::Vector(x.0),
                None => PgVal::Null,
            });
        }
        "halfvec" => {
            let v: Option<Half> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            return Ok(match v {
                Some(x) => PgVal::Half(x.0),
                None => PgVal::Null,
            });
        }
        "sparsevec" => {
            let v: Option<Sparse> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            return Ok(match v {
                Some(x) => PgVal::Sparse(x.0),
                None => PgVal::Null,
            });
        }
        _ => {}
    }

    macro_rules! cell {
        ($t:ty) => {{
            let v: Option<$t> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            Ok(conv(v))
        }};
    }

    match *ty {
        Type::BOOL => cell!(bool),
        Type::CHAR => cell!(i8),
        Type::INT2 => cell!(i16),
        Type::INT4 => cell!(i32),
        Type::INT8 => cell!(i64),
        Type::FLOAT4 => cell!(f32),
        Type::FLOAT8 => cell!(f64),
        Type::NUMERIC => cell!(Numeric),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => cell!(String),
        Type::BYTEA => cell!(Vec<u8>),
        Type::JSON | Type::JSONB => cell!(Json),
        Type::UUID => cell!(Uuid),
        Type::DATE => cell!(NaiveDate),
        Type::TIME => cell!(NaiveTime),
        Type::TIMESTAMP => cell!(NaiveDateTime),
        Type::TIMESTAMPTZ => cell!(DateTime<Utc>),
        Type::OID => cell!(u32),
        Type::BIT | Type::VARBIT => cell!(Bits),
        _ => Err(PgError::other(format!(
            "unsupported PostgreSQL type `{}`",
            ty.name()
        ))),
    }
}

fn read_array(row: &Row, idx: usize, elem: &Type) -> Result<PgVal, PgError> {
    macro_rules! arr {
        ($t:ty) => {{
            let v: Option<Vec<Option<$t>>> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            Ok(match v {
                Some(items) => PgVal::Array(items.into_iter().map(conv).collect()),
                None => PgVal::Null,
            })
        }};
    }

    // Custom pgvector array element types.
    match elem.name() {
        "vector" => {
            let v: Option<Vec<Option<Vector>>> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            return Ok(match v {
                Some(items) => PgVal::Array(
                    items
                        .into_iter()
                        .map(|o| o.map(|x| PgVal::Vector(x.0)).unwrap_or(PgVal::Null))
                        .collect(),
                ),
                None => PgVal::Null,
            });
        }
        "halfvec" => {
            let v: Option<Vec<Option<Half>>> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            return Ok(match v {
                Some(items) => PgVal::Array(
                    items
                        .into_iter()
                        .map(|o| o.map(|x| PgVal::Half(x.0)).unwrap_or(PgVal::Null))
                        .collect(),
                ),
                None => PgVal::Null,
            });
        }
        "sparsevec" => {
            let v: Option<Vec<Option<Sparse>>> = row.try_get(idx).map_err(|e| PgError::db(&e))?;
            return Ok(match v {
                Some(items) => PgVal::Array(
                    items
                        .into_iter()
                        .map(|o| o.map(|x| PgVal::Sparse(x.0)).unwrap_or(PgVal::Null))
                        .collect(),
                ),
                None => PgVal::Null,
            });
        }
        _ => {}
    }

    match *elem {
        Type::BOOL => arr!(bool),
        Type::CHAR => arr!(i8),
        Type::INT2 => arr!(i16),
        Type::INT4 => arr!(i32),
        Type::INT8 => arr!(i64),
        Type::FLOAT4 => arr!(f32),
        Type::FLOAT8 => arr!(f64),
        Type::NUMERIC => arr!(Numeric),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => arr!(String),
        Type::BYTEA => arr!(Vec<u8>),
        Type::JSON | Type::JSONB => arr!(Json),
        Type::UUID => arr!(Uuid),
        Type::DATE => arr!(NaiveDate),
        Type::TIME => arr!(NaiveTime),
        Type::TIMESTAMP => arr!(NaiveDateTime),
        Type::TIMESTAMPTZ => arr!(DateTime<Utc>),
        Type::OID => arr!(u32),
        Type::BIT | Type::VARBIT => arr!(Bits),
        _ => Err(PgError::other(format!(
            "unsupported array element type `{}`",
            elem.name()
        ))),
    }
}

/// Render JS parameters against the parameter types inferred by `prepare`.
pub(crate) fn bind_params(
    params: &[PgParam],
    types: &[Type],
    strict: bool,
) -> Result<Vec<BoundParam>, PgError> {
    if params.len() != types.len() {
        // The count is always enforced — the server would reject it anyway.
        // `strict` picks how it is reported: a RangeError naming the two
        // counts, or a plain message. Both carry the same text.
        let msg = format!(
            "expected {} bound parameter(s), got {}",
            types.len(),
            params.len()
        );
        if strict {
            Err(PgError::ParamCount {
                expected: types.len(),
                got: params.len(),
            })
        } else {
            Err(PgError::Other(msg))
        }
    } else {
        params
            .iter()
            .zip(types)
            .map(|(p, t)| render_bound(p, t))
            .collect()
    }
}

fn is_pgvector_type(ty: &Type) -> bool {
    matches!(ty.name(), "vector" | "halfvec" | "sparsevec")
        || *ty == Type::BIT
        || *ty == Type::VARBIT
}

fn render_bound(p: &PgParam, t: &Type) -> Result<BoundParam, PgError> {
    // Arrays of pgvector types: render each element in its text form.
    if let Kind::Array(elem) = t.kind() {
        if is_pgvector_type(elem) {
            return Ok(BoundParam::Text(Some(render_custom_array(p, elem)?)));
        }
    }

    if t.name() == "vector" {
        return match p {
            PgParam::Null => Ok(BoundParam::Text(None)),
            _ => Ok(BoundParam::Vector(render_vector(p)?)),
        };
    }
    if t.name() == "halfvec" {
        return match p {
            PgParam::Null => Ok(BoundParam::Text(None)),
            _ => Ok(BoundParam::Half(render_half(p)?)),
        };
    }
    if t.name() == "sparsevec" {
        return match p {
            PgParam::Null => Ok(BoundParam::Text(None)),
            _ => Ok(BoundParam::Sparse(render_sparse(p)?)),
        };
    }
    if *t == Type::BIT || *t == Type::VARBIT {
        return match p {
            PgParam::Null => Ok(BoundParam::Text(None)),
            // A '0'/'1' string is cast by the server.
            PgParam::Text(_) => Ok(BoundParam::Text(render_param(p, t))),
            PgParam::Bytes(b) => Ok(BoundParam::Bits {
                len: (b.len() * 8) as i32,
                data: b.clone(),
            }),
            _ => Err(PgError::other(
                "bit value must be a Uint8Array or a '0'/'1' string",
            )),
        };
    }

    Ok(BoundParam::Text(render_param(p, t)))
}

/// Convert a numeric JS array or a Float32Array payload into a `vector`.
fn render_vector(p: &PgParam) -> Result<Vec<f32>, PgError> {
    match p {
        // A Float32Array arrives as its raw (native-endian) bytes.
        PgParam::Bytes(b) if b.len() % 4 == 0 => Ok(b
            .chunks_exact(4)
            .map(|c| f32::from_ne_bytes([c[0], c[1], c[2], c[3]]))
            .collect()),
        PgParam::Array { items, .. } => {
            let mut v = Vec::with_capacity(items.len());
            for it in items {
                match it {
                    PgParam::Int(n) => v.push(*n as f32),
                    PgParam::Float(f) => v.push(*f as f32),
                    PgParam::Null => return Err(PgError::other("vector element cannot be NULL")),
                    _ => return Err(PgError::other("vector element must be numeric")),
                }
            }
            Ok(v)
        }
        _ => Err(PgError::other("value cannot be bound to a vector column")),
    }
}

/// Convert a numeric JS array or a Float16Array payload into a `halfvec`.
fn render_half(p: &PgParam) -> Result<Vec<u16>, PgError> {
    match p {
        // A Float16Array arrives as its raw (native-endian) bytes.
        PgParam::Bytes(b) if b.len() % 2 == 0 => Ok(b
            .chunks_exact(2)
            .map(|c| u16::from_ne_bytes([c[0], c[1]]))
            .collect()),
        PgParam::Array { items, .. } => {
            let mut v = Vec::with_capacity(items.len());
            for it in items {
                match it {
                    PgParam::Int(n) => v.push(f16::from_f32(*n as f32).to_bits()),
                    PgParam::Float(f) => v.push(f16::from_f32(*f as f32).to_bits()),
                    PgParam::Null => return Err(PgError::other("halfvec element cannot be NULL")),
                    _ => return Err(PgError::other("halfvec element must be numeric")),
                }
            }
            Ok(v)
        }
        _ => Err(PgError::other("value cannot be bound to a halfvec column")),
    }
}

/// Convert a JS `{ dim, indices, values }` object into a normalized `sparsevec`.
fn render_sparse(p: &PgParam) -> Result<SparseData, PgError> {
    let PgParam::Object {
        sparse: Some(s), ..
    } = p
    else {
        return Err(PgError::other(
            "value cannot be bound to a sparsevec column (expected { dim, indices, values })",
        ));
    };
    // Binary sparsevec forbids stored zeros; drop them and keep order.
    let mut pairs: Vec<(i32, f32)> = s
        .indices
        .iter()
        .copied()
        .zip(s.values.iter().copied())
        .filter(|(_, v)| *v != 0.0)
        .collect();
    pairs.sort_by_key(|(i, _)| *i);
    Ok(SparseData {
        dim: s.dim,
        indices: pairs.iter().map(|(i, _)| *i).collect(),
        values: pairs.iter().map(|(_, v)| *v).collect(),
    })
}

/// Render an array of pgvector values as a PostgreSQL array literal, each
/// element written in its type's canonical text form.
fn render_custom_array(p: &PgParam, elem: &Type) -> Result<String, PgError> {
    let PgParam::Array { items, .. } = p else {
        return Err(PgError::other(
            "expected an array for a pgvector array column",
        ));
    };
    let mut s = String::from("{");
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        if matches!(it, PgParam::Null) {
            s.push_str("NULL");
            continue;
        }
        push_quoted(&mut s, &custom_elem_text(it, elem)?);
    }
    s.push('}');
    Ok(s)
}

fn custom_elem_text(p: &PgParam, elem: &Type) -> Result<String, PgError> {
    if elem.name() == "vector" {
        return Ok(vector_text(&render_vector(p)?));
    }
    if elem.name() == "halfvec" {
        let v: Vec<f32> = render_half(p)?
            .iter()
            .map(|b| f16::from_bits(*b).to_f32())
            .collect();
        return Ok(vector_text(&v));
    }
    if elem.name() == "sparsevec" {
        return Ok(sparse_text(&render_sparse(p)?));
    }
    // bit / varbit
    match p {
        PgParam::Bytes(b) => Ok(bits_text(b)),
        PgParam::Text(t) => Ok(t.clone()),
        _ => Err(PgError::other("bit element must be a Uint8Array or string")),
    }
}

fn vector_text(v: &[f32]) -> String {
    let mut s = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&x.to_string());
    }
    s.push(']');
    s
}

fn sparse_text(s: &SparseData) -> String {
    let mut out = String::from("{");
    for (i, (idx, val)) in s.indices.iter().zip(&s.values).enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!("{}:{}", idx + 1, val)); // 1-based text form
    }
    out.push_str(&format!("}}/{}", s.dim));
    out
}

fn bits_text(data: &[u8]) -> String {
    let mut s = String::with_capacity(data.len() * 8);
    for byte in data {
        for bit in (0..8).rev() {
            s.push(if byte >> bit & 1 == 1 { '1' } else { '0' });
        }
    }
    s
}

fn render_param(p: &PgParam, ty: &Type) -> Option<String> {
    match p {
        PgParam::Null => None,
        PgParam::Bool(b) => Some(if *b { "t" } else { "f" }.to_string()),
        PgParam::Int(n) => Some(n.to_string()),
        PgParam::Float(f) => Some(f.to_string()),
        PgParam::Text(s) => Some(s.clone()),
        PgParam::Bytes(b) => Some(format!("\\x{}", hex(b))),
        PgParam::Object { json, .. } => Some(json.clone()),
        PgParam::Array { items, json } => {
            if *ty == Type::JSON || *ty == Type::JSONB {
                Some(json.clone())
            } else {
                Some(array_literal(items))
            }
        }
    }
}

fn array_literal(items: &[PgParam]) -> String {
    let mut s = String::from("{");
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        match it {
            PgParam::Null => s.push_str("NULL"),
            PgParam::Bool(b) => s.push_str(if *b { "t" } else { "f" }),
            PgParam::Int(n) => s.push_str(&n.to_string()),
            PgParam::Float(f) => s.push_str(&f.to_string()),
            PgParam::Text(t) => push_quoted(&mut s, t),
            PgParam::Bytes(b) => push_quoted(&mut s, &format!("\\x{}", hex(b))),
            PgParam::Object { json, .. } => push_quoted(&mut s, json),
            PgParam::Array { items, .. } => s.push_str(&array_literal(items)),
        }
    }
    s.push('}');
    s
}

fn push_quoted(s: &mut String, v: &str) {
    s.push('"');
    for c in v.chars() {
        if c == '"' || c == '\\' {
            s.push('\\');
        }
        s.push(c);
    }
    s.push('"');
}

fn hex(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

// ── Rust scalar → PgVal ──

impl From<bool> for PgVal {
    fn from(v: bool) -> Self {
        PgVal::Bool(v)
    }
}
impl From<i8> for PgVal {
    fn from(v: i8) -> Self {
        PgVal::Int(v as i64)
    }
}
impl From<i16> for PgVal {
    fn from(v: i16) -> Self {
        PgVal::Int(v as i64)
    }
}
impl From<i32> for PgVal {
    fn from(v: i32) -> Self {
        PgVal::Int(v as i64)
    }
}
impl From<i64> for PgVal {
    fn from(v: i64) -> Self {
        PgVal::Int(v)
    }
}
impl From<u32> for PgVal {
    fn from(v: u32) -> Self {
        PgVal::Int(v as i64)
    }
}
impl From<f32> for PgVal {
    fn from(v: f32) -> Self {
        PgVal::Float(v as f64)
    }
}
impl From<f64> for PgVal {
    fn from(v: f64) -> Self {
        PgVal::Float(v)
    }
}
impl From<String> for PgVal {
    fn from(v: String) -> Self {
        PgVal::Text(v)
    }
}
impl From<Vec<u8>> for PgVal {
    fn from(v: Vec<u8>) -> Self {
        PgVal::Bytes(v)
    }
}
impl From<Json> for PgVal {
    fn from(v: Json) -> Self {
        PgVal::Json(v)
    }
}
impl From<Uuid> for PgVal {
    fn from(v: Uuid) -> Self {
        PgVal::Text(v.to_string())
    }
}
impl From<Bits> for PgVal {
    fn from(v: Bits) -> Self {
        PgVal::Bits(v.0)
    }
}
impl From<Numeric> for PgVal {
    fn from(v: Numeric) -> Self {
        PgVal::Numeric(v.0)
    }
}
impl From<NaiveDate> for PgVal {
    fn from(v: NaiveDate) -> Self {
        PgVal::Text(v.to_string())
    }
}
impl From<NaiveTime> for PgVal {
    fn from(v: NaiveTime) -> Self {
        PgVal::Text(v.to_string())
    }
}
impl From<NaiveDateTime> for PgVal {
    fn from(v: NaiveDateTime) -> Self {
        PgVal::Text(v.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
    }
}
impl From<DateTime<Utc>> for PgVal {
    fn from(v: DateTime<Utc>) -> Self {
        PgVal::Text(v.to_rfc3339())
    }
}
