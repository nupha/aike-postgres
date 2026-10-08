// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! JS ↔ Rust conversions and error mapping. All functions here run on the JS
//! thread (they build/read JS values).

use std::mem::size_of;

use serde_json::Value as Json;
use zuqe_zapi::*;

use crate::value::{PgError, PgParam, PgVal, SparseData};

/// Convert the call arguments from `start` onward into PostgreSQL parameters.
pub(crate) fn js_args_to_pg<'a>(
    ctx: ZqCtx<'a>,
    cc: &ZqCallInfo,
    start: usize,
) -> Result<Vec<PgParam>, ZqError> {
    let mut out = Vec::new();
    for i in start..cc.len() {
        out.push(js_value_to_pg(ctx, cc.arg(i))?);
    }
    Ok(out)
}

fn js_value_to_pg<'a>(ctx: ZqCtx<'a>, val: ZqValue<'a>) -> Result<PgParam, ZqError> {
    match val.kind() {
        ZqValueType::Null | ZqValueType::Undefined => Ok(PgParam::Null),
        ZqValueType::Bool => Ok(PgParam::Bool(val.to_bool(ctx)?)),
        ZqValueType::Number => {
            let n = val.to_f64(ctx)?;
            if n.fract() == 0.0 && n >= i64::MIN as f64 && n <= i64::MAX as f64 {
                Ok(PgParam::Int(n as i64))
            } else {
                Ok(PgParam::Float(n))
            }
        }
        ZqValueType::String => Ok(PgParam::Text(val.string_read_utf8(ctx)?)),
        // BigInt is rendered to its decimal text; PG casts it to the target type.
        ZqValueType::BigInt => Ok(PgParam::Text(val.to_jsstring(ctx)?.string_read_utf8(ctx)?)),
        ZqValueType::Object => {
            if val.get_buf_type(ctx)?.is_some() {
                return Ok(PgParam::Bytes(val.buf_bytes(ctx)?));
            }
            if val.is_array(ctx)? {
                let len = val.length(ctx)?;
                let mut items = Vec::with_capacity(len);
                for i in 0..len {
                    items.push(js_value_to_pg(ctx, val.get_index(ctx, i as u32)?)?);
                }
                let json = ctx
                    .json_stringify(val)?
                    .ok_or_else(|| ctx.throw_type("cannot serialize array to JSON"))?;
                Ok(PgParam::Array { items, json })
            } else {
                let json = ctx
                    .json_stringify(val)?
                    .ok_or_else(|| ctx.throw_type("cannot serialize object to JSON"))?;
                let sparse = try_sparse(ctx, val)?;
                Ok(PgParam::Object { json, sparse })
            }
        }
        _ => Err(ctx.throw_type("cannot convert value to a PostgreSQL parameter")),
    }
}

/// Recognize a `{ dim, indices, values }` object as a sparse vector; anything
/// else is `None` (and remains a plain JSON object).
fn try_sparse<'a>(ctx: ZqCtx<'a>, val: ZqValue<'a>) -> Result<Option<SparseData>, ZqError> {
    let dim = val.get_property_str(ctx, "dim")?;
    if dim.is_undefined() {
        return Ok(None);
    }
    let indices = val.get_property_str(ctx, "indices")?;
    let values = val.get_property_str(ctx, "values")?;
    if indices.is_undefined() || values.is_undefined() {
        return Ok(None);
    }
    if !indices.is_array(ctx)? || !values.is_array(ctx)? {
        return Ok(None);
    }
    let n = indices.length(ctx)?;
    if values.length(ctx)? != n {
        return Err(ctx.throw_type("sparsevec `indices` and `values` must have equal length"));
    }
    let dim = dim.to_i64(ctx)? as i32;
    let mut idx = Vec::with_capacity(n);
    let mut vals = Vec::with_capacity(n);
    for i in 0..n {
        idx.push(indices.get_index(ctx, i as u32)?.to_i64(ctx)? as i32);
        vals.push(values.get_index(ctx, i as u32)?.to_f64(ctx)? as f32);
    }
    Ok(Some(SparseData {
        dim,
        indices: idx,
        values: vals,
    }))
}

/// Build a JS row object from a statement's column names and one row's values.
///
/// Names and values are separate slices so a streaming caller can reuse one
/// name list across every row. A value with no name at its position falls back
/// to `"col"` rather than being dropped.
pub(crate) fn build_row<'a>(
    ctx: ZqCtx<'a>,
    column_names: &[String],
    values: &[PgVal],
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    let obj = ZqValue::new_object(ctx)?;
    for (i, val) in values.iter().enumerate() {
        let name = column_names.get(i).map(|s| s.as_str()).unwrap_or("col");
        obj.set_property_str(ctx, name, pgval_to_js(ctx, val, safe_integers)?)?;
    }
    Ok(obj)
}

/// Native-endian byte width of the pgvector scalar types a row can carry.
///
/// Each is spelled as `size_of` rather than a literal so the buffer capacity
/// and the typed array it feeds cannot drift apart.
const F32_BYTES: usize = size_of::<f32>();
const F16_BYTES: usize = size_of::<u16>();
const I32_BYTES: usize = size_of::<i32>();

fn pgval_to_js<'a>(
    ctx: ZqCtx<'a>,
    val: &PgVal,
    safe_integers: bool,
) -> Result<ZqValue<'a>, ZqError> {
    match val {
        PgVal::Null => Ok(ZqValue::null()),
        PgVal::Bool(b) => Ok(ZqValue::bool(*b)),
        PgVal::Int(n) => {
            if safe_integers {
                ZqValue::new_bigint_i64(ctx, *n)
            } else {
                Ok(ZqValue::number(*n as f64))
            }
        }
        PgVal::Float(f) => Ok(ZqValue::number(*f)),
        PgVal::Numeric(s) | PgVal::Text(s) => ZqValue::new_string(ctx, s),
        PgVal::Bytes(b) => ZqValue::new_buf(ctx, ZqBufKind::TypedArrayUint8, b),
        // Embeddings as a compact Float32Array (4 bytes/dim), not a JS array.
        PgVal::Vector(v) => {
            let mut bytes = Vec::with_capacity(v.len() * F32_BYTES);
            for x in v {
                bytes.extend_from_slice(&x.to_ne_bytes());
            }
            ZqValue::new_buf(ctx, ZqBufKind::TypedArrayFloat32, &bytes)
        }
        // halfvec -> Float16Array (raw f16 bits).
        PgVal::Half(v) => {
            let mut bytes = Vec::with_capacity(v.len() * F16_BYTES);
            for x in v {
                bytes.extend_from_slice(&x.to_ne_bytes());
            }
            ZqValue::new_buf(ctx, ZqBufKind::TypedArrayFloat16, &bytes)
        }
        // sparsevec -> { dim, indices: Int32Array, values: Float32Array }.
        PgVal::Sparse(s) => {
            let obj = ZqValue::new_object(ctx)?;
            obj.set_property_str(ctx, "dim", ZqValue::number(s.dim as f64))?;
            let mut ib = Vec::with_capacity(s.indices.len() * I32_BYTES);
            for i in &s.indices {
                ib.extend_from_slice(&i.to_ne_bytes());
            }
            obj.set_property_str(
                ctx,
                "indices",
                ZqValue::new_buf(ctx, ZqBufKind::TypedArrayInt32, &ib)?,
            )?;
            let mut vb = Vec::with_capacity(s.values.len() * F32_BYTES);
            for v in &s.values {
                vb.extend_from_slice(&v.to_ne_bytes());
            }
            obj.set_property_str(
                ctx,
                "values",
                ZqValue::new_buf(ctx, ZqBufKind::TypedArrayFloat32, &vb)?,
            )?;
            Ok(obj)
        }
        PgVal::Bits(b) => ZqValue::new_buf(ctx, ZqBufKind::TypedArrayUint8, b),
        PgVal::Json(v) => json_to_js(ctx, v),
        PgVal::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(pgval_to_js(ctx, it, safe_integers)?);
            }
            ZqValue::new_array(ctx, &out)
        }
    }
}

fn json_to_js<'a>(ctx: ZqCtx<'a>, val: &Json) -> Result<ZqValue<'a>, ZqError> {
    match val {
        Json::Null => Ok(ZqValue::null()),
        Json::Bool(b) => Ok(ZqValue::bool(*b)),
        Json::Number(n) => Ok(ZqValue::number(n.as_f64().unwrap_or(f64::NAN))),
        Json::String(s) => ZqValue::new_string(ctx, s),
        Json::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(json_to_js(ctx, item)?);
            }
            ZqValue::new_array(ctx, &out)
        }
        Json::Object(map) => {
            let obj = ZqValue::new_object(ctx)?;
            for (k, v) in map {
                obj.set_property_str(ctx, k, json_to_js(ctx, v)?)?;
            }
            Ok(obj)
        }
    }
}

/// Map a Rust-side error to the closest JS error:
/// - parameter-count mismatch and data/constraint SQLSTATEs (22xxx/23xxx) → RangeError
/// - everything else → TypeError
pub(crate) fn throw_pg_error(ctx: ZqCtx, e: PgError) -> ZqError {
    match e {
        PgError::ParamCount { expected, got } => ctx.throw_range(&format!(
            "expected {expected} bound parameter(s), got {got}"
        )),
        PgError::Db {
            code: Some(code),
            msg,
        } if code.starts_with("22") || code.starts_with("23") => {
            ctx.throw_range(&format!("{msg} (SQLSTATE {code})"))
        }
        PgError::Db {
            code: Some(code),
            msg,
        } => ctx.throw_type(&format!("{msg} (SQLSTATE {code})")),
        PgError::Db { code: None, msg } => ctx.throw_type(&msg),
        PgError::Other(msg) => ctx.throw_type(&msg),
    }
}
