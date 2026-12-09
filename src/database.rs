// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Database class: owns a `deadpool-postgres` pool and the statement methods.
//!
//! No worker thread — every method drives its own async work on the module's
//! shared tokio runtime, bridged to JS through `promise_from_result_slot` (one-shot) or a
//! wake-aware channel (streaming `query`). `query` only has to hand `iter`'s
//! `stream_query` a client; the prepare-and-stream protocol lives in one place,
//! shared with the transaction path.

use deadpool_postgres::{Manager, Pool, Runtime};
use tokio_postgres::{NoTls, types::ToSql};
use zuqe_zapi::macros::{zq_class, zq_class_impl, zq_method};
use zuqe_zapi::*;

use crate::{
    iter::{IterMsg, PgIter, stream_query},
    promise_fut_on, runtime,
    transaction::{JSTransaction, Transaction},
    util::{build_row, js_args_to_pg, throw_pg_error},
    value::{PgError, PgParam, PgVal, bind_params, read_values, row_names},
};

pub(crate) struct DatabasePayload {
    pub(crate) pool: Pool,
    pub(crate) safe_integers: bool,
    pub(crate) strict: bool,
}

async fn exec_sql(
    pool: Pool,
    sql: String,
    params: Vec<PgParam>,
    strict: bool,
) -> Result<u64, PgError> {
    let client = pool
        .get()
        .await
        .map_err(|e| PgError::other(e.to_string()))?;
    let stmt = client
        .prepare_cached(&sql)
        .await
        .map_err(|e| PgError::db(&e))?;
    let bind = bind_params(&params, stmt.params(), strict)?;
    let refs: Vec<&(dyn ToSql + Sync)> = bind.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    client
        .execute(&stmt, &refs)
        .await
        .map_err(|e| PgError::db(&e))
}

async fn fetch_one(
    pool: Pool,
    sql: String,
    params: Vec<PgParam>,
    strict: bool,
) -> Result<Option<(Vec<String>, Vec<PgVal>)>, PgError> {
    let client = pool
        .get()
        .await
        .map_err(|e| PgError::other(e.to_string()))?;
    let stmt = client
        .prepare_cached(&sql)
        .await
        .map_err(|e| PgError::db(&e))?;
    let bind = bind_params(&params, stmt.params(), strict)?;
    let refs: Vec<&(dyn ToSql + Sync)> = bind.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    let rows = client
        .query(&stmt, &refs)
        .await
        .map_err(|e| PgError::db(&e))?;
    match rows.first() {
        Some(row) => Ok(Some((row_names(row), read_values(row)?))),
        None => Ok(None),
    }
}

#[zq_class(name = "Database", payload = DatabasePayload, payload_no_gc)]
pub struct JSDatabase;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSDatabase {
    fn constructor<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        if cc.is_empty() {
            return Err(ctx.throw_type("`connStr` is required"));
        }
        let conn_str = cc.arg(0).string_read_utf8(ctx)?;
        let mut safe_integers = false;
        let mut strict = false;
        let mut max_size: Option<usize> = None;

        if cc.len() > 1 {
            let opts = cc.arg(1);
            if !opts.is_undefined() {
                if let Ok(v) = opts.get_property_str(ctx, "maxSize") {
                    if !v.is_undefined() {
                        let n = v.to_i64(ctx)?;
                        if n <= 0 {
                            return Err(ctx.throw_range("`maxSize` must be a positive integer"));
                        }
                        max_size = Some(n as usize);
                    }
                }
                if let Ok(v) = opts.get_property_str(ctx, "safeIntegers") {
                    if !v.is_undefined() {
                        safe_integers = v.to_bool(ctx)?;
                    }
                }
                if let Ok(v) = opts.get_property_str(ctx, "strict") {
                    if !v.is_undefined() {
                        strict = v.to_bool(ctx)?;
                    }
                }
            }
        }

        let pg_config = conn_str
            .parse::<tokio_postgres::Config>()
            .map_err(|e| ctx.throw_type(&format!("invalid connection string: {e}")))?;
        let manager = Manager::new(pg_config, NoTls);
        let mut builder = Pool::builder(manager).runtime(Runtime::Tokio1);
        if let Some(n) = max_size {
            builder = builder.max_size(n);
        }
        let pool = builder
            .build()
            .map_err(|e| ctx.throw_type(&format!("failed to create pool: {e}")))?;

        JSDatabase::new_instance(
            ctx,
            DatabasePayload {
                pool,
                safe_integers,
                strict,
            },
        )
    }

    #[zq_method]
    fn execute<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let (pool, strict) = JSDatabase::with_payload(this, |p| (p.pool.clone(), p.strict))
            .ok_or_else(|| ctx.throw_type("not a Database"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;

        promise_fut_on(
            ctx,
            exec_sql(pool, sql, params, strict),
            move |cx, res| match res {
                Ok(changes) => {
                    let obj = ZqValue::new_object(cx)?;
                    obj.set_property_str(cx, "changes", ZqValue::number(changes as f64))?;
                    Ok(obj)
                }
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let (pool, strict, safe_integers) =
            JSDatabase::with_payload(this, |p| (p.pool.clone(), p.strict, p.safe_integers))
                .ok_or_else(|| ctx.throw_type("not a Database"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;

        let (tx, rx) = crate::wake::wake_channel::<IterMsg>(ctx);
        runtime().spawn(async move {
            match pool.get().await {
                Ok(client) => stream_query(&client, sql, params, strict, &tx).await,
                Err(e) => {
                    let _ = tx.send(IterMsg::Error(PgError::other(e.to_string())));
                }
            }
        });

        ctx.new_async_iterator(PgIter::new(rx, safe_integers))
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let (pool, strict, safe_integers) =
            JSDatabase::with_payload(this, |p| (p.pool.clone(), p.strict, p.safe_integers))
                .ok_or_else(|| ctx.throw_type("not a Database"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;

        promise_fut_on(
            ctx,
            fetch_one(pool, sql, params, strict),
            move |cx, res| match res {
                Ok(Some((names, values))) => build_row(cx, &names, &values, safe_integers),
                Ok(None) => Ok(ZqValue::null()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    /// Start a transaction. Asynchronous: checking out a pooled connection can
    /// block for as long as the pool is exhausted, so waiting happens on the
    /// module's runtime, never on the JS thread (a synchronous `block_on` here
    /// deadlocks the whole event loop: the connections that would free the
    /// pool are only released by JS continuations that can no longer run).
    #[zq_method]
    fn begin<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let (pool, safe_integers, strict) =
            JSDatabase::with_payload(this, |p| (p.pool.clone(), p.safe_integers, p.strict))
                .ok_or_else(|| ctx.throw_type("not a Database"))?;

        promise_fut_on(
            ctx,
            async move {
                let client = pool
                    .get()
                    .await
                    .map_err(|e| PgError::other(format!("failed to acquire connection: {e}")))?;
                client
                    .batch_execute("BEGIN")
                    .await
                    .map_err(|e| PgError::db(&e))?;
                Ok(Transaction::new(client, safe_integers, strict))
            },
            |cx, res| match res {
                Ok(tx) => JSTransaction::new_instance(cx, tx),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method(name = "close")]
    fn close<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        JSDatabase::with_payload(this, |p| p.pool.close())
            .ok_or_else(|| ctx.throw_type("not a Database"))?;
        Ok(ZqValue::undefined())
    }
}
