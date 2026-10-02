// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Database class: owns a `deadpool-postgres` pool and the statement methods.
//!
//! No worker thread — every method drives its own async work on the module's
//! shared tokio runtime, bridged to JS through `spawn_promise` (one-shot) or a
//! wake-aware channel (streaming `query`).

use deadpool_postgres::{Manager, Pool, Runtime};
use futures_util::StreamExt;
use tokio_postgres::types::ToSql;
use tokio_postgres::NoTls;
use zuqe_zapi::*;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method};

use crate::{
    iter::{IterMsg, PgIter},
    runtime, spawn_promise_async,
    transaction::{JSTransaction, Transaction},
    util::{build_row, js_args_to_pg, throw_pg_error},
    value::{bind_params, read_row, PgError, PgParam, PgVal},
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
) -> Result<Option<Vec<(String, PgVal)>>, PgError> {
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
        Some(row) => Ok(Some(read_row(row)?)),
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
                if let Ok(v) = opts.get_str(ctx, "maxSize") {
                    if !v.is_undefined() {
                        let n = v.to_i64(ctx)?;
                        if n <= 0 {
                            return Err(ctx.throw_range("`maxSize` must be a positive integer"));
                        }
                        max_size = Some(n as usize);
                    }
                }
                if let Ok(v) = opts.get_str(ctx, "safeIntegers") {
                    if !v.is_undefined() {
                        safe_integers = v.to_bool(ctx)?;
                    }
                }
                if let Ok(v) = opts.get_str(ctx, "strict") {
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
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Database"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;
        let pool = p.pool.clone();
        let strict = p.strict;

        spawn_promise_async(
            ctx,
            exec_sql(pool, sql, params, strict),
            move |cx, res| match res {
                Ok(changes) => {
                    let obj = ZqValue::new_object(cx)?;
                    obj.set_str(cx, "changes", ZqValue::number(changes as f64))?;
                    Ok(obj)
                }
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn query<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Database"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;
        let pool = p.pool.clone();
        let strict = p.strict;
        let safe_integers = p.safe_integers;

        let (tx, rx) = ctx.make_wake_channel::<IterMsg>();
        runtime().spawn(async move {
            let result: Result<(), PgError> = async {
                let client = pool
                    .get()
                    .await
                    .map_err(|e| PgError::other(e.to_string()))?;
                let stmt = client
                    .prepare_cached(&sql)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                let bind = bind_params(&params, stmt.params(), strict)?;
                let _ = tx.send(IterMsg::Meta(
                    stmt.columns()
                        .iter()
                        .map(|c| c.name().to_string())
                        .collect(),
                ));
                let mut stream = Box::pin(
                    client
                        .query_raw(&stmt, bind.iter())
                        .await
                        .map_err(|e| PgError::db(&e))?,
                );
                while let Some(row) = stream.next().await {
                    let row = row.map_err(|e| PgError::db(&e))?;
                    let values = read_row(&row)?.into_iter().map(|(_, v)| v).collect();
                    if tx.send(IterMsg::Row(values)).is_err() {
                        return Ok(());
                    }
                }
                Ok(())
            }
            .await;
            match result {
                Ok(()) => {
                    let _ = tx.send(IterMsg::Done);
                }
                Err(e) => {
                    let _ = tx.send(IterMsg::Error(e));
                }
            }
        });

        ctx.new_async_iterator(PgIter::new(rx, safe_integers))
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Database"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;
        let pool = p.pool.clone();
        let strict = p.strict;
        let safe_integers = p.safe_integers;

        spawn_promise_async(
            ctx,
            fetch_one(pool, sql, params, strict),
            move |cx, res| match res {
                Ok(Some(row)) => build_row(cx, &row, safe_integers),
                Ok(None) => Ok(ZqValue::null()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn begin<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Database"))?;

        let pool = p.pool.clone();
        let client = runtime()
            .block_on(async { pool.get().await })
            .map_err(|e| ctx.throw_type(&format!("failed to acquire connection: {e}")))?;
        runtime()
            .block_on(async { client.batch_execute("BEGIN").await })
            .map_err(|e| throw_pg_error(ctx, PgError::db(&e)))?;

        JSTransaction::new_instance(ctx, Transaction::new(client, p.safe_integers))
    }

    #[zq_method(name = "close")]
    fn close<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSDatabase::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Database"))?;
        p.pool.close();
        Ok(ZqValue::undefined())
    }
}
