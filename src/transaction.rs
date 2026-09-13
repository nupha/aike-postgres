// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Transaction and Savepoint classes.
//!
//! A transaction reserves one pooled client for its whole lifetime (kept out of
//! the pool because the payload holds it) and serializes its statements with a
//! tokio mutex. `BEGIN`/`COMMIT`/`ROLLBACK` and savepoints are issued manually.
//! `commit()`/`rollback()` hand the connection back to the pool so a completed
//! transaction never keeps a pool slot until GC.

use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};

use deadpool_postgres::Client;
use futures_util::StreamExt;
use tokio::sync::Mutex;
use tokio_postgres::types::ToSql;
use zuqe_zapi::*;
use zuqe_zapi_macros::{zq_class, zq_class_impl, zq_method};

use crate::iter::{IterMsg, PgIter};
use crate::util::{build_row, js_args_to_pg, throw_pg_error};
use crate::value::{bind_params, read_row, PgError, PgVal};
use crate::{runtime, spawn_promise_async};

pub(crate) struct TxInner {
    /// `Some` while the transaction is open; `None` after commit/rollback
    /// (the client has then gone back to the pool).
    client: Mutex<Option<Client>>,
    safe_integers: bool,
    next_savepoint: AtomicU32,
}

pub struct Transaction {
    inner: Arc<TxInner>,
}

impl Transaction {
    pub(crate) fn new(client: Client, safe_integers: bool) -> Self {
        Self {
            inner: Arc::new(TxInner {
                client: Mutex::new(Some(client)),
                safe_integers,
                next_savepoint: AtomicU32::new(1),
            }),
        }
    }
}

fn closed() -> PgError {
    PgError::other("transaction is already closed")
}

#[zq_class(name = "Transaction", payload = Transaction, payload_no_gc)]
pub struct JSTransaction;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSTransaction {
    fn constructor<'a>(ctx: ZqCtx<'a>, _cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        Err(ctx.throw_type("use db.begin() to create a Transaction"))
    }

    #[zq_method]
    fn execute<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p =
            JSTransaction::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        if cc.len() < 1 {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).to_utf8_string(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;
        let inner = p.inner.clone();

        spawn_promise_async(
            ctx,
            async move {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                let stmt = client
                    .prepare_cached(&sql)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                let bind = bind_params(&params, stmt.params(), false)?;
                let refs: Vec<&(dyn ToSql + Sync)> =
                    bind.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
                client
                    .execute(&stmt, &refs)
                    .await
                    .map_err(|e| PgError::db(&e))
            },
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
        let p =
            JSTransaction::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        if cc.len() < 1 {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).to_utf8_string(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;
        let inner = p.inner.clone();
        let safe_integers = p.inner.safe_integers;

        let (tx, rx) = ctx.make_wake_channel::<IterMsg>();
        runtime().spawn(async move {
            let result: Result<(), PgError> = async {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                let stmt = client
                    .prepare_cached(&sql)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                let bind = bind_params(&params, stmt.params(), false)?;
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
        let p =
            JSTransaction::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        if cc.len() < 1 {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).to_utf8_string(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;
        let inner = p.inner.clone();
        let safe_integers = p.inner.safe_integers;

        spawn_promise_async(
            ctx,
            async move {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                let stmt = client
                    .prepare_cached(&sql)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                let bind = bind_params(&params, stmt.params(), false)?;
                let refs: Vec<&(dyn ToSql + Sync)> =
                    bind.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
                let rows = client
                    .query(&stmt, &refs)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                match rows.first() {
                    Some(row) => Ok(Some(read_row(row)?)),
                    None => Ok(None::<Vec<(String, PgVal)>>),
                }
            },
            move |cx, res| match res {
                Ok(Some(row)) => build_row(cx, &row, safe_integers),
                Ok(None) => Ok(ZqValue::null()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn commit<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p =
            JSTransaction::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        let inner = p.inner.clone();
        spawn_promise_async(
            ctx,
            async move {
                let mut guard = inner.client.lock().await;
                {
                    let client = guard.as_ref().ok_or_else(closed)?;
                    client
                        .batch_execute("COMMIT")
                        .await
                        .map_err(|e| PgError::db(&e))?;
                }
                let _ = guard.take(); // return the connection to the pool
                Ok(())
            },
            |cx, res| match res {
                Ok(()) => Ok(ZqValue::undefined()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p =
            JSTransaction::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        let inner = p.inner.clone();
        spawn_promise_async(
            ctx,
            async move {
                let mut guard = inner.client.lock().await;
                {
                    let client = guard.as_ref().ok_or_else(closed)?;
                    client
                        .batch_execute("ROLLBACK")
                        .await
                        .map_err(|e| PgError::db(&e))?;
                }
                let _ = guard.take(); // return the connection to the pool
                Ok(())
            },
            |cx, res| match res {
                Ok(()) => Ok(ZqValue::undefined()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn savepoint<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p =
            JSTransaction::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Transaction"))?;

        let n = p.inner.next_savepoint.fetch_add(1, Ordering::SeqCst);
        let name = format!("sp_{n}");
        let inner = p.inner.clone();
        runtime()
            .block_on(async {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                client
                    .batch_execute(&format!("SAVEPOINT {name}"))
                    .await
                    .map_err(|e| PgError::db(&e))
            })
            .map_err(|e| throw_pg_error(ctx, e))?;

        JSSavepoint::new_instance(ctx, Savepoint::new(name, p.inner.clone()))
    }
}

// ── Savepoint ──

pub(crate) struct Savepoint {
    name: String,
    inner: Arc<TxInner>,
}

impl Savepoint {
    pub(crate) fn new(name: String, inner: Arc<TxInner>) -> Self {
        Self { name, inner }
    }
}

#[zq_class(name = "Savepoint", payload = Savepoint, payload_no_gc)]
pub struct JSSavepoint;

#[zq_class_impl]
#[allow(non_snake_case)]
impl JSSavepoint {
    fn constructor<'a>(ctx: ZqCtx<'a>, _: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        Err(ctx.throw_type("use tx.savepoint() to create a Savepoint"))
    }

    #[zq_method]
    fn rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSSavepoint::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Savepoint"))?;
        let inner = p.inner.clone();
        let name = p.name.clone();
        spawn_promise_async(
            ctx,
            async move {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                client
                    .batch_execute(&format!("ROLLBACK TO {name}"))
                    .await
                    .map_err(|e| PgError::db(&e))
            },
            |cx, res| match res {
                Ok(()) => Ok(ZqValue::undefined()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    #[zq_method]
    fn release<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo<'a>) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let p = JSSavepoint::payload(ctx, this).ok_or_else(|| ctx.throw_type("not a Savepoint"))?;
        let inner = p.inner.clone();
        let name = p.name.clone();
        spawn_promise_async(
            ctx,
            async move {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                client
                    .batch_execute(&format!("RELEASE {name}"))
                    .await
                    .map_err(|e| PgError::db(&e))
            },
            |cx, res| match res {
                Ok(()) => Ok(ZqValue::undefined()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }
}
