// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Transaction and Savepoint classes.
//!
//! A transaction reserves one pooled client for its whole lifetime (kept out of
//! the pool because the payload holds it) and serializes its statements with a
//! tokio mutex. `BEGIN`/`COMMIT`/`ROLLBACK` and savepoints are issued manually.
//! `commit()`/`rollback()` hand the connection back to the pool so a completed
//! transaction never keeps a pool slot until GC.
//!
//! Statement handling mirrors the pooled path (`crate::database`), except that
//! the client is already reserved — so `execute`/`query`/`queryOne` differ only
//! in how they obtain it, and share `iter::stream_query` for streaming.

use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};

use deadpool_postgres::Client;
use tokio::sync::Mutex;
use tokio_postgres::types::ToSql;
use zuqe_zapi::*;
use zuqe_zapi::macros::{zq_class, zq_class_impl, zq_method};

use crate::{
    iter::{stream_query, IterMsg, PgIter},
    promise_fut_on, runtime,
    util::{build_row, js_args_to_pg, throw_pg_error},
    value::{bind_params, read_values, row_names, PgError, PgVal},
};

pub(crate) struct TxInner {
    /// `Some` while the transaction is open; `None` after commit/rollback
    /// (the client has then gone back to the pool).
    client: Mutex<Option<Client>>,
    safe_integers: bool,
    /// Mirrors the owning Database's setting. Carried here so a transaction
    /// enforces the same binding-count rule as the pool path — it used to
    /// hardcode `false`, which silently disabled `strict` inside transactions.
    strict: bool,
    next_savepoint: AtomicU32,
}

pub struct Transaction {
    inner: Arc<TxInner>,
}

impl Transaction {
    pub(crate) fn new(client: Client, safe_integers: bool, strict: bool) -> Self {
        Self {
            inner: Arc::new(TxInner {
                client: Mutex::new(Some(client)),
                safe_integers,
                strict,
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
        let inner = JSTransaction::with_payload(this, |p| p.inner.clone())
            .ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;

        promise_fut_on(
            ctx,
            async move {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                let stmt = client
                    .prepare_cached(&sql)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                let bind = bind_params(&params, stmt.params(), inner.strict)?;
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
        let (inner, safe_integers) =
            JSTransaction::with_payload(this, |p| (p.inner.clone(), p.inner.safe_integers))
                .ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;

        let (tx, rx) = ctx.make_wake_channel::<IterMsg>();
        runtime().spawn(async move {
            // One client for the whole transaction, so the cursor and any
            // statement issued while it is open share the same connection.
            let guard = inner.client.lock().await;
            match guard.as_ref() {
                Some(client) => stream_query(client, sql, params, inner.strict, &tx).await,
                None => {
                    let _ = tx.send(IterMsg::Error(closed()));
                }
            }
        });

        ctx.new_async_iterator(PgIter::new(rx, safe_integers))
    }

    #[zq_method]
    fn queryOne<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let (inner, safe_integers) =
            JSTransaction::with_payload(this, |p| (p.inner.clone(), p.inner.safe_integers))
                .ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        if cc.is_empty() {
            return Err(ctx.throw_type("`sql` is required"));
        }
        let sql = cc.arg(0).string_read_utf8(ctx)?;
        let params = js_args_to_pg(ctx, &cc, 1)?;

        promise_fut_on(
            ctx,
            async move {
                let guard = inner.client.lock().await;
                let client = guard.as_ref().ok_or_else(closed)?;
                let stmt = client
                    .prepare_cached(&sql)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                let bind = bind_params(&params, stmt.params(), inner.strict)?;
                let refs: Vec<&(dyn ToSql + Sync)> =
                    bind.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
                let rows = client
                    .query(&stmt, &refs)
                    .await
                    .map_err(|e| PgError::db(&e))?;
                match rows.first() {
                    Some(row) => Ok(Some((row_names(row), read_values(row)?))),
                    None => Ok(None::<(Vec<String>, Vec<PgVal>)>),
                }
            },
            move |cx, res| match res {
                Ok(Some((names, values))) => build_row(cx, &names, &values, safe_integers),
                Ok(None) => Ok(ZqValue::null()),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
    }

    /// Single body dispatched to both JS names by magic: 0 = COMMIT, 1 =
    /// ROLLBACK.
    #[zq_method(name = "commit", magic = 0)]
    #[zq_method(name = "rollback", magic = 1)]
    fn commit_or_rollback<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let inner = JSTransaction::with_payload(this, |p| p.inner.clone())
            .ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        let sql = if cc.magic() == 0 {
            "COMMIT"
        } else {
            "ROLLBACK"
        };
        promise_fut_on(
            ctx,
            async move {
                let mut guard = inner.client.lock().await;
                {
                    let client = guard.as_ref().ok_or_else(closed)?;
                    client
                        .batch_execute(sql)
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

    /// Create a savepoint. Asynchronous for the same reason as `Database.begin`:
    /// it takes the transaction's statement mutex, and a synchronous
    /// `runtime().block_on` would spin on the JS thread while an in-flight
    /// statement owns that mutex — that statement can only finish from a JS
    /// continuation, which the blocked event loop never runs.
    #[zq_method]
    fn savepoint<'a>(ctx: ZqCtx<'a>, cc: ZqCallInfo) -> Result<ZqValue<'a>, ZqError> {
        let this = cc.this();
        let (n, inner) = JSTransaction::with_payload(this, |p| {
            (
                p.inner.next_savepoint.fetch_add(1, Ordering::SeqCst),
                p.inner.clone(),
            )
        })
        .ok_or_else(|| ctx.throw_type("not a Transaction"))?;
        let name = format!("sp_{n}");

        promise_fut_on(
            ctx,
            {
                let inner = inner.clone();
                let name = name.clone();
                async move {
                    let guard = inner.client.lock().await;
                    let client = guard.as_ref().ok_or_else(closed)?;
                    client
                        .batch_execute(&format!("SAVEPOINT {name}"))
                        .await
                        .map_err(|e| PgError::db(&e))
                }
            },
            move |cx, res| match res {
                Ok(()) => JSSavepoint::new_instance(cx, Savepoint::new(name, inner)),
                Err(e) => Err(throw_pg_error(cx, e)),
            },
        )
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
        let (inner, name) = JSSavepoint::with_payload(this, |p| (p.inner.clone(), p.name.clone()))
            .ok_or_else(|| ctx.throw_type("not a Savepoint"))?;
        promise_fut_on(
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
        let (inner, name) = JSSavepoint::with_payload(this, |p| (p.inner.clone(), p.name.clone()))
            .ok_or_else(|| ctx.throw_type("not a Savepoint"))?;
        promise_fut_on(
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
