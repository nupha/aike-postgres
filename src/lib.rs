// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! aike-postgres — a zuqe zapi extension module exposing PostgreSQL access to
//! JS/TS scripts through `deadpool-postgres` + `tokio-postgres`.
//!
//! Unlike aike-sqlite there is **no per-connection worker thread**: tokio-postgres
//! clients are async and multiplexed by a shared multi-threaded tokio runtime,
//! and `deadpool-postgres` owns the connection pool. The JS bridge is zapi's
//! `promise_fut_on` (the future runs on the runtime, no per-call OS thread) and,
//! for streaming queries, a wake-aware channel driving an async iterator —
//! rows cross it in batches, mirroring aike-sqlite's `FetchRows` protocol.

mod database;
mod iter;
mod transaction;
mod util;
mod value;

use std::{future::Future, sync::OnceLock};

use tokio::runtime::{Builder, Runtime};
use zuqe_zapi::{ZqCtx, ZqError, ZqValue};
use zuqe_zapi::macros::zq_module;

use value::PgError;

/// The module's shared tokio runtime. All async DB work is driven here; the
/// runtime's worker threads own every socket. Created lazily on first use.
pub(crate) fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("failed to build tokio runtime for the postgres module")
    })
}

/// Bridge a one-shot async DB operation to a JS Promise, running the future on
/// the shared tokio runtime (no per-call OS thread). `convert` builds the
/// result (or throws) on the JS thread.
pub(crate) fn promise_fut_on<'a, T, F, C>(
    ctx: ZqCtx<'a>,
    fut: F,
    convert: C,
) -> Result<ZqValue<'a>, ZqError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, PgError>> + Send + 'static,
    C: for<'b> FnOnce(ZqCtx<'b>, Result<T, PgError>) -> Result<ZqValue<'b>, ZqError> + 'static,
{
    ctx.promise_fut_on(
        fut,
        |fut| {
            runtime().spawn(fut);
        },
        convert,
    )
}

#[zq_module(
    name = "postgres",
    exports = [
        database::JSDatabase,
        transaction::JSTransaction,
        transaction::JSSavepoint,
    ]
)]
fn module_init() {}
