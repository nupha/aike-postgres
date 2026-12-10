// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

mod database;
mod iter;
mod transaction;
mod util;
mod value;
mod wake;

use std::{future::Future, sync::OnceLock};

use tokio::runtime::{Builder, Runtime};
use zuqe_zapi::{ZqCtx, ZqError, ZqPromiseKeepAlive, ZqValue, macros::zq_module};

use value::PgError;

/// The module's shared tokio runtime. All async DB work is driven here; the
/// runtime's worker threads own every socket. Created lazily on first use.
pub(crate) fn tokio_rt() -> &'static Runtime {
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
    // `convert` owns the `Result` mapping, so the slot carries it whole: the
    // engine's own `E: Display` path would flatten SQLSTATE codes into text.
    let (promise, slot) = ctx.promise_with_result_slot::<Result<T, PgError>, _>(
        ZqPromiseKeepAlive::Always,
        &[],
        convert,
    )?;
    tokio_rt().spawn(async move {
        let _ = slot.commit(fut.await);
    });
    Ok(promise)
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
