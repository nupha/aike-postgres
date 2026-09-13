// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Streaming async iterator over query rows.
//!
//! A producer task on the tokio runtime pushes rows into a wake-aware channel;
//! `next()` drains it and returns [`AsyncIterResult::Wait`] when no row is ready
//! yet (the channel's send wakes the parked JS event loop).

use std::sync::mpsc::{Receiver, TryRecvError};

use zuqe_zapi::*;

use crate::util;
use crate::value::{PgError, PgVal};

/// One message from the producer task.
pub(crate) enum IterMsg {
    /// Column names, sent by the producer right after `prepare`.
    Meta(Vec<String>),
    Row(Vec<PgVal>),
    Error(PgError),
    Done,
}

pub(crate) struct PgIter {
    rx: Receiver<IterMsg>,
    columns: Vec<String>,
    safe_integers: bool,
    done: bool,
}

impl PgIter {
    pub(crate) fn new(rx: Receiver<IterMsg>, safe_integers: bool) -> Self {
        Self {
            rx,
            columns: Vec::new(),
            safe_integers,
            done: false,
        }
    }
}

impl ZqAsyncIterable for PgIter {
    fn next<'a>(&mut self, ctx: ZqCtx<'a>) -> Result<AsyncIterResult<'a>, ZqError> {
        if self.done {
            return Ok(AsyncIterResult::Done);
        }
        loop {
            match self.rx.try_recv() {
                Ok(IterMsg::Meta(cols)) => self.columns = cols,
                Ok(IterMsg::Row(values)) => {
                    let entries: Vec<(String, PgVal)> =
                        self.columns.iter().cloned().zip(values).collect();
                    let obj = util::build_row(ctx, &entries, self.safe_integers)?;
                    return Ok(AsyncIterResult::Value(obj));
                }
                Ok(IterMsg::Error(e)) => {
                    self.done = true;
                    return Err(util::throw_pg_error(ctx, e));
                }
                Ok(IterMsg::Done) => {
                    self.done = true;
                    return Ok(AsyncIterResult::Done);
                }
                Err(TryRecvError::Empty) => return Ok(AsyncIterResult::Wait),
                Err(TryRecvError::Disconnected) => {
                    self.done = true;
                    return Ok(AsyncIterResult::Done);
                }
            }
        }
    }
}
