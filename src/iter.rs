// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright (c) 2026 John Ray <996351336@qq.com>

//! Streaming async iterator over query rows.
//!
//! One producer task per `query()` prepares the statement on a tokio runtime
//! and pushes rows into a wake-aware channel in *batches*; [`PgIter`] drains
//! that channel and returns [`AsyncIterResult::Wait`] while the next batch is
//! still in flight (the producer's send wakes the parked JS event loop), so
//! neither side ever blocks the JS thread.

use std::{
    collections::VecDeque,
    sync::mpsc::{Receiver, TryRecvError},
};

use crate::wake::WakeSender;
use deadpool_postgres::Client;
use futures_util::StreamExt;
use tokio_postgres::types::ToSql;
use zuqe_zapi::*;

use crate::{
    util,
    value::{PgError, PgParam, PgVal, bind_params, read_values},
};

/// Rows handed over per channel message.
///
/// Batching is **throughput-neutral on this path** and deliberately sized for
/// its two linear costs, not for speed. Measured over BATCH_ROWS 1/4/8/16/32/64
/// (2 万行扫描, 9 samples each, same host): medians span 2.5% non-monotonically
/// with fully overlapping ranges — no detectable effect. The reason is that
/// `ZqAsyncIterable::next` yields one row per call, so N rows always cost N
/// `next()` calls regardless of batching, and each of those is dominated by the
/// engine's iterator/promise protocol (~170 µs here), an order of magnitude
/// above everything the producer and channel do. Time-to-first-row is likewise
/// unaffected (3–13 ms of a ~3.9 s scan, no trend with this constant) because
/// PostgreSQL has already materialised the result by the time rows reach us.
///
/// So the two things that *do* scale with this constant decide it, and both
/// argue small:
///   * abandoned-cursor overshoot — the producer only learns the receiver is
///     gone at its next `send`, so it pulls up to this many extra rows before
///     returning the connection to the pool;
///   * rows held per in-flight batch — a pgvector row can be ~4 KB for a
///     1024-dim embedding, so 64 rows is 256 KB per concurrent cursor.
const BATCH_ROWS: usize = 16;

/// One message from the producer task.
pub(crate) enum IterMsg {
    /// Column names, sent by the producer right after `prepare`. Sent once per
    /// query and reused for every row.
    Meta(Vec<String>),
    /// Up to `BATCH_ROWS` rows. `exhausted` means the cursor ran dry within
    /// this batch, so no further message will arrive — a short batch is not by
    /// itself the end of the stream, and an empty one is only final when the
    /// flag says so. Sending whole batches keeps the channel free of the
    /// per-column-name allocations a row-at-a-time handoff would need.
    Rows {
        rows: Vec<Vec<PgVal>>,
        exhausted: bool,
    },
    Error(PgError),
}

/// Prepare `sql` on `client` and stream its rows into `tx` as row batches,
/// then send the terminal message (`exhausted` or an error).
///
/// Owns the whole protocol past the connection: a failure to prepare or to read
/// a row arrives as [`IterMsg::Error`], so a caller only has to obtain a client
/// and report its own acquisition failure the same way.
pub(crate) async fn stream_query(
    client: &Client,
    sql: String,
    params: Vec<PgParam>,
    strict: bool,
    tx: &WakeSender<IterMsg>,
) {
    // The inner block exists only to let the body use `?`: everything it can
    // fail at is reported on the channel rather than to the caller.
    let result: Result<(), PgError> = async {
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
        let refs: Vec<&(dyn ToSql + Sync)> =
            bind.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
        let mut stream = Box::pin(
            client
                .query_raw(&stmt, refs)
                .await
                .map_err(|e| PgError::db(&e))?,
        );

        let mut batch: Vec<Vec<PgVal>> = Vec::with_capacity(BATCH_ROWS);
        let mut outcome: Result<(), PgError> = Ok(());
        while let Some(row) = stream.next().await {
            match row {
                Ok(row) => match read_values(&row) {
                    Ok(values) => batch.push(values),
                    Err(e) => {
                        outcome = Err(e);
                        break;
                    }
                },
                Err(e) => {
                    outcome = Err(PgError::db(&e));
                    break;
                }
            }
            if batch.len() >= BATCH_ROWS {
                let rows = std::mem::take(&mut batch);
                batch.reserve(BATCH_ROWS);
                // A dead receiver means the JS side dropped the cursor: stop
                // pulling rows from the server. This is the only place batching
                // shows up as latency — up to BATCH_ROWS rows over-read.
                if tx
                    .send(IterMsg::Rows {
                        rows,
                        exhausted: false,
                    })
                    .is_err()
                {
                    return Ok(());
                }
            }
        }

        // The last, partial batch: on success it carries the end-of-stream
        // flag; on failure it is still delivered, so a query that dies part-way
        // through hands JS the rows it did produce.
        let exhausted = outcome.is_ok();
        if exhausted || !batch.is_empty() {
            let _ = tx.send(IterMsg::Rows {
                rows: batch,
                exhausted,
            });
        }
        outcome
    }
    .await;
    if let Err(e) = result {
        let _ = tx.send(IterMsg::Error(e));
    }
}

/// Lazy async iterator that hands out rows as the producer streams them.
///
/// `next` never blocks the JS thread: while the next batch is still in flight
/// it returns [`AsyncIterResult::Wait`], and the producer's send wakes the
/// loop, which re-enters `next` on the next tick.
pub(crate) struct PgIter {
    rx: Receiver<IterMsg>,
    columns: Vec<String>,
    safe_integers: bool,
    /// Rows already received but not yet handed to JS.
    rows: VecDeque<Vec<PgVal>>,
    done: bool,
}

impl PgIter {
    pub(crate) fn new(rx: Receiver<IterMsg>, safe_integers: bool) -> Self {
        Self {
            rx,
            columns: Vec::new(),
            safe_integers,
            rows: VecDeque::new(),
            done: false,
        }
    }
}

impl ZqAsyncIterable for PgIter {
    fn next<'a>(&mut self, ctx: ZqCtx<'a>) -> Result<AsyncIterResult<'a>, ZqError> {
        loop {
            if let Some(values) = self.rows.pop_front() {
                let row = util::build_row(ctx, &self.columns, &values, self.safe_integers)?;
                return Ok(AsyncIterResult::Value(row));
            }
            if self.done {
                return Ok(AsyncIterResult::Done);
            }
            match self.rx.try_recv() {
                Ok(IterMsg::Meta(cols)) => self.columns = cols,
                Ok(IterMsg::Rows { rows, exhausted }) => {
                    // End of stream: only the flag says so. Without it the final
                    // `for await` probe would wait on a producer that has
                    // already finished.
                    self.done = exhausted;
                    self.rows.extend(rows);
                }
                Ok(IterMsg::Error(e)) => {
                    self.done = true;
                    return Err(util::throw_pg_error(ctx, e));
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
