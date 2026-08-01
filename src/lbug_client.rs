use crate::error::BenchmarkError::OtherError;
use crate::error::BenchmarkResult;
use crate::query::QueryParam;
use crate::queries_repository::PreparedQuery;
use crate::scheduler::Msg;
use crate::{LBUG_MSG_DEADLINE_OFFSET_GAUGE, OPERATION_COUNTER, OPERATION_ERROR_COUNTER};
use lbug::{Connection, PreparedStatement, Value};
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tracing::error;

/// PreparedStatement is !Send because it wraps a cxx opaque pointer, but each
/// statement is owned by a single LbugClient used by a single worker task at a
/// time, so it is never accessed from two threads concurrently. The underlying
/// C++ object has no thread affinity — the same assumption the lbug crate
/// itself makes for [`Connection`] (`unsafe impl Sync`).
struct LbugPreparedStatement(PreparedStatement);

// SAFETY: each LbugPreparedStatement lives inside one LbugClient, which is
// moved into exactly one worker task and used only by that task.
unsafe impl Send for LbugPreparedStatement {}

pub struct LbugClient {
    /// One connection reused for every query. Creating a new Connection per
    /// query used to dominate the lbug workload; the leaked Arc keeps the
    /// shared Database alive for the 'static connection (a few bytes each).
    conn: Connection<'static>,
    /// Prepared statements cached per query name, so each distinct query is
    /// parsed once and then executed with bound parameters ($start, $id, ...).
    prepared: HashMap<String, LbugPreparedStatement>,
}

impl LbugClient {
    pub fn new(db: Arc<lbug::Database>) -> BenchmarkResult<LbugClient> {
        // Box::leak keeps one Arc alive for the 'static connection; the Database
        // instance itself is shared with the caller (same Arc allocation).
        let db: &'static lbug::Database = &**Box::leak(Box::new(db));
        let conn = Connection::new(db).map_err(|e| OtherError(e.to_string()))?;
        Ok(LbugClient {
            conn,
            prepared: HashMap::new(),
        })
    }

    /// Prepare a statement up front (warmup), outside the timed section, so the
    /// measured per-query cost is pure execution. Idempotent per query name.
    pub fn prepare_query(
        &mut self,
        q_name: &str,
        text: &str,
    ) -> BenchmarkResult<()> {
        if self.prepared.contains_key(q_name) {
            return Ok(());
        }
        let statement = self.conn.prepare(text).map_err(|e| {
            OtherError(format!("Failed to prepare query {}: {:?}", q_name, e))
        })?;
        self.prepared
            .insert(q_name.to_string(), LbugPreparedStatement(statement));
        Ok(())
    }

    pub async fn execute_query(
        &self,
        query: &str,
    ) -> BenchmarkResult<()> {
        let lbug_result = self.conn.query(query);

        match lbug_result {
            Ok(result) => {
                Self::consume_result(result);
            }
            Err(e) => {
                return Err(OtherError(format!("Lbug error: {:?}", e)));
            }
        }
        Ok(())
    }

    pub async fn execute_prepared_query<S: AsRef<str>>(
        &mut self,
        worker_id: S,
        msg: &Msg<PreparedQuery>,
        simulate: &Option<usize>,
    ) -> BenchmarkResult<()> {
        let Msg {
            payload: PreparedQuery { q_name, query, .. },
            ..
        } = msg;

        let worker_id = worker_id.as_ref();
        let offset = msg.compute_offset_ms();

        LBUG_MSG_DEADLINE_OFFSET_GAUGE.set(offset);
        if offset > 0 {
            tokio::time::sleep(Duration::from_millis(offset as u64)).await;
        }

        if let Some(delay) = simulate {
            if *delay > 0 {
                let delay: u64 = *delay as u64;
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            return Ok(());
        }

        // Prepare each distinct query once, then execute it with bound params
        // (the query text keeps the $placeholders).
        if !self.prepared.contains_key(q_name.as_str()) {
            let statement = self.conn.prepare(query.text.as_str()).map_err(|e| {
                OtherError(format!("Failed to prepare query {}: {:?}", q_name, e))
            })?;
            self.prepared
                .insert(q_name.clone(), LbugPreparedStatement(statement));
        }
        let prepared = &mut self.prepared.get_mut(q_name.as_str()).unwrap().0;

        let params: Vec<(&str, Value)> = query
            .params
            .iter()
            .map(|(k, v)| (k.as_str(), param_to_value(v)))
            .collect();

        let start = Instant::now();
        let lbug_result = self.conn.execute(prepared, params);

        OPERATION_COUNTER
            .with_label_values(&["lbug", worker_id, "", q_name, "", ""])
            .inc();

        match lbug_result {
            Ok(result) => {
                Self::consume_result(result);
                let duration = start.elapsed();
                if duration > Duration::from_secs(60) {
                    return Err(OtherError("Query timeout".to_string()));
                }
            }
            Err(e) => {
                OPERATION_ERROR_COUNTER
                    .with_label_values(&["lbug", worker_id, "error", q_name, "", ""])
                    .inc();
                error!(
                    "Error executing query: {}, the error is: {:?}",
                    query.text, e
                );
                return Err(OtherError(format!("Lbug error: {:?}", e)));
            }
        }
        Ok(())
    }

    fn consume_result(result: lbug::QueryResult) {
        let _result_str = result.to_string();
        black_box(_result_str);
    }

    pub fn graph_size(&self) -> BenchmarkResult<(u64, u64)> {
        let node_result = self
            .conn
            .query("MATCH (n) RETURN count(n) as count")
            .map_err(|e| OtherError(format!("Lbug error: {:?}", e)))?;
        let node_count = Self::extract_count(node_result)?;

        let rel_result = self
            .conn
            .query("MATCH ()-->() RETURN count(*) AS relationshipCount")
            .map_err(|e| OtherError(format!("Lbug error: {:?}", e)))?;
        let relation_count = Self::extract_count(rel_result)?;

        Ok((node_count, relation_count))
    }

    fn extract_count(result: lbug::QueryResult) -> BenchmarkResult<u64> {
        let result_str = result.to_string();
        let parts: Vec<&str> = result_str.split_whitespace().collect();
        if parts.len() >= 2 {
            parts[1]
                .parse::<u64>()
                .map_err(|_| OtherError("Failed to parse count".to_string()))
        } else {
            Ok(0)
        }
    }
}

fn param_to_value(param: &QueryParam) -> Value {
    match param {
        QueryParam::String(s) => Value::String(s.clone()),
        QueryParam::Integer(i) => Value::Int64(i64::from(*i)),
        QueryParam::Float(f) => Value::Double(f64::from(*f)),
        QueryParam::Boolean(b) => Value::Bool(*b),
    }
}
