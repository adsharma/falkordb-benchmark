use crate::error::BenchmarkError::OtherError;
use crate::error::BenchmarkResult;
use crate::queries_repository::PreparedQuery;
use crate::scheduler::Msg;
use crate::{LBUG_MSG_DEADLINE_OFFSET_GAUGE, OPERATION_COUNTER, OPERATION_ERROR_COUNTER};
use lbug::Connection;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tracing::error;

pub struct LbugClient {
    db: Arc<lbug::Database>,
}

impl LbugClient {
    pub fn new(db: Arc<lbug::Database>) -> LbugClient {
        LbugClient { db }
    }

    pub async fn execute_query(
        &self,
        query: &str,
    ) -> BenchmarkResult<()> {
        let conn = Connection::new(&self.db).map_err(|e| OtherError(e.to_string()))?;
        let lbug_result = conn.query(query);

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
        let query_str = query.text.as_str();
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

        let start = Instant::now();
        let conn = Connection::new(&self.db).map_err(|e| OtherError(e.to_string()))?;
        let lbug_result = conn.query(query_str);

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
                    query_str, e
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
        let conn = Connection::new(&self.db).map_err(|e| OtherError(e.to_string()))?;
        let node_result = conn
            .query("MATCH (n) RETURN count(n) as count")
            .map_err(|e| OtherError(format!("Lbug error: {:?}", e)))?;
        let node_count = Self::extract_count(node_result)?;

        let conn = Connection::new(&self.db).map_err(|e| OtherError(e.to_string()))?;
        let rel_result = conn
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
