use crate::error::BenchmarkError::OtherError;
use crate::error::BenchmarkResult;
use crate::lbug_client::LbugClient;
use crate::scenario::Size;
use crate::utils::{create_directory_if_not_exists, delete_file};
use crate::{
    prometheus_metrics, CPU_USAGE_GAUGE, LBUG_CPU_USAGE_GAUGE, LBUG_MEM_USAGE_GAUGE,
    MEM_USAGE_GAUGE,
};
use lbug::{Connection, Database, SystemConfig};
use std::env;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use sysinfo::System;
use tokio::fs;
use tokio::task::JoinHandle;
use tracing::info;

const LBUG_DATA_DIR: &str = "./lbug-data";

pub struct Lbug {
    db_path: String,
    db: Option<Arc<Database>>,
    prom_shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    prom_process_handle: Option<JoinHandle<()>>,
}

impl Default for Lbug {
    fn default() -> Self {
        Self::new()
    }
}

impl Lbug {
    fn new() -> Lbug {
        let db_path = env::var("LBUG_PATH").unwrap_or_else(|_| String::from("./lbug-data/db"));
        Lbug {
            db_path,
            db: None,
            prom_shutdown_tx: None,
            prom_process_handle: None,
        }
    }

    pub async fn start(&mut self) -> BenchmarkResult<()> {
        info!("Starting Lbug database at {}", self.db_path);

        if let Some(parent) = Path::new(&self.db_path).parent() {
            if !parent.exists() {
                fs::create_dir_all(parent).await?;
            }
        }

        let db = Database::new(&self.db_path, SystemConfig::default())
            .map_err(|e| OtherError(format!("Failed to create database: {:?}", e)))?;

        self.db = Some(Arc::new(db));

        let (prom_process_handle, prom_shutdown_tx) =
            prometheus_metrics::run_metrics_reporter(report_metrics);
        self.prom_process_handle = Some(prom_process_handle);
        self.prom_shutdown_tx = Some(prom_shutdown_tx);

        info!("Lbug database started");
        Ok(())
    }

    pub async fn stop(&mut self) -> BenchmarkResult<()> {
        info!("Stopping Lbug database");

        if let Some(prom_shutdown_tx) = self.prom_shutdown_tx.take() {
            drop(prom_shutdown_tx);
        }
        if let Some(prom_process_handle) = self.prom_process_handle.take() {
            let _ = prom_process_handle.await;
        }

        self.db = None;
        info!("Lbug database stopped");
        Ok(())
    }

    pub async fn clean_db(&mut self) -> BenchmarkResult<()> {
        info!("Cleaning Lbug database at {}", self.db_path);
        self.stop().await?;
        delete_file(&self.db_path).await?;
        Ok(())
    }

    pub async fn save_db(
        &self,
        size: Size,
    ) -> BenchmarkResult<()> {
        let target = format!("{}/{}_db", LBUG_DATA_DIR, size.to_string().to_lowercase());
        info!(
            "saving lbug dump file {} to {}",
            self.db_path,
            target.as_str()
        );
        create_directory_if_not_exists(LBUG_DATA_DIR).await?;
        fs::copy(&self.db_path, target.as_str()).await?;
        Ok(())
    }

    pub async fn restore_db(
        &mut self,
        size: Size,
    ) -> BenchmarkResult<()> {
        let source = format!("{}/{}_db", LBUG_DATA_DIR, size.to_string().to_lowercase());
        info!("Restoring Lbug database from {}", source);

        if self.db.is_some() {
            self.stop().await?;
        }

        if file_exists(source.as_str()).await {
            if let Some(parent) = Path::new(&self.db_path).parent() {
                if !parent.exists() {
                    fs::create_dir_all(parent).await?;
                }
            }
            fs::copy(source.as_str(), &self.db_path).await?;
        }

        self.start().await?;
        Ok(())
    }

    pub async fn dump_exists_or_error(
        &self,
        size: Size,
    ) -> BenchmarkResult<()> {
        let path = format!("{}/{}_db", LBUG_DATA_DIR, size.to_string().to_lowercase());
        if !file_exists(path.as_str()).await {
            Err(OtherError(format!(
                "Dump file not found: {}",
                path.as_str()
            )))
        } else {
            Ok(())
        }
    }

    pub fn client(&self) -> BenchmarkResult<LbugClient> {
        match &self.db {
            Some(db) => LbugClient::new(db.clone()),
            None => Err(OtherError("Database not started".to_string())),
        }
    }

    /// Build table statistics once during warmup so the planner can use them.
    pub async fn analyze(&self) -> BenchmarkResult<()> {
        info!("Building table statistics with ANALYZE");
        let client = self.client()?;
        client.execute_query("ANALYZE").await
    }

    pub fn batch_client(&self) -> BenchmarkResult<LbugBatchClient> {
        match &self.db {
            Some(db) => Ok(LbugBatchClient::new(db.clone())),
            None => Err(OtherError("Database not started".to_string())),
        }
    }

    pub fn bulk_loader(&self) -> BenchmarkResult<LbugBulkLoader> {
        match &self.db {
            Some(db) => Ok(LbugBulkLoader::new(db.clone())),
            None => Err(OtherError("Database not started".to_string())),
        }
    }

    pub fn graph_size(&self) -> BenchmarkResult<(u64, u64)> {
        match &self.db {
            Some(db) => LbugClient::new(db.clone())?.graph_size(),
            None => Err(OtherError("Database not started".to_string())),
        }
    }
}

pub struct LbugBatchClient {
    db: Arc<lbug::Database>,
}

impl LbugBatchClient {
    pub fn new(db: Arc<lbug::Database>) -> LbugBatchClient {
        LbugBatchClient { db }
    }

    pub async fn execute_batch(
        &self,
        queries: &[String],
    ) -> BenchmarkResult<()> {
        let conn = Connection::new(&self.db)?;
        for query in queries {
            if query.trim().is_empty() || query.trim() == ";" {
                continue;
            }
            conn.query(query)?;
        }
        Ok(())
    }
}

pub struct LbugBulkLoader {
    db: Arc<lbug::Database>,
}

impl LbugBulkLoader {
    pub fn new(db: Arc<lbug::Database>) -> LbugBulkLoader {
        LbugBulkLoader { db }
    }

    pub async fn load_csv(
        &self,
        table: &str,
        csv_path: &str,
    ) -> BenchmarkResult<()> {
        let conn = Connection::new(&self.db)?;
        let query = format!("COPY {} FROM '{}';", table, csv_path);
        conn.query(&query)?;
        Ok(())
    }

    pub async fn load_parquet(
        &self,
        table: &str,
        parquet_path: &str,
    ) -> BenchmarkResult<()> {
        let conn = Connection::new(&self.db)?;
        let query = format!("COPY {} FROM '{}';", table, parquet_path);
        conn.query(&query)?;
        Ok(())
    }
}

async fn file_exists(path: &str) -> bool {
    fs::metadata(path).await.is_ok()
}

async fn report_metrics(sys: Arc<Mutex<System>>) -> BenchmarkResult<()> {
    let mut system = sys.lock().unwrap();
    system.refresh_all();
    let logical_cpus = system.cpus().len();
    let cpu_usage = system.global_cpu_usage() as i64 / logical_cpus as i64;
    CPU_USAGE_GAUGE.set(cpu_usage);

    let mem_used = system.used_memory();
    MEM_USAGE_GAUGE.set(mem_used as i64);

    LBUG_CPU_USAGE_GAUGE.set(cpu_usage);
    LBUG_MEM_USAGE_GAUGE.set(mem_used as i64);

    Ok(())
}
