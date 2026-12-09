//! Cluster-wide inspection: live servers/workers and scheduler entries/history.

use chrono::Utc;
use prost::Message;
use redis::AsyncCommands;

use super::{range, ServerDetail};
use crate::base::{self, pb};
use crate::rdb::{pipe_scripts, Error, RedisRdb, Result};

lua!(PRUNE_AND_LIST_ZSET, "inspect/prune_and_list_zset.lua");

impl RedisRdb {
    /// Live servers with their active workers.
    pub async fn list_servers(&self) -> Result<Vec<ServerDetail>> {
        let now = Utc::now().timestamp();
        let mut srv_inv = PRUNE_AND_LIST_ZSET.prepare_invoke();
        srv_inv.key(base::ALL_SERVERS).arg(now);
        // Prune dead worker keys in the same RTT, the same way asynq does.
        let mut wrk_inv = PRUNE_AND_LIST_ZSET.prepare_invoke();
        wrk_inv.key(base::ALL_WORKERS).arg(now);

        let mut pipe = redis::pipe();
        pipe.invoke_script(&srv_inv).invoke_script(&wrk_inv);
        let mut conn = self.conn.clone();
        let (keys, _worker_keys): (Vec<String>, Vec<String>) =
            pipe_scripts(&mut conn, &pipe, &[&PRUNE_AND_LIST_ZSET]).await?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let mut pipe = redis::pipe();
        for key in &keys {
            pipe.get(key);
        }
        let raw_servers: Vec<Option<Vec<u8>>> = pipe.query_async(&mut conn).await?;
        let mut infos = Vec::with_capacity(raw_servers.len());
        let mut pipe = redis::pipe();
        for data in raw_servers {
            let Some(Ok(info)) = data.map(|d| pb::ServerInfo::decode(d.as_slice())) else {
                continue;
            };
            let wkey = base::workers_key(&info.host, info.pid as u32, &info.server_id);
            pipe.hvals(wkey);
            infos.push(info);
        }
        if infos.is_empty() {
            return Ok(Vec::new());
        }

        let worker_batches: Vec<Vec<Vec<u8>>> = pipe.query_async(&mut conn).await?;
        let mut servers = Vec::with_capacity(infos.len());
        for (info, raw) in infos.into_iter().zip(worker_batches) {
            let workers = raw
                .iter()
                .filter_map(|w| pb::WorkerInfo::decode(w.as_slice()).ok())
                .collect();
            servers.push(ServerDetail { info, workers });
        }
        Ok(servers)
    }

    pub async fn list_scheduler_entries(&self) -> Result<Vec<pb::SchedulerEntry>> {
        let mut conn = self.conn.clone();
        let keys: Vec<String> = PRUNE_AND_LIST_ZSET
            .key(base::ALL_SCHEDULERS)
            .arg(Utc::now().timestamp())
            .invoke_async(&mut conn)
            .await?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut pipe = redis::pipe();
        for key in &keys {
            pipe.lrange(key, 0, -1);
        }
        let batches: Vec<Vec<Vec<u8>>> = pipe.query_async(&mut conn).await?;
        let total: usize = batches.iter().map(Vec::len).sum();
        let mut entries = Vec::with_capacity(total);
        for raw in batches {
            entries.extend(
                raw.iter()
                    .filter_map(|e| pb::SchedulerEntry::decode(e.as_slice()).ok()),
            );
        }
        Ok(entries)
    }

    pub async fn list_scheduler_enqueue_events(
        &self,
        entry_id: &str,
        page: usize,
        size: usize,
    ) -> Result<Vec<pb::SchedulerEnqueueEvent>> {
        let (start, stop) = range(page, size);
        let mut conn = self.conn.clone();
        let raw: Vec<Vec<u8>> = conn
            .zrevrange(
                base::scheduler_history_key(entry_id),
                start as isize,
                stop as isize,
            )
            .await?;
        raw.iter()
            .map(|e| pb::SchedulerEnqueueEvent::decode(e.as_slice()).map_err(Error::from))
            .collect()
    }
}
