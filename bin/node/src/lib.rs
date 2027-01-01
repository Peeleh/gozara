use std::{
    path::PathBuf,
    sync::Arc,
    collections::HashMap,
};
use eyre::{eyre, Result};
use tracing::{info, warn};
use tokio::{
    sync::{
        mpsc, oneshot,
        Semaphore, OwnedSemaphorePermit
    },
    time::{Instant, Duration, interval},
};
use tokio_util::sync::CancellationToken;
use blake3::Hash;
use libp2p::PeerId;
use sqlx::{
    PgPool,
    postgres::PgPoolOptions,
};
use libp2p_stream::Control;
use peyk::{
    blob_transfer::{
        self,
        Direction, Outcome,
        IncomingTransfer,
        PULL_PROTOCOL, PUSH_PROTOCOL,
        TransferPermit, TransferOutcome,
        TIMEOUT_WINDOW,
    },
    protocol::CHUNK_SIZE,
    FromSwarm, ToSwarm,
};

#[derive(Debug, Clone)]
pub struct Config {
    pub db_url: String,
    // in GiB
    pub storage_capacity: u32,
    // chunks are saved here
    pub storage_path: String,
    // k concurrent inflight chunk download/uploads
    pub download_allowance: u32,
    pub upload_allowance: u32,
}

#[derive(sqlx::Type, Debug, Clone)]
#[sqlx(type_name = "request_status", rename_all = "lowercase")]
enum RequestStatus {
    Pending,
    Finished,
    Failed,
}

struct PushRequestContext {
    from: PeerId,
    storage_permit: OwnedSemaphorePermit,
    created_at: Instant,
}

struct State {
    db_pool: PgPool,

    storage_path: PathBuf,
    // unit: chunk
    storage_allowance: Arc<Semaphore>,
    acquired_storage_permit: OwnedSemaphorePermit,

    push_requests: HashMap<Hash, PushRequestContext>,

    tx_to_swarm: mpsc::Sender<ToSwarm>,

    blob_transfer_control: Control,

    // to gate i/o usage
    download_allowance: Arc<Semaphore>,
    upload_allowance: Arc<Semaphore>,
}

impl State {
    async fn new(
        config: Config,
        db_pool: PgPool,
        tx_to_swarm: mpsc::Sender<ToSwarm>,
        blob_transfer_control: Control,
    ) -> Result<Self> {
        // todo: remove stale chunks first
        // todo: clear the dir if chunk is not in the db
        // seed storage permit
        let num_chunks = sqlx::query!(r#"SELECT COUNT(*) FROM node_chunks"#)
            .fetch_one(&db_pool)
            .await
            .map(|query_result| query_result.count.unwrap_or_default())?;
        const CHUNK_SIZE_IN_MIB: u32 = {
            const ONE_MIB: usize = 1 << 20;
            (CHUNK_SIZE / ONE_MIB) as u32
        };
        let storage_capacity_in_chunks =
            (config.storage_capacity * 1024u32 / CHUNK_SIZE_IN_MIB) as usize;
        let storage_allowance = Arc::new(Semaphore::new(storage_capacity_in_chunks));
        let acquired_storage_permit = storage_allowance
            .clone()
            .try_acquire_many_owned(num_chunks as u32)
            .map_err(|e| eyre!(
                "Stored chunks exceed storage: capacity = {}, occupied = {}, error = {e:?}",
                storage_allowance.available_permits(),
                num_chunks
            ))?;
        info!(
            free = %storage_allowance.available_permits(),
            occupied = %num_chunks,
            "Storage capacity summary"
        );

        Ok(State {
            db_pool,
            storage_path: PathBuf::from(config.storage_path),
            storage_allowance,
            acquired_storage_permit,
            push_requests: HashMap::new(),
            tx_to_swarm,
            blob_transfer_control,
            download_allowance: Arc::new(Semaphore::new(config.download_allowance as usize)),
            upload_allowance: Arc::new(Semaphore::new(config.upload_allowance as usize)),
        })
    }

    async fn delete_chunk_file(
        &self,
        hash_str: &str
    ) {
        let chunk_path = self.storage_path.join(hash_str);
        if let Err(e) = tokio::fs::remove_file(&chunk_path).await {
            warn!(path = %chunk_path.display(), error = ?e, "Failed to delete chunk file");
        } else {
            info!(path = %chunk_path.display(), "Chunk file was deleted");
        }
    }

    async fn delete_stale_chunks(&mut self) {
        let query_result = sqlx::query_scalar!(
            r#"
            DELETE FROM node_chunks
            WHERE created_at < NOW() - INTERVAL '1 hour'
            RETURNING hash
            "#
        )
            .fetch_all(&self.db_pool)
            .await;
        let stale_chunks = match query_result {
            Ok(hash_list) => hash_list,
            Err(e) => {
                warn!(error = ?e, "Failed to delete stale chunks from the DB");
                return
            }
        };
        for hash_str in stale_chunks.iter() {
            self.delete_chunk_file(hash_str).await;
        }
        if let Some(_) = self.acquired_storage_permit.split(stale_chunks.len()) {
            info!(stale_permits = %stale_chunks.len(), "Storage permits released");
        } else {
            warn!("No storage permits were released");
        }
    }

    async fn record_chunk_to_db(
        &self,
        hash_str: &str,
    ) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO node_chunks (
                hash
            )
            VALUES ($1)"#,
            hash_str,
        )
        .execute(&self.db_pool)
        .await?;
        
        Ok(())
    }

    async fn maintain_push_requests(&mut self) {
        let now = Instant::now();
        let expired_push_requests: Vec<_> = self
            .push_requests
            .extract_if(|_, pr_ctx|
                now.duration_since(pr_ctx.created_at).as_secs() > 2 * TIMEOUT_WINDOW
            )
            .collect();
        for (hash, pr_ctx) in expired_push_requests.into_iter() {
            let hash_str = hash.to_string();
            let chunk_path = self.storage_path.join(&hash_str);
            match tokio::fs::try_exists(&chunk_path).await {
                Ok(file_exists) => {
                    if !file_exists {
                        warn!(chunk = %hash, from = %pr_ctx.from, "Push request is expired");
                        continue
                    }
                    if let Err(e) = self.record_chunk_to_db(&hash_str).await {
                        warn!(chunk = %hash_str, error = ?e,
                            "DB insert failed(expired chunk)"
                        );
                        self.delete_chunk_file(&hash_str).await;
                    } else {
                        self.acquired_storage_permit.merge(pr_ctx.storage_permit);
                        info!(chunk = %hash_str, from = %pr_ctx.from,
                            "Expired chunk is recovered"
                        );
                    }
                }
                Err(e) => {
                    self.delete_chunk_file(&hash_str).await;
                    warn!(chunk = %hash, from = %pr_ctx.from, path = %chunk_path.display(),
                        error = ?e,
                        "Unable to check chunk file's existence so will drop its storage permit"
                    );
                }
            }
        }
    }

    /// gossip storage availability
    fn would_store(&self) {
        if self.storage_allowance.available_permits() > 0 {
            if let Err(e) = self.tx_to_swarm.try_send(ToSwarm::WouldStore) {
                warn!(error = ?e, "Failed to send `WouldStore` message to swarm");
            }
        }
    }

    async fn chunk_exists(
        &self,
        hash: &str
    ) -> Result<bool> {
        let exists = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM node_chunks WHERE hash = $1
            ) AS "exists!:bool""#,
            hash
        )
        .fetch_one(&self.db_pool)
        .await?;

        Ok(exists)
    }

    async fn handle_incoming_pull_request(
        &self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        info!(chunk = %hash, %from, "Incoming pull request");
        let Ok(permit) = self
            .upload_allowance
            .clone()
            .try_acquire_owned()
        else {
            warn!("Could not obtain an upload permit");
            let _ = reply_tx.send(None);
            return
        };
        let hash_str = hash.to_string();
        let chunk_exists = match self.chunk_exists(&hash_str).await {
            Ok(ex) => ex,
            Err(e) => {
                let _ = reply_tx.send(None);
                warn!(chunk = %hash, error = ?e,
                    "Failed to check chunk's existence on the DB(incoming pull request)"
                );
                return
            }
        };
        if !chunk_exists {
            let _ = reply_tx.send(None);
            warn!("Missing chunk");
            return
        }
        if reply_tx.send(Some(
            TransferPermit {
                path: self.storage_path.join(&hash_str),
                permit
            }
        )).is_ok() {
            info!(chunk = %hash, to = %from, "Upload is initiated");
            if let Err(e) = sqlx::query!(
                r#"
                INSERT INTO node_chunk_requests (
                    chunk_hash,
                    peer_id
                )
                VALUES($1, $2)
                "#,
                hash_str,
                from.to_string()
            )
            .execute(&self.db_pool)
            .await {
                warn!(error = ?e, "DB insert failed(node_chunk_requests)");
            }
        }
    }

    async fn handle_incoming_pull_outcome(
        &self,
        to: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        let request_status = if succeeded { RequestStatus::Finished } else { RequestStatus::Failed };
        let hash_str = hash.to_string();
        let to_str = to.to_string();
        let fetch_result = match sqlx::query!(
            r#"
            SELECT
               id
            FROM node_chunk_requests
            WHERE chunk_hash = $1 AND peer_id = $2 AND status = 'pending'
            ORDER BY id DESC LIMIT 1
            "#,
            &hash_str,
            &to_str
        )
        .fetch_optional(&self.db_pool)
        .await {
            Ok(Some(row)) => Some(row.id),
            Ok(None) => None,
            Err(e) => {
                warn!(chunk = %hash, %to, error = ?e, "Failed to fetch request id from the DB");
                None
            }
        };
        let Some(request_id) = fetch_result else {
            // just insert the completion event
            warn!(chunk = %hash, %to, "No request_id for the pull request");
            let db_updated = match sqlx::query!(
                r#"
                INSERT INTO node_chunk_requests (
                    chunk_hash,
                    peer_id,
                    status,
                    completed_at
                )
                VALUES($1, $2, $3, NOW())
                "#,
                &hash_str,
                &to_str,
                request_status as RequestStatus
            )
            .execute(&self.db_pool)
            .await {
                Ok(_) => true,
                Err(e) => {
                    warn!(error = ?e, "DB insert failed(node_chunk_requests)");
                    false
                }
            };
            info!(chunk = %hash, %to, %succeeded, %db_updated, "Upload is finished");
            return
        };
        let db_updated = match sqlx::query!(
            r#"
            UPDATE node_chunk_requests
            SET
                status = $1,
                completed_at = NOW()
            WHERE id = $2
            "#,
            request_status as RequestStatus,
            request_id,
        )
        .execute(&self.db_pool)
        .await {
            Ok(result) => {
                result.rows_affected() > 0
            }
            Err(e) => {
                warn!(error = ?e, "DB update failed(request accounting)");
                false
            }
        };
        info!(chunk = %hash, %to, %succeeded, %db_updated, "Upload is finished");
    }

    async fn handle_incoming_push_request(
        &mut self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        info!(chunk = %hash, %from, "Incoming push request");
        if let Some(PushRequestContext { from: ex_peer, .. }) = self.push_requests.get(&hash) {
            warn!(chunk = %hash, inflight_from = %ex_peer, "Another push is already inflight");
            let _ = reply_tx.send(None);
            return
        }
        let Ok(storage_permit) = self
            .storage_allowance
            .clone()
            .try_acquire_owned()
        else {
            warn!("Could not obtain storage permit");
            let _ = reply_tx.send(None);
            return
        };
        let Ok(download_permit) = self
            .download_allowance
            .clone()
            .try_acquire_owned()
        else {
            warn!("Could not obtain download permit");
            let _ = reply_tx.send(None);
            return
        };
        let hash_str = hash.to_string();
        let chunk_exists = match self.chunk_exists(&hash_str).await {
            Ok(ex) => ex,
            Err(e) => {
                let _ = reply_tx.send(None);
                warn!(chunk = %hash, error = ?e,
                    "Failed to check chunk's existence on the DB(incoming push request)"
                );
                return
            }
        };
        if chunk_exists {
            let _ = reply_tx.send(None);
            warn!("Chunk already exists");
            return
        }
        if reply_tx.send(Some(
            TransferPermit {
                path: self.storage_path.join(&hash_str),
                permit: download_permit
            }
        )).is_ok() {
            self.push_requests.insert(
                hash,
                PushRequestContext {
                    from,
                    storage_permit,
                    created_at: Instant::now()
                }
            );
            info!("Chunk download is initiated");
            // todo: accounting flow
        }
    }

    async fn handle_incoming_push_outcome(
        &mut self,
        from: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        let Some(PushRequestContext { from: ex_peer, .. }) = self
            .push_requests
            .get(&hash)
        else {
            warn!(chunk = %hash, %from, %succeeded, "Push request context is missing");
            return
        };
        if from != *ex_peer {
            warn!(chunk = %hash, expected = %ex_peer, actual = %from,
                "Received push outcome but peers mismatch"
            );
            return
        }

        let PushRequestContext { storage_permit, .. } = self
            .push_requests
            .remove(&hash)
            .unwrap();
        let hash_str = hash.to_string();
        if succeeded {
            if let Err(e) = self.record_chunk_to_db(&hash_str).await {
                warn!(chunk = %hash, error = ?e, "DB insert failed(downloaded chunk)");
                self.delete_chunk_file(&hash_str).await;
            } else {
                self.acquired_storage_permit.merge(storage_permit);
                info!(chunk = %hash, %from, "Chunk is downloaded and saved to disk");
            }
        } else {
            warn!(chunk = %hash, %from, "Download failed");
            // try deleting the orphaned file
            self.delete_chunk_file(&hash_str).await;
        }
    }

    async fn handle_outgoing_transfer_outcome(
        &self,
        _peer: PeerId,
        _hash: Hash,
        _direction: Direction,
        _succeeded: bool
    ) {
        // todo
    }
}

pub async fn run(
    config: Config,
    mut blob_transfer_control: Control,
    mut rx_from_swarm: mpsc::Receiver<FromSwarm>,
    tx_to_swarm: mpsc::Sender<ToSwarm>,
    shutdown: CancellationToken
) -> Result<tokio::task::JoinHandle<()>> {
    // db
    let db_pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(3))
        .idle_timeout(Duration::from_secs(10))
        .connect(&config.db_url)
        .await?;
    sqlx::migrate!("../../migrations")
        .run(&db_pool)
        .await
        .expect("Failed to run migrations");
    let (tx_incoming_transfer, mut rx_incoming_transfer) = mpsc::channel(128);
    let (tx_transfer_outcome, mut rx_transfer_outcome) = mpsc::channel(256);
    blob_transfer::accept_pushes(
        blob_transfer_control.accept(PUSH_PROTOCOL)?,
        CHUNK_SIZE,
        tx_incoming_transfer.clone(),
        tx_transfer_outcome.clone()
    );
    blob_transfer::accept_pulls(
        blob_transfer_control.accept(PULL_PROTOCOL)?,
        tx_incoming_transfer,
        tx_transfer_outcome.clone()
    );
    if let Err(e) = tokio::fs::create_dir_all(&config.storage_path).await {
        return Err(
            eyre!("Failed to create the chunk storage dir({}): {:?}", config.storage_path, e)
        )
    }
    let mut state = State::new(
        config,
        db_pool,
        tx_to_swarm,
        blob_transfer_control,
    ).await?;
    let mut timer_maintenance = interval(Duration::from_secs(10));
    let mut timer_cleanup = interval(Duration::from_secs(600));
    let jh = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Received shutdown request, shutting down...");
                    break
                },
                _ = timer_cleanup.tick() => {
                    state.delete_stale_chunks().await;
                },
                _ = timer_maintenance.tick() => {
                    state.maintain_push_requests().await;
                    state.would_store();
                },
                // swarm handlers
                hm = rx_from_swarm.recv() => match hm {
                    Some(h_msg) => match h_msg {
                        // a gossip by storage providers
                        FromSwarm::StorageHint(_peer) => {
                            // todo: replicate chunks
                        }
                        FromSwarm::Request { .. } => {}
                        FromSwarm::Response { .. } => {}
                        _ => ()
                    }
                    None => {
                        warn!("Swarm channel is closed");
                        break
                    }
                },
                // incoming transfers
                i = rx_incoming_transfer.recv() => match i {
                    Some(IncomingTransfer { from, hash, direction, reply_tx }) => match direction {
                        Direction::Pull => {
                            state.handle_incoming_pull_request(from, hash, reply_tx).await;
                        }
                        Direction::Push => {
                            state.handle_incoming_push_request(from, hash, reply_tx).await;
                        }
                    }
                    None => {
                        warn!("Incoming transfer channel is closed");
                        break
                    }
                },
                // outcomes
                o = rx_transfer_outcome.recv() => match o {
                    Some(outcome) => match outcome {
                        TransferOutcome::Incoming(
                            Outcome { peer, hash, direction, succeeded }
                        ) => match direction {
                            Direction::Pull => {
                                state.handle_incoming_pull_outcome(
                                    peer, hash, succeeded
                                ).await;
                            }
                            Direction::Push => {
                                state.handle_incoming_push_outcome(
                                    peer, hash, succeeded
                                ).await;
                            }
                        }
                        TransferOutcome::Outgoing(
                            Outcome { peer, hash, direction, succeeded }
                        ) => {
                            state.handle_outgoing_transfer_outcome(
                                peer, hash, direction, succeeded
                            ).await;
                        }
                    }
                    None => {
                        warn!("Transfer outcome channel is closed");
                        break
                    }
                },
            }
        }
    });
    Ok(jh)
}
