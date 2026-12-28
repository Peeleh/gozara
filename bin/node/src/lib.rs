use std::{
    path::PathBuf,
    sync::Arc,
};
use eyre::{eyre, Result};
use tracing::{info, warn};
use tokio::{
    sync::{mpsc, oneshot, Semaphore},
    time::{Duration, interval},
};
use tokio_util::sync::CancellationToken;
use blake3::Hash;
use libp2p::PeerId;
use sqlx::{
    PgPool,
    postgres::PgPoolOptions
};
use libp2p_stream::Control;
use peyk::{
    blob_transfer::{
        self,
        Direction, Outcome,
        IncomingTransfer,
        PULL_PROTOCOL, PUSH_PROTOCOL,
        TransferPermit, TransferOutcome,
    },
    protocol::CHUNK_SIZE,
    FromSwarm, ToSwarm,
};

#[derive(sqlx::Type, Debug, Clone)]
#[sqlx(type_name = "request_status", rename_all = "lowercase")]
enum RequestStatus {
    Pending,
    Finished,
    Failed,
}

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

struct State {
    db_pool: PgPool,

    storage_path: PathBuf,
    // in #chunks
    storage_permit: Arc<Semaphore>,

    tx_to_swarm: mpsc::Sender<ToSwarm>,

    blob_transfer_control: Control,

    // to gate i/o usage
    download_permit: Arc<Semaphore>,
    upload_permit: Arc<Semaphore>,
}

impl State {
    async fn new(
        config: Config,
        db_pool: PgPool,
        tx_to_swarm: mpsc::Sender<ToSwarm>,
        blob_transfer_control: Control,
    ) -> Self {
        // seed storage permit
        let filled_slots = match sqlx::query!(r#"SELECT COUNT(*) FROM node_chunks"#)
            .fetch_one(&db_pool)
            .await
        {
            Ok(result) => result.count.unwrap_or_default(),
            Err(e) => {
                warn!(%e, "Failed to fetch total number of existing chunks from the DB:");
                0i64
            }
        };
        const ONE_MIB: usize = 1_048_576;
        const CHUNK_SIZE_IN_MIB: u32 = CHUNK_SIZE.div_ceil(ONE_MIB) as u32;
        let rem_storage_capacity_in_chunks = (config.storage_capacity * 1024u32)
            .div_ceil(CHUNK_SIZE_IN_MIB)
            .checked_sub(filled_slots as u32)
            .expect("Storage capacity should be known");
        info!(%CHUNK_SIZE_IN_MIB, "Can store up to {rem_storage_capacity_in_chunks} chunk:");
        State {
            db_pool,
            storage_path: PathBuf::from(config.storage_path),
            storage_permit: Arc::new(Semaphore::new(rem_storage_capacity_in_chunks as usize)),
            tx_to_swarm,
            blob_transfer_control,
            download_permit: Arc::new(Semaphore::new(config.download_allowance as usize)),
            upload_permit: Arc::new(Semaphore::new(config.upload_allowance as usize)),
        }
    }

    async fn delete_old_chunks(&self) -> Result<()> {
        let to_be_deleted_chunks = sqlx::query_scalar!(
            r#"
            DELETE FROM node_chunks
            WHERE created_at < NOW() - INTERVAL '1 hour'
            RETURNING hash
            "#
        )
            .fetch_all(&self.db_pool)
            .await?;
        for hash in to_be_deleted_chunks.iter() {
            let chunk_path = self.storage_path.as_path().join(hash);
            if let Err(e) = tokio::fs::remove_file(&chunk_path).await {
                warn!(file = %chunk_path.display(), error = %e, "Deletion failed.");
            }
        }
        // todo: check for any dangling permits

        Ok(())
    }

    /// gossip storage availability
    fn would_store(&self) {
        if self.storage_permit.available_permits() > 0 {
            if let Err(e) = self.tx_to_swarm.try_send(ToSwarm::WouldStore) {
                warn!(error = %e, "Failed to send `WouldStore` message to swarm.");
            }
        } else {
            warn!("No permits to store.");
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
        info!(chunk = %hash, %from, "Incoming pull request:");
        let Ok(permit) = self
            .upload_permit
            .clone()
            .try_acquire_owned()
        else {
            warn!("Could not obtain an upload permit.");
            let _ = reply_tx.send(None);
            return
        };
        let hash_str = hash.to_hex().to_string();
        let chunk_exists = match self.chunk_exists(&hash_str).await {
            Ok(ex) => ex,
            Err(e) => {
                let _ = reply_tx.send(None);
                warn!(%e, "DB error:");
                return
            }
        };
        if !chunk_exists {
            let _ = reply_tx.send(None);
            warn!("Missing chunk.");
            return
        }
        if reply_tx.send(Some(
            TransferPermit {
                path: self.storage_path.as_path().join(&hash_str),
                permit
            }
        )).is_ok() {
            info!("Chunk upload is initiated.");
            if let Err(e) = sqlx::query!(
                r#"
                INSERT INTO node_chunk_requests (
                    chunk_hash,
                    peer_id
                )
                VALUES($1, $2)
                "#,
                hash.to_string(),
                from.to_string()
            )
            .execute(&self.db_pool)
            .await {
                warn!(%e, "DB insert failed(node_chunk_requests):");
            }
        }
    }

    async fn handle_incoming_pull_outcome(
        &self,
        peer: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        let request_status = if succeeded { RequestStatus::Finished } else { RequestStatus::Failed };
        let fetch_result = match sqlx::query!(
            r#"
            SELECT
               id
            FROM node_chunk_requests
            WHERE chunk_hash = $1 AND peer_id = $2
            ORDER BY id DESC LIMIT 1
            "#,
            hash.to_string(),
            peer.to_string()
        )
        .fetch_optional(&self.db_pool)
        .await {
            Ok(Some(row)) => Some(row.id),
            Ok(None) => None,
            Err(e) => {
                warn!(chunk = %hash, to = %peer, error = %e,
                    "Failed to fetch request id from the DB:"
                );
                None
            }
        };
        let Some(request_id) = fetch_result else {
            // just insert the completion event
            warn!(chunk = %hash, to = %peer, "No request_id for the pull request:");
            let db_updated = match sqlx::query!(
                r#"
                INSERT INTO node_chunk_requests (
                    chunk_hash,
                    peer_id,
                    status
                )
                VALUES($1, $2, $3)
                "#,
                hash.to_string(),
                peer.to_string(),
                request_status as RequestStatus
            )
            .execute(&self.db_pool)
            .await {
                Ok(_) => true,
                Err(e) => {
                    warn!(%e, "DB insert failed(node_chunk_requests):");
                    false
                }
            };
            info!(chunk = %hash, to = %peer, %succeeded, %db_updated, "Push finished:");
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
            &request_id,
        )
        .execute(&self.db_pool)
        .await {
            Ok(result) => {
                result.rows_affected() > 0
            }
            Err(e) => {
                warn!(%e, "DB update failed(request accounting):");
                false
            }
        };
        info!(chunk = %hash, to = %peer, %succeeded, %db_updated, "Push finished:");
    }

    async fn handle_incoming_push_request(
        &self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        info!(chunk = %hash, %from, "Incoming push request:");
        let Ok(permit) = self
            .download_permit
            .clone()
            .try_acquire_owned()
        else {
            warn!("Could not obtain a download permit.");
            let _ = reply_tx.send(None);
            return
        };
        let hash_str = hash.to_hex().to_string();
        let chunk_exists = match self.chunk_exists(&hash_str).await {
            Ok(ex) => ex,
            Err(e) => {
                let _ = reply_tx.send(None);
                warn!(error = %e, "DB error.");
                return
            }
        };
        if chunk_exists {
            let _ = reply_tx.send(None);
            warn!("Chunk already exists.");
            return
        }
        if reply_tx.send(Some(
            TransferPermit {
                path: self.storage_path.as_path().join(&hash_str),
                permit
            }
        )).is_ok() {
            info!("Chunk download is initiated.");
            // todo: accounting flow
        }
    }

    async fn handle_incoming_push_outcome(
        &self,
        peer: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        info!(chunk = %hash, from = %peer, succeeded = %succeeded, "Pull is finished:");
        if !succeeded {
            return
        }
        if let Err(e) = sqlx::query!(
            r#"
            INSERT INTO node_chunks (
                hash
            )
            VALUES ($1)"#,
            hash.to_string(),
        )
        .execute(&self.db_pool)
        .await {
            warn!(%e, "DB insert failed:");
            let chunk_path = self.storage_path.as_path().join(hash.to_hex().to_string());
            if let Err(e) = tokio::fs::remove_file(&chunk_path).await {
                warn!(%e, "Failed to delete the `DB insert failed` file:");
            }
            return
        }
        info!("Chunk is saved to disk.");
    }

    async fn handle_outgoing_transfer_outcome(
        &self,
        peer: PeerId,
        hash: Hash,
        direction: Direction,
        succeeded: bool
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
    let state = State::new(
        config,
        db_pool,
        tx_to_swarm,
        blob_transfer_control,
    ).await;

    let mut timer_maintenance = interval(Duration::from_secs(10));
    let mut timer_cleanup = interval(Duration::from_secs(600));
    state.would_store();
    let jh = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Received shutdown request, shutting down...");
                    break
                },
                _ = timer_cleanup.tick() => {
                    let _ = state.delete_old_chunks().await;
                },
                _ = timer_maintenance.tick() => {
                    state.would_store();
                },
                // swarm handlers
                hm = rx_from_swarm.recv() => match hm {
                    Some(h_msg) => match h_msg {
                        // a gossip by storage providers
                        FromSwarm::StorageHint(peer) => {
                            // todo: replicate chunks
                        }
                        FromSwarm::Request { .. } => {}
                        FromSwarm::Response { .. } => {}
                        _ => ()
                    }
                    None => {
                        warn!("Swarm channel is closed.");
                        break
                    }
                },
                // <blob transfer>
                // incoming transfers
                i = rx_incoming_transfer.recv() => match i {
                    Some(IncomingTransfer { from, hash, direction, reply_tx }) =>  match direction {
                        Direction::Pull => {
                            state.handle_incoming_pull_request(from, hash, reply_tx).await;
                        }
                        Direction::Push => {
                            state.handle_incoming_push_request(from, hash, reply_tx).await;
                        }
                    }
                    None => {
                        warn!("Incoming transfer channel is closed.");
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
                        ) =>  {
                            state.handle_outgoing_transfer_outcome(
                                peer, hash, direction, succeeded
                            ).await;
                        }
                    }
                    None => {
                        warn!("Transfer outcome channel is closed.");
                        break
                    }
                },
            }
        }
    });
    Ok(jh)
}
