use std::{
    fs,
    time::SystemTime,
    path::PathBuf,
    sync::Arc,
};
use eyre::Result;
use tracing::{info, warn, debug};
use tokio::{
    sync::{mpsc, oneshot, Semaphore},
    time::{Duration, interval},
};
use tokio_util::sync::CancellationToken;
use blake3::Hash;
use libp2p::PeerId;
use chrono::{DateTime, Utc};
use sqlx::{
    PgPool,
    postgres::PgPoolOptions
};
use common::BLOB_TTL;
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

#[derive(Debug)]
struct Chunk {
    hash: Hash,
    path: PathBuf,
    created_at: DateTime<Utc>
}

struct State {
    db_pool: PgPool,

    storage_path: PathBuf,
    // in KiB
    storage_permit: Arc<Semaphore>,

    tx_to_swarm: mpsc::Sender<ToSwarm>,

    blob_transfer_control: peyk::Control,

    // to gate i/o usage
    download_permit: Arc<Semaphore>,
    upload_permit: Arc<Semaphore>,
}

impl State {
    fn new(
        config: Config,
        db_pool: PgPool,
        tx_to_swarm: mpsc::Sender<ToSwarm>,
        blob_transfer_control: peyk::Control,
    ) -> Self {
        let storage_capacity_kib = (config.storage_capacity as u64 * 1_048_576) as usize;
        State {
            db_pool,
            storage_path: PathBuf::from(config.storage_path),
            storage_permit: Arc::new(Semaphore::new(storage_capacity_kib)),
            tx_to_swarm,
            blob_transfer_control,
            download_permit: Arc::new(Semaphore::new(config.download_allowance as usize)),
            upload_permit: Arc::new(Semaphore::new(config.upload_allowance as usize)),
        }
    }

    async fn delete_old_chunks(&mut self) -> Result<()> {
        // db
        match sqlx::query!(
            r#"
            DELETE FROM node_chunks
            WHERE created_at < NOW() - INTERVAL '1 hour'
            "#
        )
            .execute(&self.db_pool)
            .await
        {
            Ok(r) => debug!("DB clean up: `{}` chunks were dropped.", r.rows_affected()),
            Err(e) => warn!("Could not clean up the DB.")
        };
        // disk
        let now = SystemTime::now();
        let max_ttl = Duration::from_secs(BLOB_TTL);
        for entry in fs::read_dir(self.storage_path.as_path())? {
            let entry = entry?;
            let chunk_path = entry.path();
            if !chunk_path.is_file() {
                continue
            }
            let metadata = entry.metadata()?;
            if let Ok(modified_on) = metadata.modified() {
                if now.duration_since(modified_on).unwrap_or_default() > max_ttl {
                    match fs::remove_file(&chunk_path) {
                        Ok(_) => debug!(chunk = %chunk_path.display(), "Deleted with success."),
                        Err(e) => debug!(chunk = %chunk_path.display(), error = %e,
                            "Failed to delete."
                        )
                    };
                }
            }
        }
        // todo: release permits

        Ok(())
    }

    fn can_store_more_chunks(&self) -> bool {
        const ONE_CHUNK_KIB: usize = 2 << 12;
        self.storage_permit.available_permits() >= ONE_CHUNK_KIB
    }

    async fn fetch_chunk_from_db(
        &self,
        hash: Hash
    ) -> Option<Chunk> {
        match sqlx::query!(
            r#"SELECT path, created_at from node_chunks WHERE hash = $1"#,
            hash.to_hex().to_string()
        )
        .fetch_optional(&self.db_pool)
        .await
        {
            Ok(Some(row)) => Some(Chunk {
                hash,
                path: PathBuf::from(&row.path),
                created_at: row.created_at
            }),
            Ok(None) => None,
            Err(e) => {
                warn!(chunk = %hash, error = %e, "Failed to fetch chunk from the DB.");
                None
            }
        }
    }

    async fn handle_incoming_pull_request(
        &mut self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        debug!(chunk = %hash, from = %from, "A new incoming pull request.");
        let Some(chunk) = self.fetch_chunk_from_db(hash).await else {
            let _ = reply_tx.send(None);
            debug!("No such chunk.");
            return
        };
        let Ok(permit) = self
            .upload_permit
            .clone()
            .try_acquire_owned()
        else {
            debug!("Could not obtain an upload permit.");
            let _ = reply_tx.send(None);
            return
        };
        let _ = reply_tx.send(Some(
            TransferPermit {
                path: chunk.path,
                permit
            }
        ));
        debug!("Chunk upload is initiated.");
        // todo: accounting flow
    }

    async fn handle_incoming_push_request(
        &mut self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        debug!(chunk = %hash, from = %from, "A new incoming push request.");
        if self.fetch_chunk_from_db(hash).await.is_some() {
            let _ = reply_tx.send(None);
            debug!("Chunk already exists.");
            return
        };
        let Ok(permit) = self
            .download_permit
            .clone()
            .try_acquire_owned()
        else {
            debug!("Could not obtain a download permit.");
            let _ = reply_tx.send(None);
            return
        };
        let _ = reply_tx.send(Some(
            TransferPermit {
                path: self.storage_path.as_path().join(hash.to_hex().to_string()),
                permit
            }
        ));
    }

    async fn handle_incoming_pull_outcome(
        &mut self,
        peer: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        if !succeeded {
            debug!(chunk = %hash, from = %peer, "Incoming pull failed.");
            return
        }
        debug!(chunk = %hash, from = %peer, "Incoming pull succeeded.");
        // todo: accounting flow
    }

    async fn handle_incoming_push_outcome(
        &mut self,
        peer: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        if !succeeded {
            debug!(chunk = %hash, from = %peer, "Incoming push failed.");
            return
        }
        let hash_str = hash.to_hex().to_string();
        let chunk_path = self.storage_path.as_path().join(&hash_str);
        if let Err(e) = sqlx::query!(
            r#"INSERT INTO node_chunks(hash, path) VALUES($1, $2)"#,
            hash_str,
            chunk_path.to_str().unwrap()
        )
        .execute(&self.db_pool)
        .await {
            warn!(chunk = %hash, error = %e, "DB insert failed.");
        }
        debug!(chunk = %hash, from = %peer, saved_to = %chunk_path.as_path().display(),
            "Incoming push succeeded."
        );
    }

    async fn handle_outgoing_transfer_outcome(
        &mut self,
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
    mut blob_transfer_control: peyk::Control,
    mut rx_from_swarm: mpsc::Receiver<FromSwarm>,
    tx_to_swarm: mpsc::Sender<ToSwarm>,
    shutdown: CancellationToken
) -> Result<tokio::task::JoinHandle<()>> {
    // db
    // sqlx::migrate!("./migrations").run(pool).await?;
    let db_pool = PgPoolOptions::new()
        .max_connections(50)
        .acquire_timeout(Duration::from_secs(3))
        .idle_timeout(Duration::from_secs(10))
        .connect(&config.db_url)
        .await?;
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
    let mut state = State::new(
        config,
        db_pool,
        tx_to_swarm,
        blob_transfer_control,
    );
    let _ = state.delete_old_chunks();
    let mut timer_maintenance = interval(Duration::from_secs(10));
    let mut timer_cleanup = interval(Duration::from_secs(600));
    let jh = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Received shutdown request.");
                    break
                },
                _ = timer_cleanup.tick() => {
                    let _ = state.delete_old_chunks().await;
                },
                _ = timer_maintenance.tick() => {
                    // gossip storage availability
                    if state.can_store_more_chunks() {
                        let _ = state.tx_to_swarm.try_send(ToSwarm::WouldStore);
                    }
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
