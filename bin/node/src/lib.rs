use std::{
    fs,
    time::SystemTime,
    mem,
    collections::{HashMap, BTreeMap, BTreeSet},
    path::{PathBuf, Path},
    sync::Arc,
};
use eyre::{eyre, Result};
use tracing::{info, warn, debug};
use tokio::{
    sync::{mpsc, oneshot, Semaphore, OwnedSemaphorePermit},
    time::{Instant, Duration, interval},
};
use tokio_util::sync::CancellationToken;
use blake3::Hash;
use libp2p::{
    PeerId,
    kad::QueryId
};
// use sqlx::PgPool;
use common::BLOB_TTL;
use peyk::{
    blob_transfer::{
        self,
        Direction, Outcome,
        IncomingTransfer,
        PULL_PROTOCOL, PUSH_PROTOCOL,
        TIMEOUT_WINDOW,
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
    // k concurrent inflight chunks download/uploads
    pub download_allowance: u32,
    pub upload_allowance: u32,
}

struct State {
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
        tx_to_swarm: mpsc::Sender<ToSwarm>,
        blob_transfer_control: peyk::Control,
    ) -> Self {
        let storage_capacity_kib = (config.storage_capacity as u64 * 1_048_576) as usize;
        State {
            storage_path: PathBuf::from(config.storage_path),
            storage_permit: Arc::new(Semaphore::new(storage_capacity_kib)),
            tx_to_swarm,
            blob_transfer_control,
            download_permit: Arc::new(Semaphore::new(config.download_allowance as usize)),
            upload_permit: Arc::new(Semaphore::new(config.upload_allowance as usize)),
        }
    }

    async fn delete_old_chunks(&mut self) -> Result<()> {
        let now = SystemTime::now();
        let max_ttl = Duration::from_secs(BLOB_TTL);
        // todo: clean up the db
        // clean up the disk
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

    async fn maintain(&mut self) {
        // todo
    }

    async fn handle_incoming_transfer_outcome(
        &mut self,
        peer: PeerId,
        hash: Hash,
        direction: Direction,
        succeeded: bool
    ) {
        // todo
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

    fn handle_incoming_push_request(
        &mut self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        debug!(hash = %hash.to_hex(), from = %from, "A new incoming push request.");

        let Ok(permit) = self
            .download_permit
            .clone()
            .try_acquire_owned()
        else {
            debug!(hash = %hash.to_hex(), from = %from, "Could not obtain a pull permit.");
            let _ = reply_tx.send(None);
            return
        };
        // let inflight = Some(InflightPull {
        //     from,
        //     created_at: Instant::now()
        // });
        let _ = reply_tx.send(Some(
            TransferPermit {
                path: PathBuf::from("."),
                permit
            }
        ));
    }

    fn handle_incoming_pull_request(
        &mut self,
        from: PeerId,
        hash: Hash,
        reply_tx: oneshot::Sender<Option<TransferPermit>>
    ) {
        debug!(hash = %hash.to_hex(), from = %from, "A new incoming pull request.");

        let Ok(permit) = self
            .upload_permit
            .clone()
            .try_acquire_owned()
        else {
            debug!("Could not obtain a push permit.");
            let _ = reply_tx.send(None);
            return
        };
        // *inflight = Some(InflightPush {
        //     to: from,
        //     created_at: Instant::now()
        // });
        let _ = reply_tx.send(Some(
            TransferPermit {
                path: PathBuf::from("."),
                permit
            }
        ));
    }
}

pub async fn run(
    config: Config,
    mut blob_transfer_control: peyk::Control,
    mut rx_from_swarm: mpsc::Receiver<FromSwarm>,
    tx_to_swarm: mpsc::Sender<ToSwarm>,
    shutdown: CancellationToken
) -> Result<tokio::task::JoinHandle<()>> {
    // db: todo
    // sqlx::migrate!("./migrations").run(pool).await?;
    // let db_pool = PgPoolOptions::new()
    //     .max_connections(50)
    //     .acquire_timeout(Duration::from_secs(3))
    //     .idle_timeout(Duration::from_secs(10))
    //     .connect(&config.db_url)
    //     .await?;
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
                }
                _ = timer_maintenance.tick() => {
                    // gossip storage availability
                    if state.can_store_more_chunks() {
                        let _ = state.tx_to_swarm.try_send(ToSwarm::WouldStore);
                    }
                    state.maintain().await;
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
                            state.handle_incoming_pull_request(from, hash, reply_tx);
                        }
                        Direction::Push => {
                            state.handle_incoming_push_request(from, hash, reply_tx);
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
                        ) => {
                            state.handle_incoming_transfer_outcome(
                                peer, hash, direction, succeeded
                            ).await;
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
