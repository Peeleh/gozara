use std::{
    mem,
    collections::{HashMap, BTreeMap, BTreeSet},
    sync::Arc,
    path::{PathBuf, Path}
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

use peyk::{
    blob_transfer::{
        self,
        Direction, Outcome,
        IncomingTransfer,
        PULL_PROTOCOL, PUSH_PROTOCOL,
        TIMEOUT_WINDOW,
        TransferPermit, TransferOutcome,
    },
    FromSwarm, ToSwarm,
};

struct State {
    tx_to_swarm: mpsc::Sender<ToSwarm>,

    blob_transfer_control: peyk::Control,

    // to gate i/o usage
    download_permit: Arc<Semaphore>,
    upload_permit: Arc<Semaphore>
}

impl State {
    fn new(
        tx_to_swarm: mpsc::Sender<ToSwarm>,
        blob_transfer_control: peyk::Control,
    ) -> Self {
        State {
            tx_to_swarm,
            blob_transfer_control,
            download_permit: Arc::new(Semaphore::new(32)), // 32 * 4 = 128 MiB of inflight downloads
            upload_permit: Arc::new(Semaphore::new(20)),   // 20 * 4 =  80 MiB of inflight uploads
        }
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
    mut rx_incoming_transfer: mpsc::Receiver<IncomingTransfer>,
    mut rx_transfer_outcome: mpsc::Receiver<TransferOutcome>,
    mut rx_from_swarm: mpsc::Receiver<FromSwarm>,
    tx_to_swarm: mpsc::Sender<ToSwarm>,
    blob_transfer_control: peyk::Control,
    shutdown: CancellationToken
) -> Result<tokio::task::JoinHandle<()>> {
    let mut state = State::new(
        tx_to_swarm,
        blob_transfer_control,
    );
    let mut timer_maintenance = interval(Duration::from_secs(10));
    let jh = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Received shutdown request.");
                    break
                },
                // to advance blobs to completion
                _i = timer_maintenance.tick() => {
                    state.maintain().await;
                },
                // swarm handlers
                hm = rx_from_swarm.recv() => match hm {
                    Some(h_msg) => match h_msg {
                        // a gossip by storage providers
                        FromSwarm::WouldStore(peer) => {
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
