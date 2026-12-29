mod blake3_wrapper;
mod blob;
pub mod admission;
pub mod bridge;

use std::{
    mem,
    collections::{HashMap, BTreeMap, BTreeSet},
    sync::Arc,
    path::PathBuf,
};
use eyre::Result;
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
use sqlx::PgPool;
use libp2p_stream::Control;
use crate::admission::{
    BlobStatus,
    MAX_CHUNKS_PER_BLOB,
    ToPortal,
};
use common::BLOB_TTL;
use crate::blob::{
    LocalBlobContext, LocalBlob, LocalChunk, InflightPush,
    RemoteBlobContext, RemoteBlob, RemoteChunk, InflightPull
};
use peyk::{
    blob_transfer::{
        self, Direction, TransferOutcome, Outcome, TIMEOUT_WINDOW
    },
    FromSwarm, ToSwarm,
    protocol::{BlobManifest, CHUNK_SIZE},
};

// provider hints are valid for 5 minutes
const STORAGE_PROVIDER_HINT_DECAY: u64 = 5 * 60;

const MAX_RETRIES: usize = 5;

// 30 minutes before a blob is marked as failed
const BLOB_STALE_DEADLINE: u64 = 30 * 60;

const MANIFEST_LOOKUP_DEADLINE: u64 = 5 * 60;

pub struct Config {
    pub db_url: String,
    pub bridge_addr: String,
    // in GiB
    pub storage_capacity: u32,
    // blobs are saved here
    pub storage_path: String,
    // k concurrent inflight chunk download/uploads
    pub download_allowance: u32,
    pub upload_allowance: u32,
}

struct State {
    db_pool: PgPool,

    storage_path: PathBuf,
    // to gate disk usage: in MiBs
    storage_permit: Arc<Semaphore>,

    remote_blob: Option<RemoteBlobContext>,
    local_blob: Option<LocalBlobContext>,

    storage_provider_hints: HashMap<PeerId, Instant>,

    tx_swarm: mpsc::Sender<ToSwarm>,

    blob_transfer_control: Control,
    tx_transfer_outcome: mpsc::Sender<TransferOutcome>,

    // to gate i/o usage: 1 permit = 4MiBs or 1 chunk inflight
    download_permit: Arc<Semaphore>,
    upload_permit: Arc<Semaphore>
}

impl State {
    fn new(
        config: Config,
        db_pool: PgPool,
        tx_swarm: mpsc::Sender<ToSwarm>,
        blob_transfer_control: Control,
        tx_transfer_outcome: mpsc::Sender<TransferOutcome>
    ) -> Self {
        let storage_cap = config.storage_capacity * 1024;
        State {
            db_pool,
            storage_path: PathBuf::from(config.storage_path),
            storage_permit: Arc::new(Semaphore::new(storage_cap as usize)),
            remote_blob: None,
            local_blob: None,
            storage_provider_hints: HashMap::new(),
            tx_swarm,
            blob_transfer_control,
            tx_transfer_outcome,
            download_permit: Arc::new(Semaphore::new(config.download_allowance as usize)),
            upload_permit: Arc::new(Semaphore::new(config.upload_allowance as usize)),
        }
    }

    async fn add_remote_blob(
        &mut self,
        id: String
    ) {
        if self.remote_blob.is_some() {
            warn!("Another remote blob is already being pulled.");
            return
        }
        self.remote_blob = Some(RemoteBlobContext {
            id,
            created_at: Instant::now(),
            blob: RemoteBlob::AwaitingManifest(vec![])
        });
        self.maintain_remote_blob().await;
    }

    async fn add_local_blob(
        &mut self,
        id: String,
        root_hash: Hash,
        merkle_leaves: Vec<Hash>,
        _admission_permit: OwnedSemaphorePermit
    ) {
        if self.local_blob.is_some() {
            warn!("Another local blob is already being pushed.");
            return
        }
        let base_path = self.storage_path.as_path().join(&id);
        if let Err(e) = tokio::fs::create_dir_all(&base_path).await {
            warn!(blob = %id, error = %e, "Failed to create the local blob folder:");
            return
        }
        let chunks: HashMap<Hash, LocalChunk> = merkle_leaves
            .iter()
            .map(|hash| (*hash, LocalChunk::AwaitingAssignment))
            .collect();
        if merkle_leaves.len() != chunks.len() {
            warn!("Blob containts duplicate chunks.");
        }
        info!(%id, "Blob is scheduled for distributiion:");
        self.local_blob = Some(LocalBlobContext {
            id,
            created_at: Instant::now(),
            blob: LocalBlob::Distributing {
                root_hash, merkle_leaves, chunks, base_path, _admission_permit
            }
        });
        self.assign_chunks();
    }

    async fn handle_publish_manifest_result(
        &mut self,
        id: String,
        query_id: QueryId,
        succeeded: bool
    ) {
        info!(blob = %id, %query_id, "Publish manifest result: ");
        let Some(LocalBlobContext {
            id: local_id,
            blob: local_blob,
            ..
        }) = self.local_blob.as_mut()
        else {
            return
        };
        // blob
        let LocalBlob::AwaitingPublishManifest { attempts, failed, .. } = local_blob else {
            warn!("The local blob is not waiting for publish manifest result.");
            return
        };
        if id != *local_id {
            warn!(expected = %local_id, "Publish manifest Ids mismatch:");
            return
        }
        if !attempts.iter().any(|(ex_query_id, _)| *ex_query_id == query_id) {
            warn!("No such query_id for the published manifest.");
            return
        }
        if succeeded {
            info!("Blob manifest is now published globally.");
            self.archive_local_blob(BlobStatus::Finished).await;
        } else {
            *failed += 1;
            if *failed >= MAX_RETRIES {
                warn!("Max publish manifest retries reached.");
                self.archive_local_blob(BlobStatus::Failed).await;
            }
        }
    }

    async fn publish_manifest(&mut self) {
        let Some(LocalBlobContext {
            id,
            blob: LocalBlob::AwaitingPublishManifest { manifest, attempts, .. },
            ..
        }) = self.local_blob.as_mut()
        else {
            warn!("Local blob is not `publishing manifest`.");
            return
        };
        let (tx_reply, rx) = oneshot::channel::<QueryId>();
        if let Err(e) = self.tx_swarm.send(ToSwarm::PublishManifest {
            blob_id: id.clone(),
            manifest: manifest.clone(),
            expires_at: Instant::now().checked_add(
                Duration::from_secs(BLOB_TTL)
            ).unwrap_or(Instant::now()), // decay immediately
            tx_reply
        }).await {
            warn!(blob = %id, error = %e, "Failed to send the manifest to the Swarm channel.");
        } else {
            let query_id = match rx.await {
                Ok(r) => r,
                Err(_) => {
                    warn!("Publish manifest reply channel is closed.");
                    return
                }
            };
            info!(blob = %id, "Manifest is now being published.");
            attempts.push((query_id, Instant::now()));
        }
    }

    async fn archive_local_blob(&mut self, final_db_status: BlobStatus) {
        let Some(LocalBlobContext { id, .. }) = self.local_blob.take() else {
            return
        };
        let db_updated = match sqlx::query!(
            "UPDATE blobs SET status = $1, updated_at = NOW() WHERE id = $2",
            final_db_status.clone() as BlobStatus,
            &id,
        )
        .execute(&self.db_pool)
        .await {
            Ok(result) => {
                result.rows_affected() > 0
            }
            Err(e) => {
                warn!(error = %e, "DB update failed(local blob archival):");
                false
            }
        };
        info!(blob = %id, status = ?final_db_status, %db_updated, "Local blob is archived.");
    }

    fn assign_chunks(&mut self) {
        let num_available_permits = self.upload_permit.available_permits();
        if num_available_permits == 0 {
            // nothing to be done
            return
        }
        let Some(LocalBlobContext {
            blob: LocalBlob::Distributing { chunks, base_path, .. },
            ..
        }) = self.local_blob.as_mut()
        else {
            return
        };
        let now = Instant::now();
        let peers: Vec<PeerId> = self
            .storage_provider_hints
            .iter()
            .map(|(peer, _)| *peer)
            .collect();
        if peers.is_empty() {
            warn!("No eligible peers to assign chunks to.");
            return
        }
        let is_eligible = |lc: &LocalChunk, peers: &[PeerId]| match lc {
            LocalChunk::AwaitingAssignment => true,
            LocalChunk::Assigned { inflight, failed, .. }  => {
                inflight.is_none()
                && peers
                    .iter()
                    .any(|peer| failed.get(peer).copied().unwrap_or_default() < MAX_RETRIES)
            },
            _ => false
        };
        for (hash, chunk) in chunks
            .iter_mut()
            .filter(|(_, c)| is_eligible(c, &peers))
            .take(num_available_permits)
        {
            let assignable_peers: Vec<_> = peers
                .iter()
                .filter(|peer| is_eligible(chunk, &[**peer]))
                .collect();
            // todo: peer selection strategy(fastest, most reliable, ...)
            let chosen_peer = {
                let mut rng = rand::rng();
                use rand::seq::IndexedRandom;
                **assignable_peers
                    .choose(&mut rng)
                    .unwrap()
            };
            let hash_hex = hash.to_hex();
            let Ok(permit) = self
                .upload_permit
                .clone()
                .try_acquire_owned()
            else {
                warn!(to = %chosen_peer, hash = %hash_hex,
                    "No upload permit for the push:"
                );
                break
            };
            let (path, failed): (PathBuf, HashMap<PeerId, usize>) = match chunk {
                LocalChunk::AwaitingAssignment => (
                    base_path.as_path().join(hash_hex.as_str()),
                    HashMap::new()
                ),
                LocalChunk::Assigned { path, failed, .. } => (
                    path.clone(),
                    mem::take(failed)
                ),
                _ => continue
            };
            let inflight = Some(InflightPush {
                to: chosen_peer,
                created_at: now
            });
            *chunk = LocalChunk::Assigned {
                path: path.clone(),
                inflight,
                failed
            };
            // push it
            info!(chunk = %hash_hex, to = %chosen_peer, "Push is initiated.");
            blob_transfer::push(
                self.blob_transfer_control.clone(),
                chosen_peer,
                *hash,
                path,
                permit,
                self.tx_transfer_outcome.clone(),
            );
        }
    }

    fn add_storage_hint(
        &mut self,
        from: PeerId
    ) {
        debug!(%from, "Received a new storage hint.");
        self.storage_provider_hints.insert(from, Instant::now());
    }

    async fn handle_manifest(
        &mut self,
        id: String,
        manifest: BlobManifest
    ) {
        let Some(RemoteBlobContext {
            id: remote_id,
            blob: remote_blob,
            ..
        }) = self.remote_blob.as_mut()
        else {
            warn!(blob = %id, "Unsolicited blob manifest.");
            return
        };
        if *remote_id != id {
            warn!(expected = %remote_id, given = %id, "Blob manifest Ids mismatch.");
            return
        }
        match remote_blob {
            RemoteBlob::AwaitingManifest(_) => {
                // todo: validate root hash
                let blob_path = self.storage_path.as_path().join(&id);
                if let Err(e) = tokio::fs::create_dir_all(&blob_path).await {
                    warn!(blob = %id, error = %e, path = %blob_path.display(),
                        "Failed to create a folder for the remote blob."
                    );
                    // todo: early fail
                    self.archive_remote_blob(BlobStatus::Failed).await;
                    return
                }
                let BlobManifest {
                    root_hash: plain_root_hash,
                    merkle_leaves: plain_merkle_leaves,
                    chunk_owners
                } = manifest;
                // validate the given merkle tree
                if plain_merkle_leaves.len() > MAX_CHUNKS_PER_BLOB {
                    warn!(blob = %id, num_chunks = %plain_merkle_leaves.len(),
                        "Manifest contains more chunks than allowed."
                    );
                    return
                }
                let calculated_root_hash = {
                    use blake3_wrapper::Blake3;
                    use rs_merkle::MerkleTree;
                    MerkleTree::<Blake3>::from_leaves(&plain_merkle_leaves)
                        .root()
                        .map(Hash::from)
                };
                let Some(actual_root_hash) = calculated_root_hash else {
                    warn!(blob = %id, "Failed to calculate manifest's merkle root.");
                    return
                };
                let expected_root_hash = Hash::from(plain_root_hash);
                if expected_root_hash != actual_root_hash {
                    warn!(blob = %id,
                        expected = %expected_root_hash.to_hex(),
                        actual = %actual_root_hash.to_hex(),
                        "Manifest's root hash is invalid."
                    );
                    return
                }
                let mut merkle_leaves = Vec::with_capacity(plain_merkle_leaves.len());
                let mut chunks = HashMap::with_capacity(plain_merkle_leaves.len());
                for plain_hash in plain_merkle_leaves.iter() {
                    let chunk_hash = Hash::from(*plain_hash);
                    merkle_leaves.push(chunk_hash);
                    let chunk_hash_hex = chunk_hash.to_hex();
                    if let Some(owner) = chunk_owners
                        .iter()
                        .find(|(_, chunk_list)| chunk_list.contains(plain_hash))
                        .map(|(owner, _)| owner)
                    {
                        chunks.insert(
                            chunk_hash,
                            RemoteChunk::Pulling {
                                path: blob_path.as_path().join(chunk_hash_hex.as_str()),
                                owners: [*owner].into(),
                                inflight: None,
                                failed: HashMap::new()
                            }
                        );
                    } else {
                        warn!(chunk = %chunk_hash_hex,
                            "No owners found for the chunk, manifest is invalid."
                        );
                        return
                    }
                }
                *remote_blob = RemoteBlob::Gathering {
                    root_hash: expected_root_hash,
                    merkle_leaves,
                    base_path: blob_path,
                    chunks
                };
            }
            RemoteBlob::Failed => {
                // todo
            }
            _ => ()
        };
    }

    async fn maintain_local_blob(&mut self) {
        let Some(LocalBlobContext {
            created_at: blob_created_at,
            blob: local_blob,
            ..
        }) = self.local_blob.as_mut()
        else {
            return
        };
        let now = Instant::now();
        if now.duration_since(*blob_created_at).as_secs() > BLOB_STALE_DEADLINE {
            self.archive_local_blob(BlobStatus::Failed).await;
            return
        }
        match local_blob {
            LocalBlob::Distributing { .. } => self.assign_chunks(),
            LocalBlob::AwaitingPublishManifest { attempts, .. } => {
                if !attempts.is_empty()
                    && now
                        .duration_since(attempts.first().unwrap().1)
                        .as_secs()
                        > BLOB_STALE_DEADLINE
                {
                    self.archive_local_blob(BlobStatus::Failed).await;
                    return
                }
                if !attempts.is_empty()
                    && now
                        .duration_since(attempts.last().unwrap().1)
                        .as_secs()
                        < TIMEOUT_WINDOW
                {
                    // nothing to be done
                    return
                }
                self.publish_manifest().await;
            }
            _ => ()
        };
    }

    async fn maintain_remote_blob(&mut self) {
        let Some(RemoteBlobContext {
            id,
            created_at: blob_created_at,
            blob: remote_blob
        }) = self.remote_blob.as_mut()
        else {
            return
        };
        let now = Instant::now();
        if now.duration_since(*blob_created_at).as_secs() > BLOB_STALE_DEADLINE {
            self.archive_remote_blob(BlobStatus::Failed).await;
            return
        }
        match remote_blob {
            RemoteBlob::AwaitingManifest(attempts) => {
                if !attempts.is_empty() {
                    if now
                        .duration_since(*attempts.first().unwrap())
                        .as_secs()
                        > MANIFEST_LOOKUP_DEADLINE
                    {
                        warn!(blob = %id, "Cannot request more manifest lookups: timeout reached.");
                        self.archive_remote_blob(BlobStatus::Failed).await;
                        return
                    }
                    if now
                        .duration_since(*attempts.last().unwrap())
                        .as_secs()
                        < TIMEOUT_WINDOW
                    {
                        // nothing to be done
                        return
                    }
                }
                if attempts.len() >= MAX_RETRIES {
                    warn!(blob = %id,
                        "Cannot request more manifest lookups: max retries attempted."
                    );
                    self.archive_remote_blob(BlobStatus::Failed).await;
                    return
                }
                if let Err(e) = self.tx_swarm.send(ToSwarm::LookupManifest {
                    blobs: vec![id.clone()],
                }).await {
                    warn!(blob = %id, error = %e,
                        "Failed to send a `lookup manifest` request to the Swarm channel."
                    );
                } else {
                    attempts.push(now);
                    debug!(blob = %id, remaining = MAX_RETRIES - attempts.len(),
                        "Sent another manifest lookup request."
                    );
                }
            },
            RemoteBlob::Gathering { chunks, .. } => {
                for (hash, chunk) in chunks.iter_mut() {
                    match chunk {
                        RemoteChunk::Pulling { path, owners, inflight, failed } => {
                            if inflight.is_some() {
                                continue
                            }
                            let Ok(permit) = self
                                .download_permit
                                .clone()
                                .try_acquire_owned()
                            else {
                                continue
                            };
                            let Some((peer, attempts)) = owners
                                .iter()
                                .filter_map(|peer| {
                                    let attempts = failed
                                        .get(peer)
                                        .copied()
                                        .unwrap_or_default();
                                    if attempts < MAX_RETRIES {
                                        Some((*peer, attempts))
                                    } else {
                                        None
                                    }
                                })
                                .min_by_key(|x| x.1)
                            else {
                                *chunk = RemoteChunk::Failed;
                                // todo: too early a fail
                                self.archive_remote_blob(BlobStatus::Failed).await;
                                return
                            };
                            *inflight = Some(InflightPull {
                                from: peer,
                                created_at: now
                            });
                            // pull it
                            blob_transfer::pull(
                                self.blob_transfer_control.clone(),
                                peer,
                                *hash,
                                path.clone(),
                                CHUNK_SIZE,
                                permit,
                                self.tx_transfer_outcome.clone(),
                            );
                            info!(chunk = %hash, from = %peer, attempt_no = %attempts,
                                "Pull is initiated:"
                            );
                        }
                        RemoteChunk::Failed => {
                            // todo
                        }
                        _ => (),
                    };
                }
                // todo: wait for inflight pulls to finish
                if chunks.values().any(|c| matches!(c, RemoteChunk::Failed)) {
                    self.archive_remote_blob(BlobStatus::Failed).await;
                }
            },
            RemoteBlob::Failed => {
                // todo
            }
        };
    }

    async fn check_for_new_blob_requests(&mut self) {
        // todo
    }

    async fn maintain(&mut self) {
        let now = Instant::now();
        self.storage_provider_hints
            .retain(|_, created_at| {
                now.duration_since(*created_at).as_secs() < STORAGE_PROVIDER_HINT_DECAY
            });
        self.maintain_local_blob().await;
        self.maintain_remote_blob().await;
        self.check_for_new_blob_requests().await;
    }

    async fn archive_remote_blob(&mut self, final_db_status: BlobStatus) {
        let Some(RemoteBlobContext { id, .. }) = self.remote_blob.take() else {
            return
        };
        let db_updated = match sqlx::query!(
            "UPDATE blobs SET status = $1, updated_at = NOW() WHERE id = $2",
            final_db_status.clone() as BlobStatus,
            &id,
        )
        .execute(&self.db_pool)
        .await {
            Ok(result) => {
                result.rows_affected() > 0
            }
            Err(e) => {
                warn!(error = %e, "DB update failed(remote blob archival):");
                false
            }
        };
        info!(blob=%id, status = ?final_db_status, %db_updated, "Remote blob is archived.");
    }

    async fn handle_transfer_outcome_for_local_blob(
        &mut self,
        to: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        info!(chunk = %hash, %to, %succeeded, "Received push outcome:");
        let Some(LocalBlobContext { id, blob: local_blob, .. }) = self.local_blob.as_mut() else {
            warn!("No local blob.");
            return
        };
        info!(chunk = %hash, %to, %succeeded, "Push is finished:");
        let LocalBlob::Distributing { root_hash, merkle_leaves, chunks, .. } = local_blob else {
            warn!("The local blob is no distributing.");
            return
        };
        let Some(chunk) = chunks.get_mut(&hash) else {
            warn!("Unsolicited chunk.");
            return
        };
        let LocalChunk::Assigned { inflight, failed, .. } = chunk else {
            warn!("Not pushing.");
            return
        };
        let Some(InflightPush { to: ex_to, .. }) = inflight else {
            warn!("No active inflight push.");
            // todo: late success
            return
        };
        if *ex_to != to {
            warn!(expected = %ex_to, "Peers do not match:");
            return
        }
        if succeeded {
            *chunk = LocalChunk::Pushed(to);
            if chunks.values().all(|c| matches!(c, LocalChunk::Pushed(_))) {
                let mut plain_merkle_leaves = Vec::with_capacity(chunks.len());
                let mut chunk_owners: BTreeMap<PeerId, BTreeSet<[u8; 32]>> = BTreeMap::new();
                for hash in merkle_leaves.iter() {
                    let plain_hash: [u8; 32] = *hash.as_bytes();
                    plain_merkle_leaves.push(plain_hash);
                    let owner = chunks.get(hash).unwrap().extract_owner().unwrap();
                    chunk_owners.entry(owner).or_default().insert(plain_hash);
                }
                let manifest = BlobManifest {
                    root_hash: *root_hash.as_bytes(),
                    merkle_leaves: plain_merkle_leaves,
                    chunk_owners
                };
                *local_blob = LocalBlob::AwaitingPublishManifest {
                    manifest,
                    attempts: vec![],
                    failed: 0
                };
                info!(blob = %id, "All chunks are pushed, let's publish its manifest:");
                self.publish_manifest().await;
            }
        } else {
            let attempts = failed.entry(to).or_default();
            *attempts += 1;
            *inflight = None;
            if *attempts >= MAX_RETRIES {
                *chunk = LocalChunk::Failed;
                // todo: early fail; wait for all inflight pushes to finish
                self.archive_local_blob(BlobStatus::Failed).await;
            }
        }
    }

    async fn handle_transfer_outcome_for_remote_blob(
        &mut self,
        from: PeerId,
        hash: Hash,
        succeeded: bool
    ) {
        let Some(RemoteBlobContext {
            blob: remote_blob,
            ..
        }) = self.remote_blob.as_mut()
        else {
            debug!("No remote blob.");
            return
        };
        debug!(chunk = %hash.to_hex(), succeeded = %succeeded, from = %from,
            "A new outcome for the remote blob."
        );
        let RemoteBlob::Gathering { chunks, .. } = remote_blob else {
            debug!("Remote blob is not gathering.");
            return
        };
        let Some(chunk) = chunks.get_mut(&hash) else {
            debug!("Chunk not found.");
            return
        };
        let RemoteChunk::Pulling { inflight, failed, .. } = chunk else {
            debug!("Chunk not pulling.");
            return
        };
        let Some(InflightPull { from: ex_from, .. }) = inflight else {
            debug!("No active inflight pull for the chunk.");
            return
        };
        if *ex_from != from {
            debug!(expected = %ex_from, "Peers do not match.");
            return
        }
        if succeeded {
            *chunk = RemoteChunk::Pulled(from);
            if chunks.values().all(|c| matches!(c, RemoteChunk::Pulled(_))) {
                self.archive_remote_blob(BlobStatus::Finished).await;
            }
        } else {
            let attempts = failed.entry(from).or_default();
            *attempts += 1;
            *inflight = None;
            if *attempts >= MAX_RETRIES {
                *chunk = RemoteChunk::Failed;
                // todo: early fail; wait for all inflight pulls to finish
                self.archive_remote_blob(BlobStatus::Failed).await;
            }
        }
    }

    async fn handle_transfer_outcome(
        &mut self,
        from: PeerId,
        hash: Hash,
        direction: Direction,
        succeeded: bool
    ) {
        match direction {
            Direction::Pull => {
                self.handle_transfer_outcome_for_remote_blob(from, hash, succeeded).await;
                self.maintain_remote_blob().await;
            }
            Direction::Push => {
                self.handle_transfer_outcome_for_local_blob(from, hash, succeeded).await;
                self.maintain_local_blob().await;
            }
        }
    }
}

pub async fn run(
    config: Config,
    db_pool: PgPool,
    mut rx_admission: mpsc::Receiver<ToPortal>,
    mut rx_from_swarm: mpsc::Receiver<FromSwarm>,
    tx_swarm: mpsc::Sender<ToSwarm>,
    blob_transfer_control: Control,
    shutdown: CancellationToken
) -> Result<tokio::task::JoinHandle<()>> {
    //  setup blob transfer
    let (tx_transfer_outcome, mut rx_transfer_outcome) = mpsc::channel(256);
    let mut state = State::new(
        config,
        db_pool,
        tx_swarm,
        blob_transfer_control,
        tx_transfer_outcome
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
                        FromSwarm::StorageHint(peer) => {
                            // todo: tackle flooding attacks
                            state.add_storage_hint(peer);
                        }
                        FromSwarm::Request { .. } => {}
                        FromSwarm::Response { .. } => {}
                        FromSwarm::PublishManifestResult { blob_id, query_id, succeeded } => {
                            state.handle_publish_manifest_result(
                                blob_id, query_id, succeeded
                            ).await;
                        }
                        FromSwarm::ManifestIsReady { id, manifest } => {
                            state.handle_manifest(id, manifest).await;
                            state.maintain_remote_blob().await;
                        }
                    }
                    None => {
                        warn!("Swarm channel is closed.");
                        break
                    }
                },
                // messages
                r = rx_admission.recv() => match r {
                    Some(m) => match m {
                        // remote blob: gather chunks
                        ToPortal::GatherBlob(id) => {
                            state.add_remote_blob(id).await;
                        }
                        // local blob: chunk and distribute
                        ToPortal::DistributeBlob {
                            id, root_hash, merkle_leaves, admission_permit
                        } => {
                            // todo: request storage permits
                            state.add_local_blob(
                                id, root_hash, merkle_leaves, admission_permit
                            ).await;
                        }
                    }
                    None => {
                        warn!("Message channel is closed.");
                        break
                    }
                },
                // <blob transfer>
                // outcomes
                o = rx_transfer_outcome.recv() => match o {
                    Some(outcome) => match outcome {
                        TransferOutcome::Outgoing(
                            Outcome { peer, hash, direction, succeeded }
                        ) => {
                            state.handle_transfer_outcome(
                                peer, hash, direction, succeeded
                            ).await;
                        }
                        _ => ()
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



