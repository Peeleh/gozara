pub mod protocol;
pub mod blob_transfer;

use std::{
    fs,
    time::Duration,
};
use eyre::Result;
use tracing::{info, warn, debug};
use futures::stream::StreamExt;
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, interval},
    task::JoinHandle
};
use tokio_util::sync::CancellationToken;
use tokio_stream::wrappers::IntervalStream;
use libp2p::{
    core::{
        muxing::StreamMuxerBox,
        transport::Boxed
    },
    tcp,
    yamux,
    noise,
    Transport,
    gossipsub,
    identity,
    identify,
    request_response,
    request_response::OutboundRequestId,
    kad, kad::store::MemoryStore,
    swarm::{
        Swarm,
        SwarmEvent,
        NetworkBehaviour,
        StreamProtocol,
    },
    SwarmBuilder,
    multiaddr::Protocol,
    PeerId,
};
use libp2p_stream::Control;
use libp2p_quic as quic;

#[derive(Debug, Clone)]
pub struct P2PConfig {
    pub seed: String,
    pub key_file: Option<String>,
    pub bootnode_peer_id: String,
    pub bootnode_ip_addr: String,
    pub external_ip_addr: String,
    pub external_port: String,
    pub topic: String,
}

// prepare gossipsub behaviour
fn prepare_gossipsub_behaviour(
    keypair: &identity::Keypair,
)-> Result<gossipsub::Behaviour> {
    let gossipsub_config = gossipsub::ConfigBuilder::default()
        .heartbeat_interval(Duration::from_secs(10)) // aid debugging by not cluttering log space
        .validation_mode(gossipsub::ValidationMode::Strict) // enforce message signing
        .build()?;
    Ok(
        gossipsub::Behaviour::new(
            gossipsub::MessageAuthenticity::Signed(keypair.clone()),
            gossipsub_config
        )
        .map_err(eyre::Error::msg)?
    )
}

// prepare request-response behaviour
fn prepare_request_response_behaviour()
-> request_response::cbor::Behaviour<protocol::Request, protocol::Response>
{
    request_response::cbor::Behaviour::<protocol::Request, protocol::Response>::new(
        [(
            StreamProtocol::new("/gozara/req-resp/1.0.0/"),
            request_response::ProtocolSupport::Full,
        )],
        request_response::Config::default(),
    )
}

// prepare identify behaviour
pub fn prepare_identify_behaviour(
    public_key: &identity::PublicKey
)-> identify::Behaviour {
    identify::Behaviour::new(
        identify::Config::new(
            String::from("/gozara/identify/1.0.0/"),
            public_key.clone()
        )
    )
}

fn _prepare_quic_transport(
    keypair: &identity::Keypair
) -> Result<Boxed<(PeerId, StreamMuxerBox)>> {
    Ok(
        quic::tokio::Transport::new(quic::Config::new(keypair))
            .map(|(peer_id, muxer), _| (peer_id, StreamMuxerBox::new(muxer)))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
            .boxed()
    )
}

// main network behaviour
#[derive(NetworkBehaviour)]
pub struct GlobalBehaviour {
    pub identify: identify::Behaviour,
    pub kademlia: kad::Behaviour<kad::store::MemoryStore>,
    pub gossipsub: gossipsub::Behaviour,
    pub req_resp: request_response::cbor::Behaviour<protocol::Request, protocol::Response>,
    pub blob_stream: libp2p_stream::Behaviour,
}

pub fn prepare_kademlia_behaviour(
    public_key: &identity::PublicKey,
) -> kad::Behaviour<MemoryStore> {
    let mut cfg = kad::Config::new(
        StreamProtocol::new("/gozara/kad/1.0.0/")
    );
    cfg.set_query_timeout(Duration::from_secs(5 * 60));
    let local_peer_id = PeerId::from(public_key.clone());
    let store = MemoryStore::new(local_peer_id);
    kad::Behaviour::with_config(local_peer_id, store, cfg)
}

// setup a global swarm instance
pub fn setup_global_swarm(
    keypair: &identity::Keypair,
)-> Result<Swarm<GlobalBehaviour>> {
    let local_keypair = keypair.clone();
    let swarm = SwarmBuilder::with_existing_identity(local_keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default
        )?
        .with_quic()
        .with_dns()?
        .with_behaviour(|key| {
            let public_key = key.public();
            Ok(GlobalBehaviour {
                identify: prepare_identify_behaviour(&public_key),
                kademlia: prepare_kademlia_behaviour(&public_key),
                gossipsub: prepare_gossipsub_behaviour(&key)?,
                req_resp: prepare_request_response_behaviour(),
                blob_stream: libp2p_stream::Behaviour::new()
            })
        })?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    Ok(swarm)
}

pub fn go_public(
    config: P2PConfig
) -> Result<Swarm<GlobalBehaviour>> {
    // derive peer id
    let local_key = {
        if let Some(key_file) = config.key_file {
            let bytes = fs::read(&key_file)?;
            identity::Keypair::from_protobuf_encoding(&bytes)?
        } else {
            let mut secret = [0u8; 32];
            secret[0] = config.seed.parse().expect("seed parsing failed");
            let new_key = identity::Keypair::ed25519_from_bytes(secret)
                .expect("Failed to extract a key from the seed bytes");
            let bytes = new_key.to_protobuf_encoding().unwrap();
            let key_file = "./key.secret";
            let _bw = fs::write(key_file, bytes);
            info!(key_file = %key_file,
                "No keys were supplied, so one is generated for you and saved to disk."
            );
            new_key
        }
    };
    let mut swarm = setup_global_swarm(&local_key)?;
    // listen on all interfaces
    // ipv4
    swarm.listen_on(
        "/ip4/0.0.0.0/udp/20201/quic-v1".parse()?
    )?;
    swarm.listen_on(
        "/ip4/0.0.0.0/tcp/20201".parse()?
    )?;
    // ipv6
    // swarm.listen_on(
    //     "/ip6/::/udp/20201/quic-v1".parse()?
    // )?;
    // swarm.listen_on(
    //     "/ip6/::/tcp/20201".parse()?
    // )?;
    // gossip
    // topic example: "gozara-me-zone" for the middle east zone
    let topic = gossipsub::IdentTopic::new(config.topic);
    let _ = swarm
        .behaviour_mut()
        .gossipsub
        .subscribe(&topic);

    let result = swarm
        .behaviour_mut()
        .kademlia
        .add_address(
            &config.bootnode_peer_id.parse()?,
            format!(
                "/ip4/{}/tcp/20201",
                config.bootnode_ip_addr
            )
            .parse()?
        );
    info!(?result, "Bootnode address was added to the routing table.");
    info!("External address `{}:{}`", config.external_ip_addr, config.external_port);
    swarm.add_external_address(
        format!(
            "/ip4/{}/tcp/{}",
            config.external_ip_addr,
            config.external_port
        )
        .parse()?
    );
    swarm.add_external_address(
        format!(
            "/ip4/{}/udp/{}/quic-v1",
            config.external_ip_addr,
            config.external_port
        )
        .parse()?
    );
    match swarm.behaviour_mut().kademlia.bootstrap() {
        Ok(query_id) => info!(query_id = %query_id, "Bootstrap is initiated."),
        Err(e) => warn!(error = %e, "Bootstrap failed")
    };
    Ok(swarm)
}

const BLOB_MANIFEST_NAMESPACE: &[u8] = b"/gozara/manifest/blob/1.0.0/";

pub enum ToSwarm {
    WouldStore,
    PublishManifest {
        blob_id: String,
        manifest: protocol::BlobManifest,
        expires_at: Instant,
        tx_reply: oneshot::Sender<kad::QueryId>
    },
    LookupManifest {
        blobs: Vec<String>
    }
}

// consumers handle inbound messages
pub enum FromSwarm {
    StorageHint(PeerId),
    Request {
        peer: PeerId,
        request_id: request_response::InboundRequestId,
        request: protocol::Request,
        channel: request_response::ResponseChannel<protocol::Response>
    },
    Response {
        peer: PeerId,
        request_id: OutboundRequestId,
        response: protocol::Response
    },
    PublishManifestResult {
        blob_id: String,
        query_id: kad::QueryId,
        succeeded: bool,
    },
    ManifestIsReady {
        id: String,
        manifest: protocol::BlobManifest
    }
}

pub async fn process_swarm(
    topic: String,
    mut swarm: Swarm<GlobalBehaviour>,
    mut rx: mpsc::Receiver<ToSwarm>,
    tx_handler: mpsc::Sender<FromSwarm>,
    shutdown: CancellationToken,
) -> Result<JoinHandle<()>> {
    let jh = tokio::spawn(async move {
        let storage_hint_topic = gossipsub::IdentTopic::new(topic);
        let gossip_msg = bincode::serialize(&0u8).unwrap();
        // to update kademlia tables
        let mut timer_peer_discovery = IntervalStream::new(
            interval(Duration::from_secs(60))
        ).fuse();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Received shutdown request.");
                    break
                },
                // try to discover new peers
                _i = timer_peer_discovery.select_next_some() => {
                    let random_peer_id = PeerId::random();
                    debug!("Searching for the closest peers to `{random_peer_id}`");
                    swarm
                        .behaviour_mut()
                        .kademlia
                        .get_closest_peers(random_peer_id);
                },
                // ToSwarm messages
                r = rx.recv() =>  match r {
                    Some(m) => match m {
                        ToSwarm::WouldStore => {
                            if let Err(e) = swarm
                                .behaviour_mut()
                                .gossipsub
                                .publish(storage_hint_topic.clone(), gossip_msg.clone())
                            {
                                let mesh_peers: Vec<_> = swarm
                                    .behaviour()
                                    .gossipsub
                                    .all_mesh_peers()
                                    .collect();
                                warn!(error = %e, ?mesh_peers, "Failed to gossip `WouldStore`.");
                            }
                        }
                        ToSwarm::PublishManifest { blob_id, manifest, expires_at, tx_reply } => {
                            let value = match bincode::serialize(&manifest) {
                                Ok(v) => v,
                                Err(e) => {
                                    warn!(blob = %blob_id, error = %e,
                                        "Failed to serialize the given manifest."
                                    );
                                    continue
                                }
                            };
                            let key = kad::RecordKey::new(
                                &[BLOB_MANIFEST_NAMESPACE,
                                blob_id.as_bytes()].concat()
                            );
                            let record = kad::Record {
                                key: key,
                                value: value,
                                publisher: Some(*swarm.local_peer_id()),
                                expires: Some(expires_at.into())
                            };
                            let query_id = match swarm
                                .behaviour_mut()
                                .kademlia
                                .put_record(record, kad::Quorum::One)
                            {
                                Ok(qid) => qid,
                                Err(e) => {
                                    warn!(blob = %blob_id, error = %e,
                                        "Failed to put the manifest record on DHT."
                                    );
                                    continue
                                }
                            };
                            debug!(blob = %blob_id, query = %query_id,
                                "Publish manifest is initiated."
                            );
                            let _ = tx_reply.send(query_id);
                        }
                        ToSwarm::LookupManifest { blobs } => {
                            for blob_id in blobs.into_iter() {
                                let key = kad::RecordKey::new(
                                    &[BLOB_MANIFEST_NAMESPACE,
                                    blob_id.as_bytes()].concat()
                                );
                                let query_id = swarm
                                    .behaviour_mut()
                                    .kademlia
                                    .get_record(key);
                                debug!(blob = %blob_id, query = %query_id,
                                    "Initiating manifest lookup."
                                );
                            }
                        }
                    }
                    None => {
                        warn!("Swarm channel is closed.");
                        break
                    }
                },

                // libp2p events
                event = swarm.select_next_some() => match event {
                    SwarmEvent::NewListenAddr { address, .. } => {
                        debug!("Local node is listening on {address}");
                    }
                    SwarmEvent::ConnectionEstablished {
                        peer_id,
                        endpoint,
                        ..
                    } => {
                        debug!(to = %peer_id, endpoint = ?endpoint, "A connection has been established.");
                    }
                    // <identify>
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::Identify(identify::Event::Received {
                        peer_id,
                        info,
                        ..
                    })) => {
                        debug!("Received identify from `{peer_id}`: {info:#?}");
                    }
                    SwarmEvent::ExternalAddrConfirmed { address } => {
                        debug!(%address, "A new external address is confirmed.")
                    }
                    SwarmEvent::ExternalAddrExpired { address } => {
                        debug!(%address, "The external address is expired.")
                    }
                    SwarmEvent::NewExternalAddrOfPeer { peer_id, address } => {
                        let is_public = address.iter()
                            .filter_map(|c|
                                if let Protocol::Ip4(ip4_addr) = c {
                                    Some(ip4_addr)
                                } else {
                                    None
                                }
                            )
                            .all(|a| !a.is_private() && !a.is_loopback());
                        if is_public {
                            info!(%address, %peer_id,
                                "Public address of the peer was added to the DHT"
                            );
                            swarm
                                .behaviour_mut()
                                .kademlia
                                .add_address(&peer_id, address);
                        }
                    },
                    // <gossipsub>
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::Gossipsub(gossipsub::Event::Message {
                        message,
                        ..
                    })) => {
                        let Some(peer) = message.source else { continue };
                        match bincode::deserialize::<u8>(&message.data) {
                            Ok(_) => {
                                if let Err(e) = tx_handler.try_send(FromSwarm::StorageHint(peer)) {
                                    warn!(error = %e, "Failed to send relay WouldStore message.");
                                }
                            }
                            Err(e) => {
                                warn!(error = %e, "Gossip message decode failed.");
                            }
                        }
                    }
                    // <kademlia>
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed {
                        result: kad::QueryResult::GetClosestPeers(Ok(ok)),
                        ..
                    })) => {
                        debug!("Query for the closest peers lookup is finished: {:?}", ok.peers);
                    }
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed {
                        result: kad::QueryResult::GetClosestPeers(Err(kad::GetClosestPeersError::Timeout { .. })),
                        ..
                    })) => {
                        debug!("Query for the closest peers timed out.");
                    }
                    // put record
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed {
                        id: query_id,
                        result: kad::QueryResult::PutRecord(result),
                        stats,
                        ..
                    })) => {
                        let (key, succeeded) = match result {
                            Ok(kad::PutRecordOk { key }) => (key, true),
                            Err(e) => (e.key().clone(), false)
                        };
                        let Some(id) = key
                            .as_ref()
                            .strip_prefix(BLOB_MANIFEST_NAMESPACE)
                            .and_then(|b| str::from_utf8(b).ok())
                        else {
                            continue
                        };
                        debug!(key = ?key, query = %query_id, stats = ?stats,
                            succeeded = %succeeded, "Received PutRecord result."
                        );

                        if let Err(e) = tx_handler.try_send(FromSwarm::PublishManifestResult {
                            blob_id: id.to_owned(), query_id, succeeded
                        }) {
                            debug!(blob = %id, error = %e,
                                "Failed to notify the publish manifest result."
                            );
                        }
                    }
                    // get record
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed {
                        id: query_id,
                        result: kad::QueryResult::GetRecord(
                            Ok(kad::GetRecordOk::FoundRecord(peer_record))
                        ),
                        ..
                    })) => {
                        let Some(tmp) = peer_record
                            .record
                            .key
                            .as_ref()
                            .strip_prefix(BLOB_MANIFEST_NAMESPACE)
                        else {
                            continue
                        };
                        let Ok(id) = String::from_utf8(tmp.to_owned()) else {
                            continue
                        };
                        debug!(blob = %id, query = %query_id, "GetRecord succeeded.");
                        let manifest: protocol::BlobManifest = match bincode::deserialize(&peer_record.record.value) {
                            Ok(m) => m,
                            Err(e) => {
                                debug!(error = %e, "Manifest decode failed.");
                                continue
                            }
                        };
                        // do not notify failures and let them timeout
                        if let Err(e) = tx_handler.try_send(
                            FromSwarm::ManifestIsReady { id: id.clone(), manifest }
                        ) {
                            debug!(blob = %id, error = %e,
                                "Failed to notify about a ready manifest."
                            );
                        }
                    }
                    // request-response: <protocol>
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::ReqResp(request_response::Event::Message {
                        peer,
                        message: request_response::Message::Request { request, channel, request_id },
                        ..
                    })) => {
                        if let Err(e) = tx_handler.try_send(
                            FromSwarm::Request { peer, request_id, request, channel }
                        ) {
                            debug!(request = %request_id, error = %e,
                                "Failed to notify about a new request."
                            );
                        }
                    }
                    SwarmEvent::Behaviour(GlobalBehaviourEvent::ReqResp(request_response::Event::Message {
                        peer,
                        message: request_response::Message::Response { response, request_id },
                        ..
                    })) => {
                        if let Err(e) = tx_handler.try_send(
                            FromSwarm::Response { peer, request_id, response }
                        ) {
                            debug!(request = %request_id, error = %e,
                                "Failed to notify about a new response."
                            );
                        }
                    },
                    _ => {
                        debug!("{:#?}", event);
                    }
                },
            }
        }
    });
    Ok(jh)
}
