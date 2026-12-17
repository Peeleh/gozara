
#![doc = include_str!("../README.md")]

use std::env;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use eyre::Result;
use tokio::{
    time::{Duration, interval},
};
use futures::stream::StreamExt;
use libp2p::{
    identity,
    identify, 
    kad,
    PeerId,
    swarm::{
        SwarmEvent
    },
    multiaddr::Protocol,
};

use clap::Parser;
use bootnode::{BootNodeBehaviourEvent, setup_swarm_for_bootnode};

// CLI
#[derive(Parser, Debug)]
#[command(name = "Bootnode CLI for Gozara: p2p ephemeral blob storage network")]
#[command(author = "Gozara team")]
#[command(version = "0.1")]
#[command(about = "Yet another p2p ephemeral blob storage network", long_about = None)]
struct Cli {
    #[arg(short, long)]
    key_file: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
    let seed = env::var("SEED").unwrap_or("1".to_string());

    let cli = Cli::parse();

    // key 
    let local_key = {
        if let Some(key_file) = cli.key_file {
            let bytes = std::fs::read(key_file).unwrap();
            identity::Keypair::from_protobuf_encoding(&bytes)
            .expect("Failed to create a key from file bytes")
        } else {
            let mut secret = [0u8; 32];
            secret[0] = seed.parse().expect("seed parsing failed");
            let new_key = identity::Keypair::ed25519_from_bytes(secret)
                .expect("Failed to extract a key from the seed bytes");
            let bytes = new_key.to_protobuf_encoding().unwrap();
            let _ = std::fs::write("./key.secret", bytes);
            info!("No keys were supplied, so one is generated for you and saved to `./key.secret` file.");
            new_key
        }
    };   
    info!("my peer id: `{:?}`", PeerId::from_public_key(&local_key.public()));

    let mut swarm = setup_swarm_for_bootnode(&local_key)?;
    swarm.listen_on("/ip4/0.0.0.0/tcp/20201".parse()?)?;
    swarm.listen_on("/ip4/0.0.0.0/udp/20201/quic-v1".parse()?)?;
    swarm
        .behaviour_mut()
        .kademlia
        .set_mode(Some(kad::Mode::Server));

    let mut timer_peer_discovery = interval(Duration::from_secs(30));
    
    loop {
        tokio::select! {
            // try to discover new peers
            _i = timer_peer_discovery.tick() => {
                let random_peer_id = PeerId::random();
                info!("Searching for the closest peers to `{random_peer_id}`");
                swarm.behaviour_mut()
                    .kademlia
                    .get_closest_peers(random_peer_id);
                for bucket in swarm.behaviour_mut().kademlia.kbuckets() {
                    for entry in bucket.iter() {
                        let peer = entry.node.key.preimage();
                        info!("known peer: {}", peer);
                    }
                }
            },

            event = swarm.select_next_some() => match event {
                SwarmEvent::NewListenAddr { address, .. } => {
                    info!("Local node is listening on {address}");
                },

                SwarmEvent::ConnectionEstablished {
                    peer_id,
                    endpoint,
                    ..
                } => {
                    info!(
                        "A connection has been established to {} via {:?}",
                        peer_id,
                        endpoint
                    );
                },

                SwarmEvent::Behaviour(BootNodeBehaviourEvent::Identify(identify::Event::Received {
                    peer_id,
                    info,
                    ..
                })) => {
                    info!(
                        "Received identify from {}: {:#?}",
                        peer_id,
                        info
                    );                                                               
                },

                SwarmEvent::NewExternalAddrOfPeer {
                    peer_id,
                    address
                } => {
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
                        info!(
                            "added public address of the peer to the DHT: {}",
                            address
                        );
                        let result = swarm
                            .behaviour_mut()
                            .kademlia
                            .add_address(&peer_id, address);
                        info!(%peer_id, ?result, "Peer's address was added to the routing table.");
                    } else {
                        warn!(%peer_id, ?address, "Private address.");
                    }
                },

                SwarmEvent::Behaviour(BootNodeBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed {
                    result: kad::QueryResult::GetClosestPeers(Ok(ok)),
                    ..
                })) => {
                    info!("Query finished with closest peers: {:#?}", ok.peers);
                },

                SwarmEvent::Behaviour(BootNodeBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed {
                    result:
                        kad::QueryResult::GetClosestPeers(Err(kad::GetClosestPeersError::Timeout {
                            ..
                        })),
                    ..
                })) => {
                    warn!("Query for closest peers timed out");
                },
                
                _ => {
                    info!("{:#?}", event);
                },
            }
        }
    }
}
