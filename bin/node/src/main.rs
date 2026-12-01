use std::{env, fs};
use tracing::{info, warn};
use eyre::{eyre, Result, Context};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use common::shutdown::wait_for_shutdown_signal;
use libp2p::{
    swarm::Swarm,
    identity, gossipsub, PeerId
};
// use sqlx::postgres::PgPoolOptions;
use peyk::{
    blob_transfer::{
        self,
        PULL_PROTOCOL, PUSH_PROTOCOL,
    },
    protocol::CHUNK_SIZE,
};

#[derive(Debug, Clone)]
struct Config {
    pub key_file: Option<String>,
    pub bootnode_peer_id: String,
    pub bootnode_ip_addr: String,
    pub bootnode_port: String,
    pub external_ip_addr: String,
    pub external_port: String,
    pub zone: String,
    pub db_url: String
}

fn go_public(config: Config) -> Result<Swarm<peyk::p2p::GlobalBehaviour>> {
    // derive peer id
    let local_key = {
        if let Some(key_file) = config.key_file {
            let bytes = fs::read(key_file)?;
            identity::Keypair::from_protobuf_encoding(&bytes)?
        } else {
            // Create a random key for ourselves
            let new_key = identity::Keypair::generate_ed25519();
            let bytes = new_key.to_protobuf_encoding().unwrap();
            let _bw = fs::write("./key.secret", bytes);
            warn!("No keys were supplied, so one is generated for you and saved to `./key.secret` file.");
            new_key
        }
    };
    let mut swarm = peyk::p2p::setup_global_swarm(&local_key)?;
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
    let topic = gossipsub::IdentTopic::new(format!("gozara-{}-zone", config.zone));
    let _ = swarm
        .behaviour_mut()
        .gossipsub
        .subscribe(&topic);

    // init kademlia: get to know bootnode(s)
    swarm.behaviour_mut()
        .kademlia
        .add_address(
            &config.bootnode_peer_id.parse()?,
            format!(
                "/ip4/{}/tcp/20201",
                config.bootnode_ip_addr
            )
            .parse()?
        );
    // initiate bootstrapping
    match swarm.behaviour_mut().kademlia.bootstrap() {
        Ok(query_id) => {
            info!(
                "Bootstrap is initiated, query id: {:?}",
                query_id
            );
        },
        Err(e) => {
            info!(
                "Bootstrap failed: {:?}",
                e
            );
        }
    };
    // specify the external address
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
    Ok(swarm)
}

async fn init(
    config: Config,
    shutdown: CancellationToken
) -> Result<()> {
    // db: todo
    // sqlx::migrate!("./migrations").run(pool).await?;
    // let db_pool = PgPoolOptions::new()
    //     .max_connections(50)
    //     .acquire_timeout(Duration::from_secs(3))
    //     .idle_timeout(Duration::from_secs(10))
    //     .connect(&config.db_url)
    //     .await?;
    // networking
    let swarm = go_public(config)?;
    let mut blob_transfer_control = swarm.behaviour().blob_stream.new_control();
    let (tx_incoming_transfer, rx_incoming_transfer) = mpsc::channel(128);
    let (tx_transfer_outcome, rx_transfer_outcome) = mpsc::channel(256);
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
    let (tx_to_swarm, rx_to_swarm) = mpsc::channel::<peyk::ToSwarm>(16);
    let (tx_from_swarm, rx_from_swarm) = mpsc::channel::<peyk::FromSwarm>(256);

    let (mut swarm_jh, mut node_jh) = tokio::try_join!(
        peyk::process_swarm(swarm, rx_to_swarm, tx_from_swarm, shutdown.clone()),
        node::run(
            rx_incoming_transfer,
            rx_transfer_outcome,
            rx_from_swarm,
            tx_to_swarm,
            blob_transfer_control,
            shutdown.clone()
        ),
    )?;
    tokio::select! {
        r = &mut swarm_jh => {
            shutdown.cancel();
            match r {
                Ok(_) => {
                    info!("Swarm task exited.");
                    Ok(())
                },
                Err(e) => Err(eyre!("Swarm task panicked: {e:?}"))
            }
        },

        r = &mut node_jh => {
            shutdown.cancel();
            match r {
                Ok(_) => {
                    info!("Node task exited.");
                    Ok(())
                },
                Err(e) => Err(eyre!("Pipeline task panicked: {e:?}"))
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();
    if let Err(e) = dotenvy::dotenv() {
        eprintln!("not loading .env file: {e}");
    }
    info!("Loaded environment variables.");
    let cfg = Config {
        key_file: env::var("KEY_FILE").ok(),
        bootnode_peer_id: env::var("BOOTNODE_PEER_ID")
            .with_context(|| "`BOOTNODE_PEER_ID` is missing")?,
        bootnode_ip_addr: env::var("BOOTNODE_IP_ADDR")
            .with_context(|| "`BOOTNODE_IP_ADDR` is missing")?,
        bootnode_port: env::var("BOOTNODE_PORT")
            .with_context(|| "`BOOTNODE_PORT` is missing")?,
        external_ip_addr: env::var("EXTERNAL_IP_ADDR")
            .with_context(|| "`EXTERNAL_IP_ADDR` is missing")?,
        external_port: env::var("EXTERNAL_PORT")
            .with_context(|| "`EXTERNAL_PORT` is missing")?,
        zone: env::var("ZONE").unwrap_or("ME".to_string()),
        db_url: env::var("DATABASE_URL")
            .with_context(|| "`DATABASE_URL` is missing")?,
    };
    let token = CancellationToken::new();
    tokio::spawn(wait_for_shutdown_signal(token.clone()));
    init(cfg, token).await?;

    Ok(())
}