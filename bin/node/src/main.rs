use std::env;
use tracing::{info, warn};
use eyre::{eyre, Result, Context};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use common::shutdown::wait_for_shutdown_signal;
// use sqlx::postgres::PgPoolOptions;
use peyk::{
    blob_transfer::{
        self,
        PULL_PROTOCOL, PUSH_PROTOCOL,
    },
    protocol::CHUNK_SIZE,
    p2p::{go_public, P2PConfig},
};

async fn init(
    db_url: String,
    config: P2PConfig,
    shutdown: CancellationToken
) -> Result<()> {
    // db: todo
    // sqlx::migrate!("./migrations").run(pool).await?;
    // let db_pool = PgPoolOptions::new()
    //     .max_connections(50)
    //     .acquire_timeout(Duration::from_secs(3))
    //     .idle_timeout(Duration::from_secs(10))
    //     .connect(&db_url)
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
        warn!(error = %e, "Failed to load env file.");
    }
    info!("Loaded environment variables.");
    let p2p_config = P2PConfig {
        key_file: env::var("KEY_FILE").ok(),
        bootnode_peer_id: env::var("BOOTNODE_PEER_ID")
            .with_context(|| "`BOOTNODE_PEER_ID` environment variable is missing")?,
        bootnode_ip_addr: env::var("BOOTNODE_IP_ADDR")
            .with_context(|| "`BOOTNODE_IP_ADDR` environment variable is missing")?,
        bootnode_port: env::var("BOOTNODE_PORT")
            .with_context(|| "`BOOTNODE_PORT` environment variable is missing")?,
        external_ip_addr: env::var("EXTERNAL_IP_ADDR")
            .with_context(|| "`EXTERNAL_IP_ADDR` environment variable is missing")?,
        external_port: env::var("EXTERNAL_PORT")
            .with_context(|| "`EXTERNAL_PORT` environment variable is missing")?,
        zone: env::var("ZONE").unwrap_or("ME".to_string())
    };
    let db_url = env::var("DATABASE_URL")
        .with_context(|| "`DATABASE_URL` environment variable is missing")?;
    let token = CancellationToken::new();
    tokio::spawn(wait_for_shutdown_signal(token.clone()));
    init(db_url, p2p_config, token).await?;

    Ok(())
}