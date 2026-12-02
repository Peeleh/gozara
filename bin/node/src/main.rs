use std::env;
use tracing::{info, warn};
use eyre::{eyre, Result, Context};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use common::shutdown::wait_for_shutdown_signal;
use peyk::p2p::{go_public, P2PConfig};
use node::Config;

async fn init(
    config: Config,
    p2p_config: P2PConfig,
    shutdown: CancellationToken
) -> Result<()> {
    // networking
    let swarm = go_public(p2p_config)?;
    let control = swarm.behaviour().blob_stream.new_control();
    let (tx_to_swarm, rx_to_swarm) = mpsc::channel::<peyk::ToSwarm>(16);
    let (tx_from_swarm, rx_from_swarm) = mpsc::channel::<peyk::FromSwarm>(256);
    let (mut swarm_jh, mut node_jh) = tokio::try_join!(
        peyk::process_swarm(swarm, rx_to_swarm, tx_from_swarm, shutdown.clone()),
        node::run(
            config,
            control,
            rx_from_swarm,
            tx_to_swarm,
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
    // p2p config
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
    // node config
    let config = Config {
        db_url: env::var("DATABASE_URL")
            .with_context(|| "`DATABASE_URL` environment variable is missing")?,
        storage_capacity: env::var("STORAGE_CAPACITY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10),
        storage_path: env::var("STORAGE_PATH")
            .unwrap_or_else(|_| String::from("~/.gozara/chunks")),
        download_allowance: env::var("DOWNLOAD_ALLOWANCE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(32),
        upload_allowance: env::var("UPLOAD_ALLOWANCE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20),
    };
    let token = CancellationToken::new();
    tokio::spawn(wait_for_shutdown_signal(token.clone()));
    init(config, p2p_config, token).await?;

    Ok(())
}
