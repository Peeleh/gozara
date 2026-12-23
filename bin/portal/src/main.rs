use std::{
    env,
    time::Duration,
};
use tracing::info;
use tracing_subscriber::EnvFilter;
use eyre::{eyre, Result, Context};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use common::shutdown::wait_for_shutdown_signal;
use sqlx::postgres::PgPoolOptions;
use peyk::{go_public, P2PConfig};
use portal::{
    admission::ToPortal,
    bridge,
    Config
};

pub async fn init(
    config: Config,
    p2p_config: P2PConfig,
    shutdown: CancellationToken
) -> Result<()> {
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
    // networking
    let gossip_topic = p2p_config.topic.clone();
    let swarm = go_public(p2p_config)?;
    let blob_transfer_control = swarm.behaviour().blob_stream.new_control();
    let (tx_to_swarm, rx_to_swarm) = mpsc::channel::<peyk::ToSwarm>(16);
    let (tx_from_swarm, rx_from_swarm) = mpsc::channel::<peyk::FromSwarm>(256);
    let (tx_admission, rx_admission) = mpsc::channel::<ToPortal>(16);

    let storage_path_str = config.storage_path.clone();
    let bridge_addr = config.bridge_addr.clone();
    let (mut swarm_jh, mut portal_jh, mut bridge_jh) = tokio::try_join!(
        peyk::maintain_swarm(gossip_topic, swarm, rx_to_swarm, tx_from_swarm, shutdown.clone()),
        portal::run(
            config,
            db_pool.clone(),
            rx_admission,
            rx_from_swarm,
            tx_to_swarm,
            blob_transfer_control,
            shutdown.clone()
        ),
        bridge::run(bridge_addr, storage_path_str, db_pool, tx_admission, shutdown.clone())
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

        r = &mut portal_jh => {
            shutdown.cancel();
            match r {
                Ok(_) => {
                    info!("Portal task exited.");
                    Ok(())
                },
                Err(e) => Err(eyre!("Portal task panicked: {e:?}"))
            }
        },

        r = &mut bridge_jh => {
            shutdown.cancel();
            match r {
                Ok(_) => {
                    info!("Bridge task exited.");
                    Ok(())
                },
                Err(e) => Err(eyre!("Bridge task panicked: {e:?}"))
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
    // p2p config
    let p2p_config = P2PConfig {
        seed: env::var("SEED").unwrap_or("portal".to_string()),
        key_file: env::var("KEY_FILE").ok(),
        bootnode_peer_id: env::var("BOOTNODE_PEER_ID")
            .with_context(|| "`BOOTNODE_PEER_ID` environment variable is missing")?,
        bootnode_ip_addr: env::var("BOOTNODE_IP_ADDR")
            .with_context(|| "`BOOTNODE_IP_ADDR` environment variable is missing")?,
        external_ip_addr: env::var("EXTERNAL_IP_ADDR")
            .context("`EXTERNAL_IP_ADDR` environment variable is missing")?,
        external_port: env::var("EXTERNAL_PORT")
            .context("`EXTERNAL_PORT` environment variable is missing")?,
        topic: "topic:gozara/storage-hint".to_string(),
    };
    // portal config
    let config = Config {
        db_url: env::var("DATABASE_URL")
            .with_context(|| "`DATABASE_URL` environment variable is missing")?,
        bridge_addr: env::var("PORTAL_BRIDGE_ADDRESS")
            .unwrap_or_else(|_| "127.0.0.1:20280".to_string()),
        storage_capacity: env::var("PORTAL_STORAGE_CAPACITY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10),
        storage_path: env::var("PORTAL_STORAGE_PATH")
            .unwrap_or_else(|_| String::from("~/.gozara/blobs")),
        download_allowance: env::var("PORTAL_DOWNLOAD_ALLOWANCE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(32),
        upload_allowance: env::var("PORTAL_UPLOAD_ALLOWANCE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20),
    };
    let token = CancellationToken::new();
    tokio::spawn(wait_for_shutdown_signal(token.clone()));
    init(config, p2p_config, token).await?;

    Ok(())
}
