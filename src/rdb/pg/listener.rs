use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::{broadcast, Notify};
use tokio_postgres::{AsyncMessage, Config};
use tokio_postgres_rustls::MakeRustlsConnect;
use tokio_util::sync::CancellationToken;

use super::PgRdb;
use crate::rdb::{Cancellations, Result};

macro_rules! pending_channel {
    () => {
        "pyasynq_pending"
    };
}

macro_rules! cancel_channel {
    () => {
        "pyasynq_cancel"
    };
}

const PENDING_CHANNEL: &str = pending_channel!();
const CANCEL_CHANNEL: &str = cancel_channel!();
const LISTEN_SQL: &str = concat!(
    "LISTEN ",
    pending_channel!(),
    "; LISTEN ",
    cancel_channel!()
);

/// Fan-out of the notifications received on the LISTEN connection.
pub(super) struct Listener {
    pending: Arc<Notify>,
    cancels: broadcast::Sender<String>,
}

impl PgRdb {
    pub async fn publish_cancelation(&self, id: &str) -> Result<()> {
        self.execute_cached("SELECT pg_notify($1, $2)", &[&CANCEL_CHANNEL, &id])
            .await?;
        Ok(())
    }

    async fn listener(&self) -> &Listener {
        self.listener
            .get_or_init(|| async {
                let pending = Arc::new(Notify::new());
                let (cancels, _) = broadcast::channel(256);
                tokio::spawn(listen(
                    self.config.clone(),
                    self.tls.clone(),
                    pending.clone(),
                    cancels.clone(),
                    self.stop.clone(),
                ));
                Listener { pending, cancels }
            })
            .await
    }

    pub async fn pending_notifier(&self) -> Arc<Notify> {
        self.listener().await.pending.clone()
    }

    pub async fn subscribe_cancellations(&self) -> Result<Cancellations> {
        Ok(Cancellations::Channel(
            self.listener().await.cancels.subscribe(),
        ))
    }
}

/// Holds one connection in LISTEN, reconnecting until `stop`. After every
/// (re)connect it signals `pending`, since notifications sent while
/// disconnected are lost.
async fn listen(
    config: Config,
    tls: MakeRustlsConnect,
    pending: Arc<Notify>,
    cancels: broadcast::Sender<String>,
    stop: CancellationToken,
) {
    loop {
        let session = async {
            let (client, mut conn) = config.connect(tls.clone()).await?;
            let driver_pending = pending.clone();
            let driver_cancels = cancels.clone();
            let mut driver = AbortOnDrop(tokio::spawn(async move {
                let mut messages = futures_util::stream::poll_fn(move |cx| conn.poll_message(cx));
                while let Some(m) = messages.next().await {
                    match m {
                        Ok(AsyncMessage::Notification(n)) => match n.channel() {
                            CANCEL_CHANNEL => {
                                let _ = driver_cancels.send(n.payload().to_string());
                            }
                            PENDING_CHANNEL => {
                                driver_pending.notify_waiters();
                                driver_pending.notify_one();
                            }
                            _ => {}
                        },
                        Ok(_) => {}
                        Err(e) => {
                            log::warn!("postgres LISTEN connection failed: {e}");
                            return;
                        }
                    }
                }
            }));
            client.batch_execute(LISTEN_SQL).await?;
            pending.notify_waiters();
            pending.notify_one();
            let _ = (&mut driver.0).await;
            // Keep `client` alive while the connection driver runs; dropping it
            // closes the connection.
            drop(client);
            Ok::<_, tokio_postgres::Error>(())
        };
        tokio::select! {
            _ = stop.cancelled() => return,
            r = session => if let Err(e) = r {
                log::warn!("postgres LISTEN failed: {e}");
            },
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
