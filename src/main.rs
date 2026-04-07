use std::{fmt, str::FromStr};

use anyhow::Result;
use futures_lite::StreamExt;
use iroh::{Endpoint, EndpointAddr, SecretKey, endpoint::presets, protocol::Router};
use iroh_gossip::{
    Gossip, TopicId,
    api::{Event, GossipReceiver},
};
use serde::{Deserialize, Serialize};

#[tokio::main]
async fn main() -> Result<()> {
    let secret_key = SecretKey::generate(&mut rand::rng());

    println!("> Our secret Key {secret_key:#?}");
    println!(
        "> Our secret Key {}",
        secret_key.to_bytes().map(|b| format!("{b:02x}")).join("")
    );

    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .bind()
        .await?;

    println!("Endpoint: {:?}", endpoint.id());
    let gossip = Gossip::builder().spawn(endpoint.clone());

    let router = Router::builder(endpoint.clone())
        .accept(iroh_gossip::ALPN, gossip.clone())
        .spawn();

    let topic = TopicId::from_bytes(rand::random());
    let peer_ids = vec![];
    let (sender, receiver) = gossip.subscribe(topic, peer_ids).await?.split();
    tokio::spawn(subscribe_loop(receiver));
    let ticket = Ticket {
        topic,
        peers: vec![],
    };
    println!("> ticket to jin us: {ticket}");

    sender.broadcast("sup men".into()).await?;

    // shutdown
    router.shutdown().await?;

    Ok(())
}

async fn subscribe_loop(mut receiver: GossipReceiver) -> Result<()> {
    while let Some(event) = receiver.try_next().await? {
        if let Event::Received(message) = event {
            println!(
                "received a message: {:?}",
                std::str::from_utf8(&message.content)
            );
        }
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct Ticket {
    topic: TopicId,
    peers: Vec<EndpointAddr>,
}

impl Ticket {
    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(Into::into)
    }

    fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("serde_json::to_vec is infallible")
    }
}

impl fmt::Display for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = data_encoding::BASE32_NOPAD.encode(&self.to_bytes()[..]);
        text.make_ascii_lowercase();
        write!(f, "{}", text)
    }
}

impl FromStr for Ticket {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = data_encoding::BASE32_NOPAD.decode(s.to_ascii_uppercase().as_bytes())?;
        Self::from_bytes(&bytes)
    }
}
