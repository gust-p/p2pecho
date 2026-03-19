use futures::TryStreamExt;
use kameo::prelude::*;
use kameo_actors::message_bus::MessageBus;
use serde::{Deserialize, Serialize};
use std::env;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Event {
    source: String,
    payload: String,
}

#[derive(Actor)]
struct Echo {
    node_id: String,
}

impl Message<Event> for Echo {
    type Reply = ();

    async fn handle(&mut self, msg: Event, _ctx: &mut Context<Self, Self::Reply>) -> Self::Reply {
        println!(
            "[{}] Received from {}: {}",
            self.node_id, msg.source, msg.payload
        );
    }
}

#[derive(Actor, RemoteActor)]
struct Relay {
    node_id: String,
}

#[remote_message]
impl Message<Event> for Relay {
    type Reply = ();

    async fn handle(&mut self, msg: Event, _ctx: &mut Context<Self, Self::Reply>) -> Self::Reply {
        if msg.source != self.node_id {
            println!(
                "[{}] Relay received from {} with msg: {}",
                self.node_id, msg.source, msg.payload
            );
        }
    }
}

struct Broadcast(Event);

impl Message<Broadcast> for Relay {
    type Reply = ();

    async fn handle(
        &mut self,
        Broadcast(event): Broadcast,
        _ctx: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let mut relays = RemoteActorRef::<Relay>::lookup_all("relay");
        while let Some(relay) = relays.try_next().await.unwrap() {
            let is_self = relay
                .id()
                .peer_id()
                .is_some_and(|x| x.to_string() == self.node_id);
            if is_self {
                println!("Skipping {}", relay.id().peer_id().unwrap());
                continue;
            }
            match relay.ask(&event).await {
                Ok(_) => println!("[{}] Event sent successfully!", self.node_id),
                Err(_) => eprintln!("[{}] Error during sending event", self.node_id),
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let bus = MessageBus::new(kameo_actors::DeliveryStrategy::BestEffort);
    let bus_ref = MessageBus::spawn(bus);

    let args: Vec<String> = env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("echo");

    let peer_id = kameo::remote::bootstrap().map_err(|e| e.to_string())?;

    let relay = Relay::spawn(Relay {
        node_id: peer_id.clone().to_string(),
    });
    relay.register("relay").await?;

    match mode {
        "pub" => {
            tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;

            use tokio::io::AsyncBufReadExt;
            let mut reader = tokio::io::BufReader::new(tokio::io::stdin());
            let mut line = String::new();

            loop {
                line.clear();
                if reader.read_line(&mut line).await? == 0 {
                    break;
                }

                let event = Event {
                    source: peer_id.clone().to_string(),
                    payload: line.trim().to_string(),
                };

                relay.tell(Broadcast(event.clone())).await?;
            }
        }
        "echo" => {
            let _echo = Echo::spawn(Echo {
                node_id: peer_id.clone().to_string(),
            });

            tokio::signal::ctrl_c().await?;
        }
        _ => eprintln!("Usage: {} [pub|echo] [node_id]", args[0]),
    }

    Ok(())
}
