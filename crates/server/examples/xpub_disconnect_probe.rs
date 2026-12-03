use std::error::Error;
use std::time::{Duration, Instant};

const ENDPOINT: &str = "tcp://*:5567";

const CLIENT_1_TOPIC: &str = "backpack-client-1|SOL_USDC ";
const CLIENT_2_TOPIC: &str = "backpack-client-2|SOL_USDC ";

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().collect();

    match args.get(1).map(String::as_str) {
        Some("server") => run_server(),

        Some("client") => {
            let topic = args.get(2).ok_or("Missing subscription topic")?;

            run_client(topic)
        }

        _ => {
            println!("Usage:");
            println!("  cargo run -p backpack-server --example xpub_disconnect_probe -- server");
            println!(
                "  cargo run -p backpack-server --example xpub_disconnect_probe -- client <topic>"
            );

            Ok(())
        }
    }
}

// --------------------------------------------------
// XPUB SERVER
// --------------------------------------------------

fn run_server() -> Result<(), Box<dyn Error>> {
    let context = zmq::Context::new();

    let xpub = context.socket(zmq::XPUB)?;

    xpub.set_linger(0)?;
    xpub.bind(ENDPOINT)?;

    println!("XPUB server listening on {ENDPOINT}");

    let topics = [CLIENT_1_TOPIC, CLIENT_2_TOPIC];

    let mut tick = 0u64;
    let mut next_publish = Instant::now();

    loop {
        // Monitor incoming subscription events.
        let mut items = [xpub.as_poll_item(zmq::POLLIN)];

        zmq::poll(&mut items, 100)?;

        if items[0].is_readable() {
            let event = xpub.recv_bytes(0)?;

            if event.is_empty() {
                continue;
            }

            let topic = String::from_utf8_lossy(&event[1..]);

            match event[0] {
                1 => {
                    println!("SUBSCRIBE received: {topic:?}");
                }

                0 => {
                    println!("UNSUBSCRIBE received: {topic:?}");
                }

                other => {
                    println!("Unknown XPUB event: {other}");
                }
            }
        }

        // Publish updates once per second.
        if Instant::now() >= next_publish {
            for topic in topics {
                let payload = format!("tick={tick}");

                xpub.send(topic.as_bytes(), zmq::SNDMORE)?;
                xpub.send(payload.as_bytes(), 0)?;
            }

            println!("Published tick {tick}");

            tick += 1;

            next_publish = Instant::now() + Duration::from_secs(1);
        }
    }
}

// --------------------------------------------------
// SUB CLIENT
// --------------------------------------------------

fn run_client(topic: &str) -> Result<(), Box<dyn Error>> {
    let context = zmq::Context::new();

    let subscriber = context.socket(zmq::SUB)?;

    subscriber.set_linger(0)?;

    // Subscribe only to this client's topic.
    subscriber.set_subscribe(topic.as_bytes())?;

    subscriber.connect("tcp://127.0.0.1:5567")?;

    println!("Connected to XPUB server.");
    println!("Subscribed to topic: {topic:?}");
    println!("Press Ctrl+C to disconnect.");

    loop {
        let frames = subscriber.recv_multipart(0)?;

        if frames.len() >= 2 {
            let received_topic = String::from_utf8_lossy(&frames[0]);

            let payload = String::from_utf8_lossy(&frames[1]);

            println!("{received_topic:?} -> {payload}");
        }
    }
}
