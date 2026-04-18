use byteorder::{LittleEndian, WriteBytesExt};
use rand::thread_rng;
use ring::digest::{self, digest};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, mpsc::channel},
    thread,
};

fn main() {
    let mut net = Network::new(10);

    net.run();

    loop {
        let tx = Transaction::random();
        println!("Sending new transaction into the network {}", &tx.hash());
    }
}

#[derive(Eq, PartialEq, Clone, Hash)]
struct Hash(Vec<u8>);

impl Hash {
    fn to_hex(&self) -> String {
        hex::encode(&self.0)
    }
}

impl fmt::Display for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_hex())
    }
}

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.to_string())
    }
}

#[derive(Debug)]
enum Message {
    Query(QueryMessage),
    QueryResponse((u64, QueryResponse)),
    Transaction(Transaction),
}

#[derive(Debug, Clone, PartialEq)]
enum Status {
    Valid,
    Invalid,
}

#[derive(Debug)]
struct QueryResponse {
    hash: Hash,
    status: Status,
}

#[derive(Debug)]
struct QueryMessage {
    tx: Transaction,
    status: Status,
}

#[derive(Debug, Clone)]
struct Transaction {
    nonce: u64,
    data: i32,
}

impl Transaction {
    fn random() -> Self {
        Transaction {
            nonce: rand::random::<u64>(),
            data: thread_rng().gen_range(0..100),
        }
    }

    fn serialize(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.write_u64::<LittleEndian>(self.nonce).unwrap();
        bytes
    }

    fn hash(&self) -> Hash {
        let digest = digest(&digest::SHA256, &self.serialize());
        Hash(digest.as_ref().to_vec())
    }
}

pub const SAMPLES: usize = 10;
pub const MAX_EPOCHS: u32 = 10;
pub const THRESHOLD: f32 = 0.8;
pub const CONVICTION_THRESHOLD: f32 = 0.9;

#[derive(Debug)]
struct Network {
    nodes: HashMap<u64, Arc<Mutex<Node>>>,
    reciever: Arc<Mutex<Receiver<(u64, Message)>>>,
}

impl Network {
    fn new(n: u64) -> Self {
        let (sender, reciever) = channel();
        Network {
            nodes: (0..n)
                .map(|id| (id, Arc::new(Mutex::new(Node::new(id, sender.clone())))))
                .collect(),
            reciever: Arc::new(Mutex::new(reciever)),
        }
    }

    fn run(&self) {
        let reciever = self.reciever.clone();
        let nodes = self.nodes.clone();

        thread::spawn(move || {
            loop {
                let (origin, msg) = reciever.lock().unwrap().recv().unwrap();
                match msg {
                    Message::Query(ref query) => {
                        let smaples = sample_nodes(&nodes, SAMPLES, origin);
                        for id in smaples {
                            nodes
                                .get(&id)
                                .unwrap()
                                .lock()
                                .unwrap()
                                .handle_message(origin, &msg);
                        }
                    }
                    Message::QueryResponse((to, ref _response)) => {
                        nodes
                            .get(&to)
                            .unwrap()
                            .lock()
                            .unwrap()
                            .handle_message(origin, &msg);
                    }
                    _ => unreachable!(),
                }
            }
        });
    }
}

fn sample_nodes(nodes: &HashMap<u64, Arc<Mutex<Node>>>, n: usize, exclude: u64) -> Vec<u64> {
    let ids: Vec<u64> = nodes.keys().copied().filter(|&id| id != exclude).collect();
    ids.choose_multiple(&mut thread_rng(), n).copied().collect()
}
