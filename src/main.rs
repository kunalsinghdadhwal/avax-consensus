use byteorder::{LittleEndian, WriteBytesExt};
use rand::prelude::IndexedRandom;
use ring::digest::{self, digest};
use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex,
        mpsc::{Receiver, Sender, channel},
    },
    thread,
};

fn main() {
    let net = Network::new(10);

    net.run();

    loop {
        let tx = Transaction::random();
        println!("Sending new transaction into the network {}", &tx.hash());

        let id = rand::random_range(0..net.nodes.len() as u64);
        let node = net.nodes.get(&id).unwrap();
        node.lock()
            .unwrap()
            .handle_message(0, &Message::Transaction(tx));

        thread::sleep(std::time::Duration::from_millis(500));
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
            data: rand::random_range(0..100),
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

pub const SAMPLES: usize = 9;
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
                    Message::Query(_) => {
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
    let mut rng = rand::rng();
    ids.sample(&mut rng, n).copied().collect()
}

#[derive(Debug, Clone)]
struct TxState {
    epoch: u32,
    tx: Transaction,
    status: Status,
    responses: Vec<Status>,
    is_final: bool,
    cnt_valid: u32,
    cnt_invalid: u32,

    cnt: u32,
    last_status: Status,
}

impl TxState {
    fn new(tx: Transaction, status: Status) -> Self {
        TxState {
            epoch: 0,
            tx,
            status,
            responses: Vec::new(),
            is_final: false,
            cnt_valid: 0,
            cnt_invalid: 0,
            cnt: 0,
            last_status: Status::Invalid,
        }
    }

    fn incr_status(&mut self, s: &Status) -> u32 {
        match s {
            Status::Valid => {
                self.cnt_valid += 1;
                self.cnt_valid
            }
            Status::Invalid => {
                self.cnt_invalid += 1;
                self.cnt_invalid
            }
        }
    }

    fn status_cnt(&self, s: &Status) -> u32 {
        match s {
            Status::Valid => self.cnt_valid,
            Status::Invalid => self.cnt_invalid,
        }
    }

    fn advance(&mut self) {
        self.epoch += 1;
        self.responses.clear();
    }
}

#[derive(Debug, Clone)]
struct Node {
    id: u64,
    mempool: HashMap<Hash, TxState>,
    sender: Sender<(u64, Message)>,
}

impl Node {
    fn new(id: u64, sender: Sender<(u64, Message)>) -> Self {
        Node {
            id,
            mempool: HashMap::new(),
            sender,
        }
    }

    fn handle_message(&mut self, origin: u64, msg: &Message) {
        match msg {
            Message::Query(q) => self.handle_query(origin, q),
            Message::QueryResponse((_to, response)) => {
                if let Some((hash, status)) = self.handle_query_response(response) {
                    println!(
                        "Node {} decided {:?} for Transaction {}",
                        self.id, status, hash
                    );
                }
            }
            Message::Transaction(tx) => self.handle_transaction(tx),
        }
    }

    fn handle_query(&mut self, origin: u64, query: &QueryMessage) {
        let hash = query.tx.hash();
        let state = if let Some(existing) = self.mempool.get(&hash) {
            existing.clone()
        } else {
            let state = TxState::new(query.tx.clone(), query.status.clone());
            self.mempool.insert(hash.clone(), state.clone());
            self.send_query(query.tx.clone(), query.status.clone());
            state
        };

        self.send_response(origin, state.tx.hash(), state.status.clone());
    }

    fn handle_query_response(&mut self, response: &QueryResponse) -> Option<(Hash, Status)> {
        if let Some(state) = self.mempool.get_mut(&response.hash) {
            state.responses.push(response.status.clone());
            state.incr_status(&response.status);

            let total = state.cnt_valid + state.cnt_invalid;
            if total >= SAMPLES as u32 {
                let next_status = if state.cnt_valid >= state.cnt_invalid {
                    Status::Valid
                } else {
                    Status::Invalid
                };

                state.status = next_status.clone();
                state.is_final = true;
                return Some((response.hash.clone(), next_status));
            }
        }

        None
    }

    fn handle_transaction(&mut self, tx: &Transaction) {
        let status = self.verify_transaction(tx);
        self.mempool
            .insert(tx.hash(), TxState::new(tx.clone(), status.clone()));
        self.send_query(tx.clone(), status);
    }

    fn send_query(&self, tx: Transaction, status: Status) {
        let msg = Message::Query(QueryMessage { tx, status });
        let _ = self.sender.send((self.id, msg));
    }

    fn send_response(&self, to: u64, hash: Hash, status: Status) {
        let msg = Message::QueryResponse((to, QueryResponse { hash, status }));
        let _ = self.sender.send((self.id, msg));
    }

    fn verify_transaction(&self, tx: &Transaction) -> Status {
        if tx.data < 7 {
            Status::Valid
        } else {
            Status::Invalid
        }
    }
}
