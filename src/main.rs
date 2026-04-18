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
    println!(
        "[BOOT] network started: nodes={}, sample_size={}",
        net.nodes.len(),
        SAMPLES
    );

    net.run();
    let mut tx_seq: u64 = 0;

    loop {
        tx_seq += 1;
        let tx = Transaction::random();
        let tx_hash = tx.hash();

        let id = rand::random_range(0..net.nodes.len() as u64);
        println!(
            "[TX {:05}] inject node={:<2} hash={} data={} nonce={}",
            tx_seq,
            id,
            tx_hash.short(),
            tx.data,
            tx.nonce
        );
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

    fn short(&self) -> String {
        let prefix_len = self.0.len().min(6);
        hex::encode(&self.0[..prefix_len])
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

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Status::Valid => write!(f, "valid"),
            Status::Invalid => write!(f, "invalid"),
        }
    }
}

#[derive(Debug, Clone)]
enum ValidationError {
    NonceIsZero,
    DataOutOfRange {
        data: i32,
        min: i32,
        max: i32,
    },
    PolicyRejected {
        first_hash_byte: u8,
        max_allowed: u8,
    },
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValidationError::NonceIsZero => write!(f, "nonce must be non-zero"),
            ValidationError::DataOutOfRange { data, min, max } => {
                write!(f, "data {} out of range [{}..={}]", data, min, max)
            }
            ValidationError::PolicyRejected {
                first_hash_byte,
                max_allowed,
            } => write!(
                f,
                "policy rejected: first hash byte 0x{first_hash_byte:02x} > 0x{max_allowed:02x}"
            ),
        }
    }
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
        bytes.write_i32::<LittleEndian>(self.data).unwrap();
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
pub const TX_DATA_MIN: i32 = 0;
pub const TX_DATA_MAX: i32 = 99;
pub const POLICY_MAX_FIRST_HASH_BYTE: u8 = 0x7f;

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

#[derive(Debug)]
struct Decision {
    hash: Hash,
    status: Status,
    valid_votes: u32,
    invalid_votes: u32,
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
                if let Some(decision) = self.handle_query_response(response) {
                    println!(
                        "[DECISION] node={:<2} tx={} status={} votes(valid={}, invalid={})",
                        self.id,
                        decision.hash.short(),
                        decision.status,
                        decision.valid_votes,
                        decision.invalid_votes
                    );
                }
            }
            Message::Transaction(tx) => self.handle_transaction(tx),
        }
    }

    fn handle_query(&mut self, origin: u64, query: &QueryMessage) {
        let hash = query.tx.hash();
        let local_status = self.validation_status(&query.tx);
        if query.status != local_status {
            println!(
                "[REVALIDATE] node={:<2} tx={} peer_status={} local_status={}",
                self.id,
                hash.short(),
                query.status,
                local_status
            );
        }
        let state = if let Some(existing) = self.mempool.get(&hash) {
            existing.clone()
        } else {
            let state = TxState::new(query.tx.clone(), local_status.clone());
            self.mempool.insert(hash.clone(), state.clone());
            self.send_query(query.tx.clone(), local_status.clone());
            state
        };

        self.send_response(origin, state.tx.hash(), local_status);
    }

    fn handle_query_response(&mut self, response: &QueryResponse) -> Option<Decision> {
        if let Some(state) = self.mempool.get_mut(&response.hash) {
            if state.is_final {
                return None;
            }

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
                return Some(Decision {
                    hash: response.hash.clone(),
                    status: next_status,
                    valid_votes: state.cnt_valid,
                    invalid_votes: state.cnt_invalid,
                });
            }
        }

        None
    }

    fn handle_transaction(&mut self, tx: &Transaction) {
        let status = self.validation_status(tx);
        let hash = tx.hash();

        match self.validate_transaction(tx) {
            Ok(()) => println!(
                "[VALIDATION] node={:<2} tx={} status=valid",
                self.id,
                hash.short()
            ),
            Err(reason) => println!(
                "[VALIDATION] node={:<2} tx={} status=invalid reason={}",
                self.id,
                hash.short(),
                reason
            ),
        }

        self.mempool
            .insert(hash, TxState::new(tx.clone(), status.clone()));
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

    fn validation_status(&self, tx: &Transaction) -> Status {
        if self.validate_transaction(tx).is_ok() {
            Status::Valid
        } else {
            Status::Invalid
        }
    }

    fn validate_transaction(&self, tx: &Transaction) -> Result<(), ValidationError> {
        if tx.nonce == 0 {
            return Err(ValidationError::NonceIsZero);
        }

        if !(TX_DATA_MIN..=TX_DATA_MAX).contains(&tx.data) {
            return Err(ValidationError::DataOutOfRange {
                data: tx.data,
                min: TX_DATA_MIN,
                max: TX_DATA_MAX,
            });
        }

        let tx_hash = tx.hash();
        let first_hash_byte = tx_hash.0.first().copied().unwrap_or(u8::MAX);
        if first_hash_byte > POLICY_MAX_FIRST_HASH_BYTE {
            return Err(ValidationError::PolicyRejected {
                first_hash_byte,
                max_allowed: POLICY_MAX_FIRST_HASH_BYTE,
            });
        }

        Ok(())
    }
}
