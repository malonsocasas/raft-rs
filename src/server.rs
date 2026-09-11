use std::{
    cell::RefCell,
    cmp::{max, min},
    collections::{HashMap, HashSet},
    fmt::{Debug, Display},
    hash::Hash,
    io::{Read, Write},
    mem,
    net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
    process::id,
    str::FromStr,
    sync::{
        mpsc::{Receiver, Sender},
        Arc, Mutex, RwLock,
    },
    thread::{self, sleep, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::{
    client_service::{self, ClientService},
    core::{
        configuration::ConsensusConfiguration,
        data::{
            Action, AddJointConfiguration, AddSingleConfiguration, AppendEntry,
            AppendEntryResponse, ClientResponse, Command, ConfigurationCommand, DeleteKey, Event,
            JoinClusterRequest, JoinClusterResponse, LogEntry, LogIndex, Message, Peer, PeerId,
            RequestVoteResponse, RpcCommand, RpcCommandResponse, RpcRequest, RpcResponse, Term,
            UpsertValue,
        },
        log::Log,
        state_machine::StateMachine,
    },
    error::{RaftError, RaftResult},
    network::TcpConnection,
    peer::PeerService,
};

use std::sync::mpsc::channel;

type Peers = Arc<RwLock<HashMap<PeerId, Peer>>>;

pub struct Server {
    pub local_peer: Peer,
    pub peers: Peers,
    pub reading_thread_handles: RwLock<HashMap<PeerId, JoinHandle<()>>>,
    peer_service: Arc<PeerService>,
    client_service: Arc<ClientService>,
    event_tx: Sender<Event>,
    event_rx: Receiver<Event>,
    node: Arc<RwLock<crate::core::raft::Node>>,
}

impl Server {
    fn new(peer_listening_address: SocketAddr, client_listening_address: SocketAddr) -> Self {
        let node_id = generate_id();
        let (worker_sender, worker_receiver) = channel();
        let local_peer = Peer {
            id: node_id,
            peer_listening_address: peer_listening_address,
            client_listening_address: client_listening_address,
        };
        Server {
            local_peer: local_peer.clone(),
            peers: Arc::new(RwLock::new(HashMap::new())),
            reading_thread_handles: RwLock::new(HashMap::new()),
            event_rx: worker_receiver,
            node: Arc::new(RwLock::new(crate::core::raft::Node::new_joining_node(
                node_id,
            ))),
            peer_service: Arc::new(PeerService::new(local_peer.clone(), worker_sender.clone())),
            client_service: Arc::new(ClientService::new(
                local_peer.clone(),
                worker_sender.clone(),
            )),
            event_tx: worker_sender,
        }
    }

    fn run(&mut self, bootstrap_servers: Vec<SocketAddr>) {
        let accept_peer_handler = self.accept_peer_connections();
        let accept_client_handler = self.accept_client_connections();
        let heartbeat_handler = self.heartbeat_tick();

        self.join_cluster(&bootstrap_servers);

        loop {
            match self.event_rx.recv() {
                Ok(event) => {
                    println!("##### EVENT: {:?}", event);
                    let mut actions = self.node.write().unwrap().process_event(event);
                    println!("## -  ACTIONS: {:?}", actions);
                    self.execute_actions(actions);
                }
                Err(_) => panic!("Nothing to receive"),
            }
        }

        accept_peer_handler.unwrap().join().unwrap();
        accept_client_handler.unwrap().join().unwrap();
        heartbeat_handler.unwrap().join().unwrap();
    }

    fn send_to_peer(&self, peer_id: PeerId, message: Message) -> RaftResult<()> {
        self.peer_service.write_to_peer(peer_id, message)
    }

    fn execute_actions(&mut self, mut actions: Vec<Action>) {
        while !actions.is_empty() {
            let mut more_actions = vec![];
            for action in actions {
                more_actions.extend(self.execute_action(action));
            }
            actions = more_actions;
        }
    }

    fn execute_action(&self, action: Action) -> Vec<Action> {
        let mut result_actions = Vec::new();
        match action {
            Action::SendRpcRequest { to, request } => {
                let message = match request.command {
                    RpcCommand::AppendEntry(append_entry) => Message::AppendEntry(append_entry),
                    RpcCommand::RequestVote(request_vote) => Message::RequestVote(request_vote),
                };
                self.send_to_peer(to, message).unwrap();
            }
            Action::SendRpcResponse { to, response } => {
                println!("Action::SendRpcResponse: {:?} ", response);
                let message = match response.command_response {
                    RpcCommandResponse::AppendEntryResponse(append_entry_response) => {
                        Message::AppendEntryResponse(append_entry_response)
                    }
                    RpcCommandResponse::RequestVoteResponse(request_vote_response) => {
                        Message::RequestVoteResponse(request_vote_response)
                    }
                };
                self.send_to_peer(to, message).unwrap();
            }
            Action::SendClientResponse {
                peer_id,
                term,
                request_id,
                success,
                value,
                leader_id,
            } => {
                self.client_service
                    .respond_to_client(
                        request_id,
                        Message::ClientRequestResponse(ClientResponse {
                            peer_id,
                            term,
                            request_id,
                            success,
                            value,
                            leader_id,
                        }),
                        self.peer_service.get_cluster_topology(),
                    )
                    .unwrap();
            }
            Action::BecomeCandidate => {
                result_actions.extend(self.node.write().unwrap().become_candidate());
            }
            Action::BecomeLeader => {
                result_actions.extend(self.node.write().unwrap().become_leader());
            }
            Action::SendJoinClusterResponse {
                to,
                response: join_cluster_response,
            } => {
                let message = Message::JoinClusterResponse(join_cluster_response);
                self.send_to_peer(to, message).unwrap();
            }
            Action::SendJoinClusterRequest { to, request } => {
                let message = Message::JoinClusterRequest(JoinClusterRequest { id: request.id });
                self.send_to_peer(to, message).unwrap();
            }
            Action::BecomeFollower { leader_id } => {
                self.node.write().unwrap().become_follower(leader_id)
            }
        }
        result_actions
    }

    pub fn accept_client_connections(&self) -> RaftResult<JoinHandle<()>> {
        let client_service = Arc::clone(&self.client_service);

        let handle = thread::Builder::new()
            .name(String::from("Accept clients thread"))
            .spawn(move || {
                client_service.accept_client_connections();
            })
            .unwrap();

        Ok(handle)
    }

    pub fn accept_peer_connections(&self) -> RaftResult<JoinHandle<()>> {
        let peer_service = Arc::clone(&self.peer_service);

        let handle = thread::Builder::new()
            .name(String::from("Accept peers thread"))
            .spawn(move || {
                peer_service.accept_connections().unwrap();
            })
            .unwrap();
        Ok(handle)
    }

    pub fn heartbeat_tick(&self) -> RaftResult<JoinHandle<()>> {
        let worker_sender = self.event_tx.clone();
        let peer_service = Arc::clone(&self.peer_service);

        let handle = thread::Builder::new()
            .name(String::from("Heartbeat thread"))
            .spawn(move || loop {
                worker_sender.send(Event::HeartbeatTick).unwrap();
                sleep(Duration::from_millis(500));
            })
            .unwrap();

        Ok(handle)
    }

    pub fn join_cluster(&mut self, bootstrap_servers: &Vec<SocketAddr>) -> RaftResult<()> {
        println!(
            "Join cluster with bootstrap servers {:?}",
            bootstrap_servers
        );
        if !bootstrap_servers.is_empty() {
            let peer_id = self.peer_service.connect(&bootstrap_servers.as_slice())?;
            self.event_tx.send(Event::JoinClusterInitiated(peer_id))?;
            Ok(())
        } else {
            self.node.write().unwrap().become_leader();
            Ok(())
        }
    }
}

fn generate_id() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos()
}

pub fn setup_server(
    peer_listening_address: SocketAddr,
    client_listening_address: SocketAddr,
    bootstrap_servers: Vec<SocketAddr>,
) {
    let mut server = Server::new(peer_listening_address, client_listening_address);

    server.run(bootstrap_servers);
}
