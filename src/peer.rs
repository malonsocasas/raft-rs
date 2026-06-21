use std::{collections::HashMap, net::{SocketAddr, ToSocketAddrs}, sync::{Arc, RwLock, Weak, mpsc::{Sender, channel}}, thread::{self, JoinHandle}, time::Duration};

use crate::{core::{data::{Envelope, Event, Greeting, JoinClusterRequest, JoinClusterResponse, Message, Peer, PeerId, RpcCommand, RpcCommandResponse, RpcRequest, RpcResponse}, raft::Node}, error::{RaftError, RaftResult}, network::{IncomingConnections, TcpConnection}};


pub struct PeerWorker {
    peer_connection: Arc<PeerConnection>,
    read_thread_handle: JoinHandle<()>,
    write_thread_handle: JoinHandle<()>,
    message_tx: Sender<Option<Envelope>>
}

impl PeerWorker {
    pub fn run(peer_inbox: &Arc<PeerInbox>, connection: PeerConnection) -> Self {
        let (message_tx, message_rx) = channel::<Option<Envelope>>();
        let write_shutdown_tx = message_tx.clone(); // read thread sends None here to stop the write thread
        
        let connection = Arc::new(connection);
        let connection_for_write = Arc::clone(&connection);
        let connection_for_read = Arc::clone(&connection);

        let write_thread_handle = thread::Builder::new()
            .name(format!("Write thread peer {}", connection.remote_peer.id))
            .spawn(move || {
                'outer: loop {
                    match message_rx.recv() {
                        Ok(Some(message)) => {
                            println!("Sending to {}: {:?}", connection_for_write.remote_peer.id, message.message);
                            let mut retry = 3;
                            while let Err(_) = connection_for_write.write(&message) {
                                if retry == 0 {
                                    connection_for_write.close();
                                    break 'outer;
                                }
                                retry -= 1;
                                thread::sleep(Duration::from_millis(100 * (5 - retry)));
                            }
                        }
                        Ok(None) | Err(_) => break, // shutdown signal or all senders dropped
                    }
                }
                println!("Closing thread {:?}", thread::current().name());
            }).unwrap();

        let peer_inbox = Arc::clone(&peer_inbox);

        let read_thread_handle = thread::Builder::new()
            .name(format!("Read thread peer {}", connection.remote_peer.id))
            .spawn(move || {
                loop {
                    match connection_for_read.read() {
                        Ok(message) => {
                            println!("Receiving from {}: {:?}", connection_for_read.remote_peer.id, message.message);
                            peer_inbox.forward(message,connection_for_read.remote_peer.id)
                        },
                        Err(e) => {
                            eprintln!("Unable to read from peer {}: {}", connection_for_read.remote_peer.id, e);
                            connection_for_read.close();
                            let _ = write_shutdown_tx.send(None); // unblock the write thread
                            break;
                        },
                    }
                }
            }).unwrap();

        PeerWorker { peer_connection: connection, read_thread_handle, write_thread_handle, message_tx }
    }

    pub fn write(&self, message: Envelope) -> RaftResult<()> {
        self.message_tx.send(Some(message)).map_err(|_| RaftError::from("Failed to send message"))
    }
}

pub struct PeerConnection {
    connection: TcpConnection, 
    remote_peer: Peer
}

impl PeerConnection {

    fn send_greeting(connection: &TcpConnection, local_peer: &Peer) -> RaftResult<()> {
        let sent_greeting = Envelope::raw({
            Message::Greeting(Greeting { id: local_peer.id , peer_listening_addr: local_peer.peer_listening_address, client_listening_addr: local_peer.client_listening_address })
        });

        connection.write(&sent_greeting)?;
        Ok(())
    }

    fn receive_greeting(connection: &TcpConnection) -> RaftResult<Greeting> {
        let envelope = connection.read()?;

        match envelope.message {
            Message::Greeting(greeting) => Ok(greeting),
            _ => panic!("expect join cluster response")
        }
    }

    fn handshake(connection: TcpConnection, local_peer: &Peer, initiated: bool) -> RaftResult<Self> {
        let remote_greeting = if initiated {
            PeerConnection::send_greeting(&connection, local_peer)?;
            PeerConnection::receive_greeting(&connection)?
        } else {
            let remote_greeting = PeerConnection::receive_greeting(&connection)?;
            PeerConnection::send_greeting(&connection, local_peer)?;
            remote_greeting
        };

        Ok(PeerConnection {
            connection,
            remote_peer: Peer { 
                id: remote_greeting.id, 
                peer_listening_address: remote_greeting.peer_listening_addr, 
                client_listening_address: remote_greeting.client_listening_addr
            }
        })
    }

    pub fn initiate<A: ToSocketAddrs>(addr: &A, local_peer: &Peer) -> RaftResult<Self> {
        let connection = TcpConnection::connect(addr)?;
        PeerConnection::handshake(connection, local_peer, true)
    }

    pub fn accept(local_peer: &Peer) -> RaftResult<PeerConnectionIterator> {
        let connection_iterator = TcpConnection::listen(local_peer.peer_listening_address)?;
        let peer_iterator = PeerConnectionIterator {
            local_peer: local_peer.clone(), 
            connection_iterator: connection_iterator,
            listening_address: local_peer.peer_listening_address,
        };
        Ok(peer_iterator)
    }

    pub fn write(&self, message: &Envelope) -> RaftResult<()> {
        self.connection.write(message)?;
        Ok(())
    }

    pub fn read(&self) -> RaftResult<Envelope> {
        self.connection.read()
    }

    pub fn close(&self) {
        self.connection.close();
    }

}

pub struct PeerConnectionIterator {
    local_peer: Peer,
    connection_iterator: IncomingConnections,
    listening_address: SocketAddr
}

impl Iterator for PeerConnectionIterator {
    type Item = RaftResult<PeerConnection>;

    fn next(&mut self) -> Option<Self::Item> {
        let connection = self.connection_iterator.next()?;
        Some(connection.and_then(|connection| PeerConnection::handshake(connection, &self.local_peer, false)))
    }
}

pub(crate) struct PeerInbox {
    local_id: PeerId,
    worker_sender: Sender<Event>,
    peers: Arc<RwLock<HashMap<PeerId, Peer>>>,
}

impl PeerInbox {
    fn forward(&self, message: Envelope, from: PeerId) { 
        let event = self.message_to_event(message, from);
        self.worker_sender.send(event).unwrap();
    }

    fn message_to_event(&self, message: Envelope, from: PeerId) -> Event { 
        self.peers.write().unwrap().extend(message.cluster_topology);
        match message.message {
            Message::JoinClusterRequest(join_cluster_request) => Event::JoinClusterRequest(join_cluster_request),
            Message::JoinClusterResponse(join_cluster_response) => {
                Event::JoinClusterResponse(join_cluster_response)
            },
            Message::AppendEntry(append_entry) => {
                Event::RpcRequest(RpcRequest{
                    from, command: RpcCommand::AppendEntry(append_entry)
                })
            },
            Message::AppendEntryResponse(append_entry_response) => Event::RpcResponse(RpcResponse {
                from,
                command_response: RpcCommandResponse::AppendEntryResponse(append_entry_response)
            }),
            Message::RequestVote(request_vote) => Event::RpcRequest(RpcRequest{
                from, command: RpcCommand::RequestVote(request_vote)
            }),
            Message::RequestVoteResponse(request_vote_response) => Event::RpcResponse(RpcResponse {
                from,
                command_response: RpcCommandResponse::RequestVoteResponse(request_vote_response)
            }),
            Message::Greeting(greeting) => todo!(),
            Message::GreetingResponse(greeting) => todo!(),
            Message::ClientRequest(client_request) => todo!(),
            Message::ClientRequestResponse(client_response) => todo!(),
        }
    }
}


pub struct PeerService {
    local_peer: Peer,
    peer_inbox: Arc<PeerInbox>,
    workers: RwLock<HashMap<PeerId, PeerWorker>>,
}

impl PeerService {
    pub fn new(local_peer: Peer, worker_sender: Sender<Event>) -> Self {
        let local_id = local_peer.id;
        PeerService {
            local_peer,
            peer_inbox: Arc::new(PeerInbox {
                local_id,
                worker_sender,
                peers: Arc::new(RwLock::new(HashMap::new())),
            }),
            workers: RwLock::new(HashMap::new()),
        }
    }



    pub fn reconnect(&self, peer_id: PeerId) -> RaftResult<PeerId> {
        if let Some(addr) = self.get_peer_address(&peer_id) {
            self.connect(&addr)
        } else {
            Err(RaftError::Msg(String::from("Unable to find peer")))
        }

    }
    
    pub fn connect<A: ToSocketAddrs>(&self, contact_address: &A) -> RaftResult<PeerId> {
        let connection = PeerConnection::initiate(contact_address, &self.local_peer)?;
        self.run_worker(connection)
    }

    fn run_worker(&self, connection: PeerConnection) -> RaftResult<PeerId> {
        let worker = PeerWorker::run(&self.peer_inbox, connection);

        let remote_peer_id = worker.peer_connection.remote_peer.id;
        self.add_peer(worker.peer_connection.remote_peer.clone());
        self.add_worker(worker);
        Ok(remote_peer_id)
    }

    fn add_peer(&self, peer: Peer) {
        self.peer_inbox.peers.write().unwrap().insert(peer.id, peer);
    }

    fn add_worker(&self, worker: PeerWorker) {
        self.workers.write().unwrap().insert(worker.peer_connection.remote_peer.id, worker);
    }

    pub fn accept_connections(&self) -> RaftResult<()> {
        let peer_iterator = PeerConnection::accept(&self.local_peer)?;

        for connection in peer_iterator {
            match connection {
                Ok(connection) => {
                    self.run_worker(connection);
                }
                Err(e) => {
                    println!("Failed to accept peer: {}", e)
                }
            }
        }
        Ok(())
    }

    fn get_peer_address(&self, peer_id: &PeerId) -> Option<SocketAddr> {
        self.get_cluster_topology().get(peer_id).map(|peer| peer.peer_listening_address)
    }

    fn send_to_peer(&self, peer_id: &PeerId, envelope: Envelope) -> Option<RaftResult<()>> {
        self.workers.read().unwrap().get(&peer_id).map(|worker| worker.write(envelope))
    }

    pub fn write_to_peer(&self, peer_id: PeerId, message: Message) -> RaftResult<()> {

        println!("## SEND ##");
        // Attempt to send to an already-connected peer.
        // The read lock is scoped to this block and released before any write lock is taken below.
        let envelope = Envelope {
            cluster_topology: self.get_cluster_topology(),
            message,
        };

        let send_result = self.send_to_peer(&peer_id, envelope.clone());

        match send_result {
            Some(Ok(())) => return Ok(()),

            Some(Err(_)) => {
                self.reconnect(peer_id);
                self.send_to_peer(&peer_id, envelope);
            }

            None => {
                // Peer is not in the map yet — connect via the contact address list.
                let address = self.get_peer_address(&peer_id)
                    .ok_or_else(|| RaftError::from("Unable to find peer address"))?;
                self.connect(&address)?;
                self.send_to_peer(&peer_id, envelope);
            }
        }

        Ok(())
    }

    pub fn get_cluster_topology(&self) -> HashMap<PeerId, Peer> {
        self.peer_inbox.peers.read().unwrap().clone()
    }
}
