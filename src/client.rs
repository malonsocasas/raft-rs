use std::collections::HashMap;
use std::hash::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::net::SocketAddr;

use crate::client;
use crate::core::data::{ClientResponse, DeleteKey, Envelope, GetValue, Peer, PeerId, Term, UpsertValue};
use crate::error::{RaftError, RaftResult};
use crate::network::TcpConnection;
use crate::{core::data::{ClientRequest, ClientRequestCommand, Message}};

pub struct Client {
    term: Term,
    connection: Option<TcpConnection>,
    cluster_topology: HashMap<PeerId, Peer>,
    leader_id: Option<PeerId>
}

impl Client {

    pub fn new() -> Self {
        Self { term: 0, connection: None, cluster_topology: HashMap::new(), leader_id: None }
    }

    pub fn find_leader(&mut self, contact_servers: &[SocketAddr]) {
        let mut result_connection = None;
        for contact in contact_servers {
            let Ok((connection, response, cluster_topology)) = Client::try_connect(&contact) else {
                continue;
            };
            if response.term >= self.term {
                self.leader_id = self.leader_id.or(response.leader_id);
                self.cluster_topology.extend(cluster_topology);
            }
            if response.term > self.term {
                self.leader_id = response.leader_id;
                self.term = response.term;
            }
            if self.leader_id.is_some_and(|id| id == response.peer_id ) {
                result_connection = Some(connection);
            }
        }
        if let Some(connection) = result_connection {
            self.connection = Some(connection)
        }
    }

    pub fn try_connect(address: &SocketAddr) -> RaftResult<(TcpConnection, ClientResponse, HashMap<PeerId, Peer>)> {
        let connection = TcpConnection::connect(address)?;
        let request_id = RandomState::new().build_hasher().finish();

        let _ = connection.write(&Envelope::raw(Message::ClientRequest(ClientRequest { 
            request_id, 
            request: ClientRequestCommand::Ping(request_id)
         })));
        let response = connection.read()?;
        let Envelope{ message: Message::ClientRequestResponse(client_response), cluster_topology} = response else {
            panic!("Unexpected response received from cluster, unable to identidy leader");
        };

        Ok((connection, client_response, cluster_topology))
    }

    pub fn connect(contact_servers: Vec<SocketAddr>) -> Self {
        let mut client = Client::new();
        client.find_leader(&contact_servers);
        client
    }

    fn reconnect(&mut self) {
        let addresses: Vec<SocketAddr> = self.cluster_topology.values().map(|peer| peer.client_listening_address).collect();                                                            
        println!("Reconnect with those addresses: {:?}", addresses);
        self.find_leader(&addresses); 
    }
    
    pub fn read_and_print_input(&mut self) {
        use std::io::{self, BufRead};

        let stdin = io::stdin();
        
        let mut handle = stdin.lock();

        let mut line = String::new();
        loop {
            line.clear();
            match handle.read_line(&mut line) {
                Ok(0) => break, // EOF
                Ok(_) => {
                    let tokens: Vec<&str> = line.split_whitespace().collect();
                    let command = match tokens.as_slice() {
                        ["Upsert", key, value] => {
                            if let (Ok(key), Ok(value)) = (key.parse::<u64>(), value.parse::<u64>()) {
                                println!("Parsed Upsert: key={}, value={}", key, value);
                                ClientRequestCommand::UpsertValue(UpsertValue { key, value })
                            } else {
                                panic!("Invalid Upsert command: expected u32 key and value");
                            }
                        }
                        ["Delete", key] => {
                            if let Ok(key) = key.parse::<u64>() {
                                println!("Parsed Delete: key={}", key);
                                ClientRequestCommand::DeleteKey(DeleteKey { key })
                            } else {
                                panic!("Invalid Delete command: expected u32 key");
                            }
                        }
                        ["Get", key] => {
                            if let Ok(key) = key.parse::<u64>() {
                                println!("Parsed Get: key={}", key);
                                ClientRequestCommand::GetValue(GetValue { key })
                            } else {
                                panic!("Invalid Get command: expected u32 key");
                            }
                        }
                        _ => {
                            panic!("Invalid command")
                        }
                    };
                    let message = Envelope::raw(Message::ClientRequest(ClientRequest {
                        request_id: RandomState::new().build_hasher().finish(), // Replace with a proper random number generator,
                        request: command,
                    }));

                    if self.connection.is_none() {
                        self.reconnect();
                    }
                    let Some(ref connection) = self.connection else {
                        panic!("Unable to connect to the cluster");
                    };
                    match connection.write(&message).and_then(|_| connection.read()) {
                        Ok(response) => println!("Response: {:?}", response),
                        Err(_) => {
                            eprintln!("Unable to communicate with cluster. Reconnecting...");
                            self.reconnect();
                            println!("Try resending message");
                        },
                    }
                }
                Err(e) => {
                    eprintln!("Error reading from stdin: {}", e);
                    break;
                }
            }
        }
    }

}


pub fn setup_client(contact_servers: Vec<SocketAddr>) {
    let mut client = Client::connect(contact_servers);
    client.read_and_print_input();
}