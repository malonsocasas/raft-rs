use std::{collections::HashMap, mem::MaybeUninit, net::SocketAddr, sync::{Arc, RwLock, mpsc::Sender}, thread};

use crate::{core::data::{ClientRequest, Envelope, Event, Message, Peer, PeerId, RequestId}, error::RaftResult, network::{IncomingConnections, TcpConnection}};

pub struct ClientService {
    local_peer: Peer,
    requests: Arc<RwLock<HashMap<RequestId, Arc<TcpConnection>>>>,
    worker_sender: Sender<Event>
}

impl ClientService {

    pub fn new(local_peer: Peer, worker_sender: Sender<Event>) -> Self {
        Self {
            local_peer, 
            requests: Arc::new(RwLock::new(HashMap::new())),
            worker_sender,
        }
    }
    
    fn handle_connection(&self, connection: TcpConnection) {
        let connection = Arc::new(connection);
        let worker_sender = self.worker_sender.clone();
        let requests = Arc::clone(&self.requests);

        // TODO: move from 1 thread/connection design
        thread::spawn(move || {            
            loop {
                let message =  connection.read().unwrap().message;
                match message {
                    Message::ClientRequest(client_request) => {
                        requests.write().unwrap().insert(client_request.request_id, Arc::clone(&connection));
                        worker_sender.send(Event::ClientRequest(ClientRequest {
                            request_id: client_request.request_id,
                            request: client_request.request,
                        })).unwrap();
                    },
                    _ => panic!("Not a client request !")
                }
            }
        });
    }

    pub fn accept_client_connections(&self)  {
        let listener: IncomingConnections = TcpConnection::listen(self.local_peer.client_listening_address).unwrap();

        println!("Listening to client connections on {:?}", self.local_peer.client_listening_address);
        for connection in listener {
            println!("New client connection");
            let connection = connection.unwrap();
            self.handle_connection(connection);
        };
    }

    pub fn respond_to_client(&self, request_id: RequestId, message: Message, cluster_topology: HashMap<PeerId, Peer>) -> RaftResult<()> {
        let envelope = Envelope { cluster_topology, message };
        
        self.requests.read().unwrap()
            .get(&request_id).expect("Unable to find corresponding request ID")
            .write(&envelope)
            .map(|_| ())
    }

}