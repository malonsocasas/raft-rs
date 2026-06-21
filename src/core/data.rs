use std::cmp::min;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::{RaftResult, RaftError};
use crate::serializable_enum_type;
use crate::serializer::SerializeField;

pub type Key = u64;
pub type Value = u64;

pub type PeerId = u32;
pub type Term = u32;
pub type LogIndex = u32;


crate::serializable_struct!(
    JoinClusterRequest{
        id: PeerId
    }
);

crate::serializable_struct!(
    JoinClusterResponse{
        id: PeerId,
        success: bool,
        leader_id: Option<PeerId>
    }
);

crate::serializable_struct!(
    ClusterInformation {
        leader_id: PeerId,
        other_nodes: Vec<SocketAddr>
    }
);

crate::serializable_struct!(
    UpsertValue {
        key: Key,
        value: Value
    }
);

crate::serializable_struct!(
    DeleteKey {
        key: Key
    }
);

crate::serializable_struct!(
    GetValue {
        key: Key
    }
);

crate::serializable_struct!(
    AddPeer {
        peer_id: PeerId,
        listening_addr: SocketAddr
    }
);

crate::serializable_struct!(
    AddJointConfiguration {
        old_peers: Vec<PeerId>,
        new_peers: Vec<PeerId>
    }
);

crate::serializable_struct!(
    AddSingleConfiguration {
        peers: Vec<PeerId>
    }
);

serializable_enum_type!(Command (
    StateMachineCommand(StateMachineCommand) = 1,
    ConfigurationCommand(ConfigurationCommand) = 2
));

serializable_enum_type!(StateMachineCommand (
    UpsertValue(UpsertValue) = 1,
    DeleteKey(DeleteKey) = 2
));

serializable_enum_type!(ConfigurationCommand (
    AddJointConfiguration(AddJointConfiguration) = 1,
    AddSingleConfiguration(AddSingleConfiguration) = 2
));



crate::serializable_struct!(
    LogEntry {
        term: Term,
        command: Command
    }
);

crate::serializable_struct!(
    AppendEntry {
        term: Term,
        leader_id: PeerId,
        prev_log_index: LogIndex,
        prev_log_term: LogIndex,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex
    }
);

crate::serializable_struct!(
    AppendEntryResponse {
        term: Term,
        peer_id: PeerId,
        success: bool,
        last_persisted_index: LogIndex
    }
);


crate::serializable_struct!(
    ClientRequest {
        request_id: RequestId,
        request: ClientRequestCommand
    }
);


serializable_enum_type!(ClientRequestCommand (
    UpsertValue(UpsertValue) = 0,
    DeleteKey(DeleteKey) = 1,
    GetValue(GetValue) = 2,
    Ping(RequestId) = 3,
));


serializable_enum_type!(Message (
    Greeting(Greeting) = 0,
    GreetingResponse(Greeting) = 1,
    JoinClusterRequest(JoinClusterRequest) = 2,
    JoinClusterResponse(JoinClusterResponse) = 3,
    AppendEntry(AppendEntry) = 4,
    AppendEntryResponse(AppendEntryResponse) = 5,
    RequestVote(RequestVote) = 6,
    RequestVoteResponse(RequestVoteResponse) = 7,
    ClientRequest(ClientRequest) = 8,
    ClientRequestResponse(ClientResponse) = 9,
));


crate::serializable_struct!(
    Envelope {
        cluster_topology: HashMap<PeerId, Peer>,
        message: Message
    }
);

impl Envelope {
    pub fn raw(message: Message) -> Self {
        Envelope { cluster_topology: HashMap::new(), message }
    }
}


crate::serializable_struct!(
    Greeting {
        id: PeerId,
        peer_listening_addr: SocketAddr,
        client_listening_addr: SocketAddr
    }
);

crate::serializable_struct!(
    Peer {
        id: PeerId,
        peer_listening_address: SocketAddr,
        client_listening_address: SocketAddr
    }
);

crate::serializable_struct!(
    ClientResponse {
        peer_id: PeerId,
        term: Term,
        request_id: RequestId,
        success: bool,
        value: Option<Value>,
        leader_id: Option<PeerId>
    }
);

crate::serializable_struct!(
    RequestVote {
        term: Term,
        candidate_id: PeerId,
        last_log_index: LogIndex,
        last_log_term: Term
    }
);

crate::serializable_struct!(
    RequestVoteResponse {
        term: Term,
        vote_granted: bool
    }
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    SendRpcRequest {
        to: PeerId,
        request: RpcRequest,
    },
    SendRpcResponse {
        to: PeerId,
        response: RpcResponse,
    },
    SendClientResponse {
        peer_id: PeerId,
        term: Term,
        request_id: RequestId,
        success: bool,
        value: Option<Value>,
        leader_id: Option<PeerId>
    },
    SendJoinClusterResponse {
        to: PeerId,
        response: JoinClusterResponse
    },
    SendJoinClusterRequest {
        to: PeerId,
        request: JoinClusterRequest
    },
    BecomeCandidate,
    BecomeLeader,
    BecomeFollower{ leader_id: Option<PeerId> }
}

pub type RequestId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    ClientRequest(ClientRequest),
    RpcRequest(RpcRequest),
    RpcResponse(RpcResponse),
    JoinClusterRequest(JoinClusterRequest),
    JoinClusterResponse(JoinClusterResponse),
    HeartbeatTick,
    JoinClusterInitiated(PeerId)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcCommand {
    AppendEntry(AppendEntry),
    RequestVote(RequestVote)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcCommandResponse {
    AppendEntryResponse(AppendEntryResponse),
    RequestVoteResponse(RequestVoteResponse)
}


#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcResponse {
    pub from: PeerId,
    pub command_response: RpcCommandResponse
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcRequest {
    pub from: PeerId,
    pub command: RpcCommand,
}


impl From<ClientRequestCommand> for Command {
    fn from(value: ClientRequestCommand) -> Self {
        match value {
            ClientRequestCommand::UpsertValue(UpsertValue{ key, value }) => {
                Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key, value }))
            }
            ClientRequestCommand::DeleteKey(DeleteKey{ key }) => Command::StateMachineCommand(StateMachineCommand::DeleteKey(DeleteKey { key })),
            ClientRequestCommand::GetValue { .. } => todo!(),
            ClientRequestCommand::Ping(_) => todo!(),
        }
    }
}