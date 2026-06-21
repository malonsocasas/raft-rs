use std::collections::HashSet;
use std::hash::RandomState;
use std::hash::{BuildHasher, Hasher};

use crate::core::data::{JoinClusterResponse, PeerId, RequestVote, RequestVoteResponse, RpcCommand, RpcCommandResponse};
use crate::core::{data::{Action, ClientRequest, Event, JoinClusterRequest, RpcRequest, RpcResponse}, raft::Raft};

const ELECTION_TIMEOUT_TICK_RANGE: (u32, u32) = (25, 40);

#[derive(Debug)]
pub(crate) struct Candidate {
    received_votes: HashSet<PeerId>,
    election_timeout_tick_countdown: u32,
}

impl Candidate {
    pub fn new() -> Self {
        Self { 
            received_votes: HashSet::new(),
            election_timeout_tick_countdown: ELECTION_TIMEOUT_TICK_RANGE.0 
        }
    }
}

impl Raft<Candidate> {    
    pub fn start_election(&mut self) -> Vec<Action> {
        self.term += 1;
        println!("### START ELECTION term: {}", self.term);
        self.reset_timeout();
        self.role.received_votes = HashSet::from([self.id]); // Candidate automatically votes for itself
        let mut actions = vec![];
        for peer_id in self.configuration.other_peers() {
            let command = RpcCommand::RequestVote(RequestVote { 
                term: self.term, 
                candidate_id: self.id, 
                last_log_index: self.log.last_index(), 
                last_log_term: self.log.last_entry().term
            });
            println!("Asking vote from {}", peer_id);
            actions.push(Action::SendRpcRequest { 
                to: peer_id, 
                request: RpcRequest { 
                    from: self.id, 
                    command,
            }});   
        };
        actions
    }

    fn reset_timeout(&mut self) {
        let seed = RandomState::new().build_hasher().finish(); // Replace with a proper random number generator
    
        let range_size = (ELECTION_TIMEOUT_TICK_RANGE.1 - ELECTION_TIMEOUT_TICK_RANGE.0) as u64;
        let random_timeout = ELECTION_TIMEOUT_TICK_RANGE.0 + (seed % range_size) as u32;
        
        self.role.election_timeout_tick_countdown = random_timeout;
    }
    
    pub fn process_event(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::ClientRequest(client_request) => self.handle_client_request(client_request),
            Event::RpcRequest (rpc_request)         => self.handle_rpc_request(rpc_request),
            Event::RpcResponse(rpc_response)       => self.handle_rpc_response(rpc_response),
            Event::JoinClusterRequest(join_cluster_request) => self.handle_join_cluster_request(join_cluster_request),
            Event::HeartbeatTick => self.handle_heartbeat_tick(),
            Event::JoinClusterResponse(_) => {
                eprintln!("Candidate should not try to join cluster");
                vec![]
            },
            Event::JoinClusterInitiated(_) => panic!("Leader cannot join cluster"),
        }
    }

    fn handle_heartbeat_tick(&mut self) -> Vec<Action> {
        println!("--- HEARTBEAT: CANDIDATE votes: {:?}", self.role.received_votes);
        self.role.election_timeout_tick_countdown -= 1;
        if self.role.election_timeout_tick_countdown == 0 {
            return self.start_election()
        };
        Vec::new()
    }

    fn handle_join_cluster_request(&mut self, request: JoinClusterRequest) -> Vec<Action> {
        vec![Action::SendJoinClusterResponse { to: request.id, response: JoinClusterResponse { 
            id: self.id, 
            success: false, 
            leader_id: None
        }}]
    }

    fn handle_rpc_response(&mut self, rpc_response: RpcResponse) -> Vec<Action> { 
        match rpc_response.command_response {
            RpcCommandResponse::AppendEntryResponse(append_entry_response) => todo!(),
            RpcCommandResponse::RequestVoteResponse(request_vote_response) => {
                if request_vote_response.vote_granted {
                    self.role.received_votes.insert(rpc_response.from);
                }
                if self.configuration.has_majority(&self.role.received_votes) {
                    return vec![Action::BecomeLeader]
                }
                vec![]
            },
        } 
     }


    fn handle_rpc_request(&mut self, request: RpcRequest) -> Vec<Action> {
        match request.command {
            RpcCommand::AppendEntry(append_entry) => {
                if append_entry.term > self.term {
                    self.term = append_entry.term;
                    return vec![Action::BecomeFollower { leader_id: Some(append_entry.leader_id) }];
                }
                todo!()
                
            },
            RpcCommand::RequestVote(request_vote) => {
                if request_vote.term > self.term {
                    self.term = request_vote.term;
                    todo!()
                    // return vec![Action::BecomeFollower { leader_id: append_entry.leader_id }];
                }
                let response = Action::SendRpcResponse { to: request.from, response: RpcResponse { 
                    from: self.id, 
                    command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                        term: self.term,
                        vote_granted: false,
                    })}};
                vec![response]
            },
        }
    }

    fn handle_client_request(&mut self, client_request: ClientRequest) -> Vec<Action> { 
        vec![Action::SendClientResponse { peer_id: self.id, term: self.term, request_id: client_request.request_id, success: false, value: None, leader_id: None }]
     }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::candidate;
    use crate::core::configuration::ConsensusConfiguration;
    use crate::core::data::{Action, ClientRequestCommand, RequestVoteResponse, RpcCommandResponse, RpcResponse, Term, UpsertValue};
    use crate::core::log::Log;
    use crate::core::raft::Raft;
    use crate::core::state_machine::StateMachine;
    use std::collections::{HashMap, HashSet};
    use pretty_assertions::assert_eq;

    fn default_candidate() -> Raft<Candidate> {
        Raft {
            id: 1,
            term: 43,
            configuration: ConsensusConfiguration::single_configuration(1, HashSet::from_iter(vec![1, 2, 3])),
            log: Log::new(),
            state_machine: StateMachine::new(),
            voted_for: Some(1),
            role: Candidate {
                received_votes: HashSet::new(),
                election_timeout_tick_countdown: ELECTION_TIMEOUT_TICK_RANGE.0,
            },
        }
    }

    macro_rules! candidate {
        ($( $field:ident $(. $field2:ident)? = $val:expr ),+ $(,)?) => {{
            let mut instance = default_candidate();
            $(
                instance.$field$(.$field2)? = $val;
            )+
            instance
        }};
    }

    #[test]
    fn test_handle_rpc_response_vote_not_granted() {
        let mut candidate = candidate!(term=43);

        let actions = candidate.handle_rpc_response(RpcResponse {
            from: 2,
            command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                term: 43,
                vote_granted: false,
            }),
        });

        assert!(actions.is_empty());
        assert!(candidate.role.received_votes.is_empty());
    }

    #[test]
    fn test_handle_rpc_response_vote_granted_no_majority() {
        let mut candidate = candidate!(term=43);

        let actions = candidate.handle_rpc_response(RpcResponse {
            from: 2,
            command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                term: 43,
                vote_granted: true,
            }),
        });

        assert!(actions.is_empty());
        assert_eq!(candidate.role.received_votes, HashSet::from([2]));
    }

    #[test]
    fn test_handle_rpc_response_vote_granted_reaches_majority() {
        let mut candidate = candidate!(term=43, role.received_votes = HashSet::from([2]));

        let actions = candidate.handle_rpc_response(RpcResponse {
            from: 3,
            command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                term: 43,
                vote_granted: true,
            }),
        });

        assert_eq!(actions, vec![Action::BecomeLeader]);
        assert_eq!(candidate.role.received_votes, HashSet::from([2, 3]));
    }

    #[test]
    fn test_handle_client_request() {
        let mut candidate = candidate!(term=43);
        let request_id = 1234;

        let request = ClientRequest { 
            request_id, 
            request: ClientRequestCommand::UpsertValue(UpsertValue { key: 1, value: 102 })
        };

        let result = candidate.handle_client_request(request);

        let expected = vec![Action::SendClientResponse { peer_id: 1, term: 43, request_id, success: false, value: None, leader_id: None }];

        assert_eq!(result, expected);
    }

    #[test]
    fn test_handle_join_cluster_request() {
        let mut candidate = candidate!(id=2, term=43);

        let request = JoinClusterRequest { id: 5 };

        let result = candidate.handle_join_cluster_request(request);

        let expected = vec![Action::SendJoinClusterResponse { to: 5, response: JoinClusterResponse { id: 2, success: false, leader_id: None } }];

        assert_eq!(result, expected);
    }
}
