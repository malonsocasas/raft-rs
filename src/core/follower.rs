use std::{hash::RandomState, time::{SystemTime, UNIX_EPOCH}};
use std::hash::{BuildHasher, Hasher};

use crate::core::{data::{
    Action, AppendEntry, AppendEntryResponse, ClientRequest, Command, Event, JoinClusterRequest, JoinClusterResponse, LogEntry, LogIndex, PeerId, RequestVote, RequestVoteResponse, RpcCommand, RpcCommandResponse, RpcRequest, RpcResponse
}, raft::Raft};

const HEARTBEAT_TIMEOUT_TICK_RANGE: (u32, u32) = (25, 40);

#[derive(Debug)]
pub(crate) struct Follower {
    pub leader_id: Option<PeerId>,
    timeout_ticks: u32,
}

impl Follower {
    pub fn new(leader_id: Option<PeerId>) -> Self {
        Self { leader_id,  timeout_ticks: HEARTBEAT_TIMEOUT_TICK_RANGE.1 }
    }
}

impl Raft<Follower> {    
    pub fn process_event(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::ClientRequest(client_request) => self.handle_client_request(client_request),
            Event::RpcRequest (rpc_request)         => self.handle_rpc_request(rpc_request),
            Event::RpcResponse(rpc_response)       => self.handle_rpc_response(rpc_response),
            Event::JoinClusterRequest(join_cluster_request) => self.handle_join_cluster_request(join_cluster_request),
            Event::HeartbeatTick => self.handle_heartbeat_tick(),
            Event::JoinClusterResponse(join_cluster_response) => {
                eprintln!("Follower should not try to join cluster");
                vec![]
            },
            Event::JoinClusterInitiated(_) => panic!("Leader cannot join cluster"),
        }
    }

    fn reset_timeout(&mut self) {
        let seed = RandomState::new().build_hasher().finish(); // Replace with a proper random number generator
    
        let range_size = (HEARTBEAT_TIMEOUT_TICK_RANGE.1 - HEARTBEAT_TIMEOUT_TICK_RANGE.0) as u64;
        let random_timeout = HEARTBEAT_TIMEOUT_TICK_RANGE.0 + (seed % range_size) as u32;
        
        println!("--- HEARTBEAT: FOLLOWER");
        println!("Data: {:?}", self.state_machine.data);
        println!("Leader: {:?}" , self.role.leader_id);
   
        self.role.timeout_ticks = random_timeout;
    }

    fn handle_heartbeat_tick(&mut self) -> Vec<Action> {
        self.role.timeout_ticks -= 1;
        if self.role.timeout_ticks == 0 {
            return self.become_candidate()
        };
        Vec::new()
    }

    fn become_candidate(&mut self) -> Vec<Action> { vec![Action::BecomeCandidate] }

    fn handle_join_cluster_request(&mut self, request: JoinClusterRequest) -> Vec<Action> {
        vec![Action::SendJoinClusterResponse { to: request.id, response: JoinClusterResponse { 
            id: self.id, 
            success: false, 
            leader_id: self.role.leader_id
        }}]
    }

    fn handle_rpc_response(&mut self, rpc_response: RpcResponse) -> Vec<Action> { vec![] }

    fn apply_log_entry(&mut self, log_entry: &LogEntry) -> Vec<Action> {
        let mut actions: Vec<Action> = Vec::new();
        match &log_entry.command {
            Command::StateMachineCommand(command) => self.state_machine.apply_command(command),
            _ => ()
        };
        actions
    }

    fn update_commit_index(&mut self, new_commit_index: LogIndex) -> Vec<Action> {
        let current_commit_index = self.log.commit_index;
        let mut actions = Vec::new();
        self.log.set_commit_index(new_commit_index);
        for index in (current_commit_index + 1) .. (new_commit_index + 1) {
            let log_entry = self.log.entry_at(index).unwrap().clone();
            actions.extend(self.apply_log_entry(&log_entry));
        };
        actions
    }

    fn handle_rpc_request(&mut self, request: RpcRequest) -> Vec<Action> {
        match &request.command {
            RpcCommand::AppendEntry(append_entry) => {
                if append_entry.term < self.term {
                    return vec![Action::SendRpcResponse { 
                        to: request.from, 
                        response: RpcResponse { 
                            from: self.id, 
                            command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse {
                                peer_id: self.id,
                                success: false, 
                                term: self.term, 
                                last_persisted_index: 0
                            })
                        }
                    }]
                }
                self.reset_timeout();
                self.term = append_entry.term;
                if !self.log.matches_log_term(append_entry.prev_log_index, append_entry.prev_log_term) {
                    return vec![Action::SendRpcResponse { 
                        to: request.from, 
                        response: RpcResponse { 
                            from: self.id, 
                            command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse {
                                peer_id: self.id,
                                success: false, 
                                term: self.term, 
                                last_persisted_index: 0
                            })
                        }
                    }]
                }

                let starting_index = Some(append_entry.prev_log_index + 1);
                let persisted_indices = self.process_new_log_entries(starting_index, append_entry.entries.clone());
                self.update_commit_index(append_entry.leader_commit);
                vec![Action::SendRpcResponse { 
                    to: request.from, 
                    response: RpcResponse { 
                        from: self.id, 
                        command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse {
                            peer_id: self.id,
                            success: true, 
                            term: self.term, 
                            last_persisted_index: persisted_indices.last().unwrap_or(&self.log.last_index()).clone()
                        })
                    }
                }]
            }
            RpcCommand::RequestVote(request_vote) => {
                if self.grant_vote(request_vote) {
                    self.reset_timeout();
                    vec![Action::SendRpcResponse { 
                        to: request.from, 
                        response: RpcResponse { 
                            from: self.id, 
                            command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                                term: self.term,
                                vote_granted: true,
                            })
                    }}]
                } else {
                    vec![Action::SendRpcResponse { 
                        to: request.from, 
                        response: RpcResponse { 
                            from: self.id, 
                            command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                                term: self.term,
                                vote_granted: false,
                            })
                    }}]
                }
            },
        }
    }

    fn handle_client_request(&mut self, client_request: ClientRequest) -> Vec<Action> { 
        vec![Action::SendClientResponse { peer_id: self.id, term: self.term, request_id: client_request.request_id, success: false, value: None, leader_id: self.role.leader_id }]
     }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::data::{
        Action, AddJointConfiguration, AddSingleConfiguration, AppendEntryResponse, ClientRequest, ClientRequestCommand, ClientResponse, Command, ConfigurationCommand, Event, Key, LogEntry, RequestVote, RequestVoteResponse, RpcCommand, RpcRequest, StateMachineCommand, Term, UpsertValue, Value
    };
    use crate::core::configuration::{self, ConsensusConfiguration};
    use crate::core::leader::Leader;
    use crate::core::log::Log;
    use crate::core::raft::Raft;
    use crate::core::state_machine::{self, StateMachine};
    use std::collections::{HashMap, HashSet};
    use std::ops::{Range, RangeBounds};
    use std::panic;
    use std::slice::SliceIndex;
    use pretty_assertions::assert_eq;

    
    fn append_entry_request(term: Term, prev_log_index: LogIndex, prev_log_term: Term, leader_commit: LogIndex) -> RpcRequest {
        RpcRequest {
            from: 1,
            command: RpcCommand::AppendEntry(AppendEntry { 
                term, 
                leader_id: 1, 
                prev_log_index, 
                prev_log_term, 
                entries: vec![
                    upsert(term, UpsertValue { key: 4, value: 100 }),
                    upsert(term, UpsertValue { key: 4, value: 101 }),
                    upsert(term, UpsertValue { key: 4, value: 102 }),
                ], 
                leader_commit
            }),
        }
    }

    fn append_entry_response(term: Term, success: bool, last_persisted_index: LogIndex) -> Vec<Action> {
        vec![Action::SendRpcResponse { 
            to: 1, 
            response: RpcResponse { 
                from: 2, 
                command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse { 
                    term, 
                    peer_id: 2, 
                    success, 
                    last_persisted_index
                })
            }
        }]
    }

    fn upsert(term: Term, upsert: UpsertValue) -> LogEntry { 
        LogEntry{ term, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(upsert))}
    }

    fn sorted(mut actions: Vec<Action>) -> Vec<Action> {
        actions.sort_by_key(|a| match a {
            Action::SendRpcRequest{to, request: _} => *to,
            _ => todo!()
        } );
        actions.iter_mut().for_each(|a| {
            match a {
                Action::SendRpcRequest { to: _, request: RpcRequest { from: _, command: RpcCommand::AppendEntry(AppendEntry { term: _, leader_id: _, prev_log_index: _, prev_log_term: _, entries, leader_commit: _ }) } } => {
                    entries.iter_mut().for_each(|entry| match &mut entry.command { 
                        Command::ConfigurationCommand(ConfigurationCommand::AddJointConfiguration(AddJointConfiguration { old_peers, new_peers })) =>  { 
                            old_peers.sort();
                            new_peers.sort();
                        },
                        Command::ConfigurationCommand(ConfigurationCommand::AddSingleConfiguration(AddSingleConfiguration { peers })) =>  { peers.sort(); },
                        _ => ()
                    })
                },
                _ => ()

            }
        });
        actions
    }

    fn assert_timeout_reset(follower: &Raft<Follower>) {
        assert!(follower.role.timeout_ticks >= HEARTBEAT_TIMEOUT_TICK_RANGE.0);
        assert!(follower.role.timeout_ticks <= HEARTBEAT_TIMEOUT_TICK_RANGE.1);
    }

    fn assert_timeout_unchanged(follower: &Raft<Follower>) {
        assert_eq!(follower.role.timeout_ticks, 1);
    }


    fn entries(range: impl SliceIndex<[LogEntry], Output = [LogEntry]>) -> Vec<LogEntry> {
        [
            upsert(40, UpsertValue { key: 1, value: 100 }),
            upsert(41, UpsertValue { key: 1, value: 101 }),
            upsert(41, UpsertValue { key: 1, value: 102 }),
            upsert(42, UpsertValue { key: 2, value: 200 }),
            upsert(43, UpsertValue { key: 2, value: 201 })
        ][range].to_vec()
    }


    macro_rules! follower {
        // Extra attributes given as key = value pairs
        ($( $field:ident $(. $field2:ident)? = $val:expr ),+ $(,)?) => {{
            let mut leader_instance = default_follower();
            $(
                leader_instance.$field$(.$field2)? = $val;
            )+
            leader_instance
        }};
    }

    fn default_follower() -> Raft<Follower> {
        let term= 43;
        let commit_index = 5;
        let configuration = ConsensusConfiguration::single_configuration(1, HashSet::from_iter(vec![1, 2, 3]));
        
        let log = Log { 
            entries: entries(..), 
            commit_index
        };

        let state_machine = |commit_index| match commit_index {
            0 => StateMachine::from(HashMap::new()),
            1 => StateMachine::from(HashMap::from([(1, 100)])),
            2 => StateMachine::from(HashMap::from([(1, 101)])),
            3 => StateMachine::from(HashMap::from([(1, 102)])),
            4 => StateMachine::from(HashMap::from([(1, 102), (2, 200)])),
            5 => StateMachine::from(HashMap::from([(1, 102), (2, 201)])),
            _ => panic!("Commit index bigger than log")
        };

        let raft = Raft {
            id: 2,
            term,
            configuration,
            log: log,
            state_machine: state_machine(commit_index),
            role: Follower {
                leader_id: Some(1),
                timeout_ticks: 1,
            },
            voted_for: None,
        };

        raft
    }

    #[test]
    fn test_handle_rpc_request_valid_append_entry() {
        let mut follower = follower!(
            term=44,
            log.commit_index=3,
            state_machine=StateMachine::from(HashMap::from([(1, 102)]))
        );
        
        let term = 44;
        let prev_log_index = 5;
        let prev_log_term = 43;
        let leader_commit = 5;

        let request = append_entry_request(term, prev_log_index, prev_log_term, leader_commit);

        let result = follower.handle_rpc_request(request);

        let expected_term = 44;
        let expected_success = true;
        let expected_last_persisted_index = 8;
        let expected = append_entry_response(expected_term, expected_success, expected_last_persisted_index);

        assert_eq!(result, expected);
        assert_eq!(follower.log.commit_index, leader_commit);
        assert_eq!(follower.state_machine.data, HashMap::from([(1, 102), (2, 201)]));
        assert_timeout_reset(&follower);
    }

    #[test]
    fn test_handle_rpc_request_first_append_entry() {
        let mut follower = follower!(
            term=0,
            log=Log::new(),
            state_machine=StateMachine::new(),
            role.leader_id=Some(1)
        );
        
        let term = 44;
        let prev_log_index = 0;
        let prev_log_term = 0;
        let leader_commit = 3;

        let request = append_entry_request(term, prev_log_index, prev_log_term, leader_commit);

        let result = follower.handle_rpc_request(request);

        let expected_term = 44;
        let expected_success = true;
        let expected_last_persisted_index = 3;
        let expected = append_entry_response(expected_term, expected_success, expected_last_persisted_index);

        assert_eq!(result, expected);
        assert_eq!(follower.log.commit_index, leader_commit);
        assert_eq!(follower.state_machine.data, HashMap::from([(4, 102)]));
        assert_timeout_reset(&follower);
    }


    #[test]
    fn test_handle_rpc_request_invalid_append_entry() {
        let state_machine_data = HashMap::from([(1, 102)]);
        let mut follower = follower!(
            term=44,
            log.commit_index=3,
            state_machine=StateMachine::from(state_machine_data.clone())
        );
        
        let term = 44;
        let prev_log_index = 5;
        let prev_log_term = 42; // Wrong term
        let leader_commit = 5;

        let request = append_entry_request(term, prev_log_index, prev_log_term, leader_commit);

        let result = follower.handle_rpc_request(request);

        let expected_term = 44;
        let expected_success = false;
        let expected_last_persisted_index = 0;
        let expected = append_entry_response(expected_term, expected_success, expected_last_persisted_index);

        assert_eq!(result, expected);
        assert_eq!(follower.log.commit_index, 3);
        assert_eq!(follower.state_machine.data, state_machine_data);
        assert_timeout_reset(&follower);
    }

    #[test]
    fn test_handle_rpc_request_from_invalid_leader_append_entry() {
        let mut follower = follower!(term=44);
        
        let term = 43;
        let prev_log_index = 5;
        let prev_log_term = 43;
        let leader_commit = 5;

        let request = append_entry_request(term, prev_log_index, prev_log_term, leader_commit);

        let result = follower.handle_rpc_request(request);

        let expected_term = 44;
        let expected_success = false;
        let expected_last_persisted_index = 0;
        let expected = append_entry_response(expected_term, expected_success, expected_last_persisted_index);

        assert_eq!(result, expected);
        assert_timeout_unchanged(&follower);
    }

    #[test]
    fn test_handle_rpc_request_overwriting_append_entry() {
        let mut follower = follower!(term=44);
        
        let term = 44;
        let prev_log_index = 3; // Not the last one, following entries will be overwritten
        let prev_log_term = 41; 
        let leader_commit = 5;

        let request = append_entry_request(term, prev_log_index, prev_log_term, leader_commit);

        let result = follower.handle_rpc_request(request);

        let expected_term = 44;
        let expected_success = true;
        let expected_last_persisted_index = 6;
        let expected = append_entry_response(expected_term, expected_success, expected_last_persisted_index);

        assert_eq!(result, expected);
        assert_timeout_reset(&follower);
    }

    #[test]
    fn test_handle_rpc_request_vote_granted() {
        let mut follower = follower!(term=43, voted_for=None);
        // Candidate at higher term with a log at least as up-to-date as ours (term=43, index=5)
        let request = RpcRequest {
            from: 3,
            command: RpcCommand::RequestVote(RequestVote {
                term: 44,
                candidate_id: 3,
                last_log_term: 43,
                last_log_index: 5,
            }),
        };

        let result = follower.handle_rpc_request(request);

        assert_eq!(result, vec![Action::SendRpcResponse {
            to: 3,
            response: RpcResponse {
                from: 2,
                command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                    term: 44,
                    vote_granted: true,
                }),
            },
        }]);
        assert_eq!(follower.voted_for, Some(3));
        assert_eq!(follower.term, 44);
        assert_timeout_reset(&follower);
    }

    #[test]
    fn test_handle_rpc_request_vote_denied() {
        let mut follower = follower!(term=43, voted_for=Some(1));
        // Candidate at higher term with a log at least as up-to-date as ours (term=43, index=5)
        let request = RpcRequest {
            from: 3,
            command: RpcCommand::RequestVote(RequestVote {
                term: 43,
                candidate_id: 3,
                last_log_term: 43,
                last_log_index: 5,
            }),
        };

        let result = follower.handle_rpc_request(request);

        assert_eq!(result, vec![Action::SendRpcResponse {
            to: 3,
            response: RpcResponse {
                from: 2,
                command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                    term: 43,
                    vote_granted: false,
                }),
            },
        }]);
        assert_eq!(follower.voted_for, Some(1));
        assert_eq!(follower.term, 43);
        assert_timeout_unchanged(&follower);
    }

    #[test]
    fn test_handle_heartbeat_tick_with_remaining_ticks() {
        let mut follower = follower!(role.timeout_ticks=3);

        let result = follower.handle_heartbeat_tick();

        assert_eq!(result, vec![]);
        assert_eq!(follower.role.timeout_ticks, 2);
    }

    #[test]
    fn test_handle_heartbeat_tick_with_timeout() {
        let mut follower = follower!(role.timeout_ticks=1);

        let result = follower.handle_heartbeat_tick();

        assert_eq!(result, vec![Action::BecomeCandidate]);
    }

    #[test]
    fn test_handle_client_request() {
        let mut follower = follower!(role.leader_id=Some(1));
        let request_id = 1234;

        let request = ClientRequest { 
            request_id, 
            request: ClientRequestCommand::UpsertValue(UpsertValue { key: 1, value: 102 })
        };

        let result = follower.handle_client_request(request);

        let expected = vec![Action::SendClientResponse { peer_id: 2, term: 43, request_id, success: false, value: None, leader_id: Some(1) }];

        assert_eq!(result, expected);
    }

    #[test]
    fn test_handle_join_cluster_request() {
        let mut follower = follower!(role.leader_id=Some(1));

        let request = JoinClusterRequest { id: 5 };

        let result = follower.handle_join_cluster_request(request);

        let expected = vec![Action::SendJoinClusterResponse { to: 5, response: JoinClusterResponse { id: 2, success: false, leader_id: Some(1) } }];

        assert_eq!(result, expected);
    }
}


