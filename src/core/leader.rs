use std::{cmp::max, collections::HashMap};

use crate::{core::{configuration::ConsensusConfiguration, data::{Action, AddSingleConfiguration, AppendEntry, AppendEntryResponse, ClientRequest, ClientRequestCommand, Command, ConfigurationCommand, Event, GetValue, JoinClusterRequest, JoinClusterResponse, LogEntry, LogIndex, PeerId, RequestId, RequestVoteResponse, RpcCommand, RpcCommandResponse, RpcRequest, RpcResponse, Term}, follower::Follower, leader, log::Log, raft::{self, Raft}, state_machine::StateMachine}, error::RaftError};

const HEARTBEAT_INTERVAL_TICKS: u8 = 10;

#[derive(Debug)]
pub(crate) struct Leader {
    next_index: HashMap<PeerId, LogIndex>,
    match_index: HashMap<PeerId, LogIndex>,
    client_inflight_requests: HashMap<LogIndex, RequestId>,
    heartbeat_countdown: u8
}

impl Leader {
    pub fn new() -> Self {
        Self { 
            next_index: HashMap::new(), 
            match_index: HashMap::new(), 
            client_inflight_requests: HashMap::new(), 
            heartbeat_countdown: 1 
        }
    }

    pub fn add_peer(&mut self, peer_id: PeerId) {
        self.next_index.insert(peer_id, 1);
        self.match_index.insert(peer_id, 0);
    }

    pub fn decrement_next_index(&mut self, peer_id: PeerId) {
        let index = self.next_index.get_mut(&peer_id).unwrap();
        *index = max(*index - 1, 1);
    }
} 

impl Raft<Leader> {
    
    pub fn start_term(&mut self) -> Vec<Action> {
        let last_log_index = self.log.last_index();
        for peer in self.configuration.other_peers() {
            self.role.next_index.insert(peer, last_log_index + 1);
            self.role.match_index.insert(peer, 0);
        }
        self.broadcast_missing_entries()
    }
    
    pub fn process_event(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::ClientRequest(client_request) => self.handle_client_request(client_request),
            Event::RpcRequest (rpc_request) => self.handle_rpc_request(rpc_request),
            Event::RpcResponse(rpc_response) => self.handle_rpc_response(rpc_response),
            Event::JoinClusterRequest(join_cluster_request) => self.handle_join_cluster_request(join_cluster_request),
            Event::HeartbeatTick => self.handle_heartbeat_tick(),
            Event::JoinClusterResponse(join_cluster_response) => {
                eprintln!("Leader should not try to join cluster");
                vec![]
            }
            Event::JoinClusterInitiated(_) => panic!("Leader cannot join cluster"),
        }
    }

    fn handle_heartbeat_tick(&mut self) -> Vec<Action> {
        self.role.heartbeat_countdown -= 1;
        if self.role.heartbeat_countdown == 0 {
            println!("--- HEARTBEAT: LEADER");
            println!("Data: {:?}", self.state_machine.data);
            self.role.heartbeat_countdown = HEARTBEAT_INTERVAL_TICKS;
            return self.broadcast_missing_entries()
        } 
        vec![]
    }

    fn handle_join_cluster_request(&mut self, request: JoinClusterRequest) -> Vec<Action> {
        let new_peer_id = request.id;
        let mut actions = vec![Action::SendJoinClusterResponse { to: new_peer_id, response: JoinClusterResponse {
            id: self.id,
            success: true,
            leader_id: Some(self.id)
        }}]; 

        let new_log_entry = self.build_joint_configuration_entry(new_peer_id);
        self.role.add_peer(new_peer_id);
        self.process_new_log_entries(None, vec![new_log_entry.clone()]);
        actions.extend(self.broadcast_missing_entries());
        actions
    }

    fn apply_log_entry(&mut self, log_entry: &LogEntry) -> Vec<Action> {
        let mut actions: Vec<Action> = Vec::new();
        match &log_entry.command {
            Command::StateMachineCommand(command) => self.state_machine.apply_command(command),
            Command::ConfigurationCommand(ConfigurationCommand::AddJointConfiguration(_)) => {
                let new_log_entry = self.build_single_configuration_entry();
                self.process_new_log_entries(None, vec![new_log_entry.clone()]);
                actions.extend(self.broadcast_missing_entries());
            },
            _ => ()
        };
        actions
    }

    fn build_single_configuration_entry(&self) -> LogEntry {
        LogEntry { 
            term: self.term, 
            command: Command::ConfigurationCommand(self.configuration.single_configuration_command())
        }
    }

    fn build_joint_configuration_entry(&self, peer_id: PeerId) -> LogEntry {
        LogEntry { 
            term: self.term, 
            command: Command::ConfigurationCommand(self.configuration.add_peer_command(peer_id))
        }
    }

    fn update_commit_index(&mut self) -> Vec<Action> {
        let new_commit_index = self.configuration.majority_commit_index(&self.role.match_index, self.log.last_index());
        let current_commit_index = self.log.commit_index;
        if new_commit_index == 0 || self.log.entry_at(new_commit_index).unwrap().term < self.term {
            // Committing entries from previous terms is not safe as long as no entry from current term is comitted 
            // See: "5.4.2 Committing entries from previous terms" from Raft paper
            return vec![];
        }
        let mut actions = Vec::new();
        self.log.set_commit_index(new_commit_index);
        for index in (current_commit_index + 1) .. (new_commit_index + 1) {
            let log_entry = self.log.entry_at(index).unwrap().clone();
            actions.extend(self.apply_log_entry(&log_entry));
            if let Some(request_id) = self.role.client_inflight_requests.get(&index) {
                actions.push(Action::SendClientResponse { peer_id: self.id, term: self.term, request_id: *request_id, success: true, value: None, leader_id: Some(self.id) });
            }
        };
        actions
    }

    fn update_peer_indices(&mut self, peer_id: &PeerId, new_index: &LogIndex) {
        *self.role.match_index.get_mut(peer_id).unwrap() = *new_index;
        *self.role.next_index.get_mut(peer_id).unwrap() = *self.role.match_index.get(peer_id).unwrap() + 1;
    }

    fn handle_rpc_response(&mut self, rpc_response: RpcResponse) -> Vec<Action> {
        let append_entry_response = match rpc_response.command_response {
            RpcCommandResponse::AppendEntryResponse(append_entry_response) => append_entry_response,
            RpcCommandResponse::RequestVoteResponse(request_vote_response) => todo!(),
        };
        if !append_entry_response.success {
            let peer_id = rpc_response.from;
            self.role.decrement_next_index(peer_id);
            return self.send_missing_entries(peer_id);
        }
        let peer_id = rpc_response.from;
        self.update_peer_indices(&peer_id, &append_entry_response.last_persisted_index);
        self.update_commit_index()
    }

    fn handle_client_request(&mut self, client_request: ClientRequest) -> Vec<Action> {
        match client_request.request {
            ClientRequestCommand::Ping(request_id) => vec![Action::SendClientResponse { 
                peer_id: self.id,
                term: self.term,
                request_id: request_id, 
                success: true,
                value: None ,
                leader_id: Some(self.id)
            }],
            ClientRequestCommand::GetValue(GetValue { key }) => {
                let value = self.state_machine.get(key);
                vec![Action::SendClientResponse { 
                    peer_id: self.id,
                    term: self.term,
                    request_id: client_request.request_id, 
                    success: value.is_some(),
                    value: value ,
                    leader_id: Some(self.id)
                }]
            },
            _ => {
                let request_id = client_request.request_id;
                let log_entry = self.build_log_entry(client_request);
                let log_index = self.process_new_log_entries(None, vec![log_entry.clone()])[0];
                self.role.client_inflight_requests.insert(log_index, request_id);
                self.broadcast_missing_entries()
            }
        } 
    }

    fn handle_rpc_request(&mut self, request: RpcRequest) -> Vec<Action> {
        match request.command {
            RpcCommand::AppendEntry(append_entry) => {
                if append_entry.term < self.term {
                    return vec![Action::SendRpcResponse { to: request.from, response: RpcResponse { 
                        from: self.id, 
                        command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse { 
                            term: self.term, 
                            peer_id: request.from, 
                            success: false, 
                            last_persisted_index: self.log.last_index()
                        })}}]
                }
                else if append_entry.term > self.term {
                    self.term = append_entry.term;
                    return vec![Action::BecomeFollower { leader_id: Some(append_entry.leader_id) }];
                    // Right now: ignore AppendEntry, the node as follower will recover it at the next heartbeat
                } else {
                    eprintln!("Unexpected state: leader received AppendEntry with same term from other leader");
                    vec![]
                }
            },
            RpcCommand::RequestVote(request_vote) => {
                if request_vote.term < self.term {
                    return vec![Action::SendRpcResponse { to: request.from, response: RpcResponse { 
                        from: self.id, 
                        command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                            term: self.term,
                            vote_granted: false
                        })}}]
                }
                else if request_vote.term > self.term {
                    self.term = request_vote.term;
                    return vec![Action::BecomeFollower { leader_id: None }];
                    // Right now: ignore AppendEntry, the node as follower will recover it at the next heartbeat
                } else {
                    eprintln!("Unexpected state: leader received AppendEntry with same term from other leader");
                    vec![]
                }
            },
        }
    }

    fn build_log_entry(&self, client_request: ClientRequest) -> LogEntry {
        LogEntry { 
            term: self.term, 
            command: client_request.request.into()
        }
    }

    fn send_missing_entries(&mut self, peer_id: PeerId) -> Vec<Action> {
        let prev_log_index = self.prev_log_index(peer_id);
        let entries = self.log.entries_from(prev_log_index + 1);
        let append_entry = AppendEntry {
            term: self.term,
            leader_id: self.id,
            prev_log_index: self.prev_log_index(peer_id),
            prev_log_term: self.prev_log_term(peer_id),
            entries: entries.iter().cloned().collect(),
            leader_commit: self.log.commit_index,
        };
        vec![Action::SendRpcRequest { 
            to: peer_id, 
            request: RpcRequest { 
                from: self.id, 
                command: RpcCommand::AppendEntry(append_entry),
        }}]
    }

    fn broadcast_missing_entries(&mut self) -> Vec<Action> {
        let mut actions = Vec::new();
        let all_other_peers = self.configuration.other_peers();
        if all_other_peers.is_empty() {
            // Leader is alone and should not wait for peer response to update commit index
            return self.update_commit_index()
        }
        for peer_id in all_other_peers {
            actions.extend(self.send_missing_entries(peer_id));
        }
        actions
    }

    fn prev_log_index(&self, peer_id: PeerId) -> LogIndex {
        self.role.next_index[&peer_id] - 1
    }

    fn prev_log_term(&self, peer_id: PeerId) -> Term {
        let prev_log_index = self.prev_log_index(peer_id);
        self.log.entry_at(prev_log_index).map(|log| log.term).unwrap_or(0)
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::data::{
        Action, AddJointConfiguration, AppendEntryResponse, ClientRequest, ClientRequestCommand, Command, Event, Key, LogEntry, RequestVote, RequestVoteResponse, RpcCommand, RpcRequest, StateMachineCommand, UpsertValue, Value
    };
    use crate::core::configuration::{self, ConsensusConfiguration};
    use crate::core::leader::Leader;
    use crate::core::log::Log;
    use crate::core::raft::Raft;
    use crate::core::state_machine;
    use std::collections::{HashMap, HashSet};
    use std::ops::{Range, RangeBounds};
    use std::panic;
    use std::slice::SliceIndex;
    use pretty_assertions::assert_eq;

    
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

    macro_rules! leader {
        // Extra attributes given as key = value pairs
        ($( $field:ident $(. $field2:ident)? = $val:expr ),+ $(,)?) => {{
            let mut leader_instance = default_leader();
            $(
                leader_instance.$field$(.$field2)? = $val;
            )+
            leader_instance
        }};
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

    fn default_leader() -> Raft<Leader> {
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
            id: 1,
            term,
            configuration,
            log: log,
            state_machine: state_machine(commit_index),
            role: Leader {
                next_index: HashMap::from_iter([(2, 2), (3, 4)]),
                match_index: HashMap::from_iter([(2, 1), (3, 3)]),
                client_inflight_requests: HashMap::new(),
                heartbeat_countdown: HEARTBEAT_INTERVAL_TICKS,
            },
            voted_for: None,
        };

        raft
    } 


    #[test]
    fn test_start_term() {
        let mut leader = leader!(term=44);

        let actions = leader.start_term();

        let expected_next_index = HashMap::from([
            (2, 6),
            (3, 6),
        ]);
        let expected_match_index = HashMap::from([
            (2, 0),
            (3, 0),
        ]);

        assert_eq!(leader.role.next_index, expected_next_index);
        assert_eq!(leader.role.match_index, expected_match_index);

        let expected_actions = [2, 3].map(|peer_id| {
            Action::SendRpcRequest { to: peer_id, request: RpcRequest { 
                from: 1, 
                command: RpcCommand::AppendEntry(AppendEntry { 
                    term: 44, 
                    leader_id: 1, 
                    prev_log_index: 5, 
                    prev_log_term: 43, 
                    entries: vec![], 
                    leader_commit: 5
                })
            }}
        });

        assert_eq!(sorted(actions), expected_actions);

    }

    #[test]
    fn test_handle_rpc_request_append_entry_lower_term() {
        let mut leader = leader!(term=43);
        let request = RpcRequest {
            from: 2,
            command: RpcCommand::AppendEntry(AppendEntry { 
                term: 42, 
                leader_id: 2, 
                prev_log_index: 3, 
                prev_log_term: 41, 
                entries: vec![], 
                leader_commit: 4
            }),
        };

        let actions = leader.handle_rpc_request(request);

        let expected_actions = vec![Action::SendRpcResponse { 
            to: 2, 
            response: RpcResponse { 
                from: 1, 
                command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse { 
                    term: 43, 
                    peer_id: 2, 
                    success: false, 
                    last_persisted_index: 5
                })
            } 
        }];

        assert_eq!(actions, expected_actions);
    }


    #[test]
    fn test_handle_rpc_request_append_entry_greater_term() {
        let mut leader = leader!(term=43);
        let request = RpcRequest {
            from: 2,
            command: RpcCommand::AppendEntry(AppendEntry { 
                term: 44, 
                leader_id: 2, 
                prev_log_index: 5, 
                prev_log_term: 43, 
                entries: vec![], 
                leader_commit: 6
            }),
        };

        let actions = leader.handle_rpc_request(request);

        let expected_actions = vec![Action::BecomeFollower { leader_id: Some(2) }];

        assert_eq!(actions, expected_actions);
        assert_eq!(leader.term, 44);
    }


    #[test]
    fn test_handle_rpc_request_vote_lower_term() {
        let mut leader = leader!(term=43);
        let request = RpcRequest {
            from: 2,
            command: RpcCommand::RequestVote(RequestVote { 
                term: 42,
                candidate_id: 2,
                last_log_index: 100,
                last_log_term: 42, 
            }),
        };

        let actions = leader.handle_rpc_request(request);

        let expected_actions = vec![Action::SendRpcResponse { 
            to: 2, 
            response: RpcResponse { 
                from: 1, 
                command_response: RpcCommandResponse::RequestVoteResponse(RequestVoteResponse {
                    term: 43, 
                    vote_granted: false
                })
            } 
        }];

        assert_eq!(actions, expected_actions);
    }


    #[test]
    fn test_handle_rpc_request_vote_greater_term() {
        let mut leader = leader!(term=43);
        let request = RpcRequest {
            from: 2,
            command: RpcCommand::RequestVote(RequestVote { 
                term: 44,
                candidate_id: 2,
                last_log_index: 100,
                last_log_term: 44, 
            }),
        };

        let actions = leader.handle_rpc_request(request);

        let expected_actions = vec![Action::BecomeFollower { leader_id: None }];

        assert_eq!(actions, expected_actions);
        assert_eq!(leader.term, 44);
    }


    #[test]
    fn test_handle_client_request_upsert_value() {
        let mut leader = leader!(term=44, log.commit_index=0);
        
        let request_id = 99;
        let key = 1;
        let value = 111;

        let client_request = ClientRequest {
            request_id,
            request: ClientRequestCommand::UpsertValue(UpsertValue {
                key: key, value: value
            })
        };

        let actions = leader.handle_client_request(client_request);

        assert_eq!(leader.role.client_inflight_requests, HashMap::from([(6, request_id)]));
        assert!(actions.len() == leader.configuration.other_peers().len());

        // Check actions are SendRpcRequest with correct Event type
        let expected_log_entries_1 = vec![
            upsert(41, UpsertValue { key: 1, value: 101 }),
            upsert(41, UpsertValue { key: 1, value: 102 }),
            upsert(42, UpsertValue { key: 2, value: 200 }),
            upsert(43, UpsertValue { key: 2, value: 201 }),
            upsert(44, UpsertValue { key: 1, value: 111 }),
        ];
        let expected_log_entries_2 = vec![
            upsert(42, UpsertValue { key: 2, value: 200 }),
            upsert(43, UpsertValue { key: 2, value: 201 }),
            upsert(44, UpsertValue { key: 1, value: 111 }),
        ];
        
        let action_1 = Action::SendRpcRequest {
            to: 2,
            request: RpcRequest{
                from: 1,
                command: RpcCommand::AppendEntry(AppendEntry { 
                    term: 44, 
                    leader_id: 1, 
                    prev_log_index: 1, 
                    prev_log_term: 40, 
                    entries: expected_log_entries_1, 
                    leader_commit: 0
                }),
        }};
        let action_2 = Action::SendRpcRequest {
            to: 3,
            request: RpcRequest{
                from: 1,
                command: RpcCommand::AppendEntry(AppendEntry { 
                    term: 44, 
                    leader_id: 1, 
                    prev_log_index: 3, 
                    prev_log_term: 41, 
                    entries: expected_log_entries_2, 
                    leader_commit: 0
                }),
        }};
        
        assert_eq!(sorted(actions), vec![action_1, action_2]);
    }


    #[test]
    fn test_handle_rpc_response_upsert_value() {
        let next_index = HashMap::from_iter([(2, 1), (3, 1)]);
        let match_index = HashMap::from_iter([(2, 0), (3, 0)]);
        
        let mut leader = leader!(
            term=42, 
            role.next_index=next_index, 
            role.match_index=match_index,
            log.commit_index=0
        );

        let response = RpcResponse {
            from: 3,
            command_response:RpcCommandResponse::AppendEntryResponse(AppendEntryResponse {
                peer_id: 3,
                success: true,
                term: 42,
                last_persisted_index: 4,
            }),
        };


        let actions = leader.handle_rpc_response(response);
        
        assert!(leader.role.client_inflight_requests.is_empty());
        assert!(actions.is_empty());

        assert_eq!(leader.role.next_index, HashMap::from_iter([(2, 1), (3, 5)]));
        assert_eq!(leader.role.match_index, HashMap::from_iter([(2, 0), (3, 4)]));

        assert_eq!(leader.log.commit_index, 4);
        assert_eq!(leader.state_machine.data, HashMap::from_iter([
            (1, 102),
            (2, 200)
        ]));
    }

    #[test]
    fn test_handle_rpc_response_add_joint_configuration() {
        let old_peers = vec![1];
        let new_peers = vec![1, 2];
        
        let configuration = ConsensusConfiguration::joint_configuration(1, 
            HashSet::from_iter(old_peers.clone()), 
            HashSet::from_iter(new_peers.clone()), 
        );
        let log = Log { 
            entries: vec![
                LogEntry{ term: 40, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 100 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 101 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 102 })) },
                LogEntry{ term: 41, command: Command::ConfigurationCommand(ConfigurationCommand::AddJointConfiguration(AddJointConfiguration{ 
                    old_peers, new_peers: new_peers.clone() })) 
                },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 200 })) },
                LogEntry{ term: 42, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 201 })) },
            ], 
            commit_index: 3
        };

        let next_index = HashMap::from_iter([(2, 1)]);
        let match_index =  HashMap::from_iter([(2, 0)]);
        let state_machine = StateMachine{ data: HashMap::from([(1, 102)])};

        let mut leader = leader!(
            term=42,
            log=log,
            configuration=configuration,
            role.next_index=next_index,
            role.match_index=match_index,
            state_machine=state_machine
        );
        
        let response = RpcResponse {
            from: 2,
            command_response:RpcCommandResponse::AppendEntryResponse(AppendEntryResponse {
                peer_id: 2,
                success: true,
                term: 42,
                last_persisted_index: 5,
            }),
        };
        
        let actions = leader.handle_rpc_response(response);
        
        assert!(leader.role.client_inflight_requests.is_empty());

        assert_eq!(leader.role.next_index, HashMap::from_iter([(2, 6)]));
        assert_eq!(leader.role.match_index, HashMap::from_iter([(2, 5)]));

        assert_eq!(leader.log.commit_index, 5);
        assert_eq!(leader.state_machine.data, HashMap::from_iter([
            (1, 102),
            (2, 200)
        ]));


        let expected_action = vec![Action::SendRpcRequest {
            to: 2,
            request: RpcRequest{
                from: 1,
                command: RpcCommand::AppendEntry(AppendEntry { 
                    term: 42, 
                    leader_id: 1, 
                    prev_log_index: 5, 
                    prev_log_term: 41, 
                    entries: vec![
                        LogEntry{ term: 42, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 201 })) },
                        LogEntry { 
                        term: 42, 
                        command: Command::ConfigurationCommand(
                            ConfigurationCommand::AddSingleConfiguration(AddSingleConfiguration { peers: vec![1, 2] })
                        )
                    }], 
                    leader_commit: 5
                }),
        }}];

        assert_eq!(sorted(actions), expected_action);
    }

    #[test]
    fn test_handle_rpc_response_add_single_configuration() {
        let new_peers = vec![1, 2];
        
        let configuration = ConsensusConfiguration::single_configuration(1, 
            HashSet::from_iter(new_peers.clone())
        );
        let log = Log { 
            entries: vec![
                LogEntry{ term: 40, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 100 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 101 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 102 })) },
                LogEntry{ term: 41, command: Command::ConfigurationCommand(ConfigurationCommand::AddSingleConfiguration(AddSingleConfiguration{ 
                    peers: new_peers.clone() })) 
                },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 200 })) },
                LogEntry{ term: 42, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 201 })) },
            ], 
            commit_index: 3
        };
        
        let mut leader = Raft {
            id: 1,
            term: 42,
            configuration,
            log: log,
            state_machine: StateMachine{ data: HashMap::from([(1, 102)])},
            voted_for: None,
            role: Leader {
                next_index: HashMap::from_iter([(2, 1)]),
                match_index: HashMap::from_iter([(2, 0)]),
                client_inflight_requests: HashMap::new(),
                heartbeat_countdown: HEARTBEAT_INTERVAL_TICKS,
            },
        };

        let response = RpcResponse {
            from: 2,
            command_response:RpcCommandResponse::AppendEntryResponse(AppendEntryResponse {
                peer_id: 2,
                success: true,
                term: 42,
                last_persisted_index: 5,
            }),
        };

        let mut actions = leader.handle_rpc_response(response);
        
        assert!(leader.role.client_inflight_requests.is_empty());

        assert_eq!(leader.role.next_index, HashMap::from_iter([(2, 6)]));
        assert_eq!(leader.role.match_index, HashMap::from_iter([(2, 5)]));

        assert_eq!(leader.log.commit_index, 5);
        assert_eq!(leader.state_machine.data, HashMap::from_iter([
            (1, 102),
            (2, 200)
        ]));

        assert!(actions.is_empty());
    }

    #[test]
    fn test_handle_rpc_response_failure() {
        let next_index = HashMap::from([
            (2, 4),
            (3, 5),
        ]);
        let mut leader = leader!(
            term=44,
            role.next_index=next_index
        );

        let response = RpcResponse {
            from: 2,
            command_response: RpcCommandResponse::AppendEntryResponse(AppendEntryResponse { 
                term: 44, 
                peer_id: 2, 
                success: false, 
                last_persisted_index: 0 
            }),
        };

        let result = leader.handle_rpc_response(response);

        assert_eq!(leader.role.next_index[&2], 3);

        let expected_actions = vec![Action::SendRpcRequest { 
            to: 2, 
            request: RpcRequest { from: 1, command: RpcCommand::AppendEntry(AppendEntry { 
                term: 44, 
                leader_id: 1, 
                prev_log_index: 2, 
                prev_log_term: 41, 
                entries: entries(2..), 
                leader_commit: leader.log.commit_index 
            })}
        }];

        assert_eq!(result, expected_actions);
    }

    #[test]
    fn test_update_commit_index_first_commit() {
        let new_peers = vec![1, 2];
        
        let configuration = ConsensusConfiguration::single_configuration(1, 
            HashSet::from([1, 2, 3])
        );
        let log = Log { 
            entries: vec![
                LogEntry{ term: 40, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 100 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 101 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 102 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 200 })) },
                LogEntry{ term: 42, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 201 })) },
            ], 
            commit_index: 0
        };
        
        let mut leader = Raft {
            id: 1,
            term: 42,
            configuration,
            log: log,
            state_machine: StateMachine::new(),
            voted_for: None,
            role: Leader {
                next_index: HashMap::from_iter([(2, 1), (3, 4)]),
                match_index: HashMap::from_iter([(2, 0), (3, 3)]),
                client_inflight_requests: HashMap::new(),
                heartbeat_countdown: HEARTBEAT_INTERVAL_TICKS,
            },
        };

        let actions = leader.update_commit_index();
        
        assert_eq!(leader.log.commit_index, 3);
        assert_eq!(leader.state_machine.data, HashMap::from_iter([
            (1, 102)
        ]));

        assert!(actions.is_empty());
    }

    #[test]
    fn test_update_commit_index_no_new_commit() {
        let new_peers = vec![1, 2];
        
        let configuration = ConsensusConfiguration::single_configuration(1, 
            HashSet::from([1, 2, 3])
        );
        let log = Log { 
            entries: vec![
                LogEntry{ term: 40, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 100 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 101 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 102 })) },
                LogEntry{ term: 41, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 200 })) },
                LogEntry{ term: 42, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 2, value: 201 })) },
            ], 
            commit_index: 3
        };
        let state_machine_data = HashMap::from_iter([
            (1, 102)
        ]);

        let mut leader = Raft {
            id: 1,
            term: 42,
            configuration,
            log: log,
            state_machine: StateMachine{ data: state_machine_data.clone()},
            voted_for: None,
            role: Leader {
                next_index: HashMap::from_iter([(2, 3), (3, 4)]),
                match_index: HashMap::from_iter([(2, 2), (3, 3)]),
                client_inflight_requests: HashMap::new(),
                heartbeat_countdown: HEARTBEAT_INTERVAL_TICKS,
            },
        };

        let actions = leader.update_commit_index();
        
        assert_eq!(leader.log.commit_index, 3);
        assert_eq!(leader.state_machine.data, state_machine_data);

        assert!(actions.is_empty());
    }


    #[test]
    fn test_update_commit_index_from_previous_term() {
        let mut leader = leader!(
            term=44,
            log.commit_index=3,
            role.match_index=HashMap::from([(2, 5), (3, 5)]) // All peers are up-to-date 
        );

        let actions = leader.update_commit_index();
        
        assert_eq!(leader.log.commit_index, 3, "Commit index should not have been updated");

        assert!(actions.is_empty());
    }
}

