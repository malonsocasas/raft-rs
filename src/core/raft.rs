use std::fmt::Display;
use std::mem::{self, MaybeUninit, take};
use std::ptr;

use crate::core::candidate::{self, Candidate};
use crate::core::configuration::ConsensusConfiguration;
use crate::core::data::{
    Action, Command, ConfigurationCommand, Event, JoinClusterRequest, LogEntry, LogIndex, PeerId, RequestVote, Term
};
use crate::core::log::Log;
use crate::core::state_machine::StateMachine;
use crate::core::{follower::Follower, leader::Leader};


#[derive(Debug)]
pub enum Node {
    Follower(Raft<Follower>),
    Leader(Raft<Leader>),
    Candidate(Raft<Candidate>),
    Joining(Raft<Joining>)
}


impl Node {

    pub fn process_event(&mut self, event: Event) -> Vec<Action> {
        match self {
            Node::Follower(follower) => follower.process_event(event),
            Node::Leader(leader)       => leader.process_event(event),
            Node::Candidate(candidate) => candidate.process_event(event),
            Node::Joining(joining) => joining.process_event(event)
        }
    }

    pub fn new_joining_node(node_id: PeerId) -> Node {
        Node::Joining(Raft::new_joining(node_id))
    }

    fn apply_transition<T>(&mut self, node_transition: T) where T: FnOnce(Node) -> Node {
        // Joining state used as a temporary placeholder during transition
        let taken = mem::replace(self, Node::new_joining_node(0));
        *self = node_transition(taken)
    }

    pub fn become_leader(&mut self) -> Vec<Action> {
        self.apply_transition(|node| match node {
            Node::Follower(raft) => Node::Leader(raft.switch_role(Leader::new())),
            Node::Leader(raft) => Node::Leader(raft),
            Node::Candidate(raft) => Node::Leader(raft.switch_role(Leader::new())),
            Node::Joining(raft) => Node::Leader(raft.switch_role(Leader::new())),
        }); 
        let Node::Leader(raft) = self else {
            panic!("Impossible");
        };
        raft.start_term()
    }

    pub fn become_follower(&mut self, leader_id: Option<PeerId>) {
        self.apply_transition(|node| match node {
            Node::Follower(raft) => Node::Follower(raft),
            Node::Leader(raft) => Node::Follower(raft.switch_role(Follower::new(leader_id))),
            Node::Candidate(raft) => Node::Follower(raft.switch_role(Follower::new(leader_id))),
            Node::Joining(raft) => Node::Follower(raft.switch_role(Follower::new(leader_id)))
        });
    }

    pub fn become_candidate(&mut self) -> Vec<Action> {
        self.apply_transition(|node| match node {
            Node::Follower(raft) => Node::Candidate(raft.switch_role(Candidate::new())),
            Node::Leader(raft) => Node::Candidate(raft.switch_role(Candidate::new())),
            Node::Candidate(raft) => Node::Candidate(raft),
            Node::Joining(_) => panic!("Joining node cannot become candidate"),
        });
        let Node::Candidate(raft) = self else {
            panic!("Joining node cannot become candidate");
        };
        raft.start_election()
    }

}

#[derive(Debug)]
pub struct Raft<R> {
    pub(crate) id: PeerId,
    pub(crate) term: Term,
    pub(crate) configuration: ConsensusConfiguration,
    pub(crate) log: Log,
    pub(crate) state_machine: StateMachine,
    pub(crate) voted_for: Option<PeerId>,
    pub(crate) role: R,
}

impl<R> Raft<R> {
    pub fn new(id: PeerId, role: R) -> Raft<R> {
        Self { 
            id, 
            term: 0, 
            configuration: ConsensusConfiguration::single_node(id), 
            log: Log::new(), 
            state_machine: StateMachine::new(), 
            role,
            voted_for: None,
        }
    }

    pub fn grant_vote(&mut self, request_vote: &RequestVote) -> bool {
        if request_vote.term < self.term {
            return false
        }
        if request_vote.term > self.term {
            self.term = request_vote.term;
            self.voted_for = None;
        }
        if self.voted_for.is_none() 
        && (!self.log.is_more_up_to_date_than(request_vote.last_log_term, request_vote.last_log_index))
        {
            self.voted_for = Some(request_vote.candidate_id);
            true
        } else { false }
    }

    pub fn process_new_log_entries(&mut self, starting_index: Option<LogIndex>, log_entries: Vec<LogEntry>) -> Vec<LogIndex> {
        let starting_index = starting_index.unwrap_or(self.log.last_index() + 1);
        let old_last_index = self.log.last_index();
        let indices = self.log.replace_or_append_entries(starting_index, &log_entries).unwrap();
        for (i, log_entry) in log_entries.iter().enumerate() {
            let entry_index = starting_index + i as LogIndex;
            // Don't apply ConfigurationCommand twice
            if entry_index > old_last_index {
                if let Command::ConfigurationCommand(configuration_command) = &log_entry.command {
                    self.configuration.apply_command(configuration_command);
                }
            }
        }
        indices
    }

    pub fn switch_role<R2>(self, new_role: R2) -> Raft<R2> {
        Raft { 
            id: self.id, 
            term: self.term, 
            configuration: self.configuration, 
            log: self.log, 
            state_machine: self.state_machine, 
            role: new_role,
            voted_for: self.voted_for, 
        }
    }
}

#[derive(Debug)]
pub struct Joining {}

impl Raft<Joining> {
    pub fn new_joining(id: PeerId) -> Raft<Joining> {
        Raft::new(id, Joining {})
    }

    pub fn process_event(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::JoinClusterResponse(join_cluster_response) => {
                let leader_id = join_cluster_response.leader_id;
                let Some(leader_id) = leader_id else {
                    panic!("Unable to identify a leader to connect to");
                };
                if !join_cluster_response.success {
                    vec![Action::SendJoinClusterRequest{ to: leader_id, request:  JoinClusterRequest { id: self.id }}]
                } else {
                    vec![Action::BecomeFollower{leader_id: Some(leader_id)}]
                }
            },
            Event::JoinClusterInitiated(contact_node) => {
                vec![Action::SendJoinClusterRequest{ to: contact_node, request:  JoinClusterRequest { id: self.id }}]
            },
            Event::HeartbeatTick => vec![],
            _ => panic!("Joining node can only handle join related events: {:?}", event)
        }
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::configuration::ConsensusConfiguration;
    use crate::core::data::{AddJointConfiguration, AddSingleConfiguration, Command, ConfigurationCommand, RequestVote, StateMachineCommand, UpsertValue};
    use std::collections::HashSet;

    fn entry(term: Term) -> LogEntry {
        LogEntry {
            term,
            command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 1 })),
        }
    }

    fn node(term: Term, voted_for: Option<PeerId>, log_terms: &[Term]) -> Raft<Joining> {
        let mut raft = Raft::new_joining(1);
        raft.term = term;
        raft.voted_for = voted_for;
        raft.log.replace_or_append_entries(1, &log_terms.iter().map(|&t| entry(t)).collect::<Vec<_>>()).unwrap();
        raft
    }

    #[test]
    fn grant_vote_rejects_lower_term() {
        let mut raft = node(10, None, &[10]);
        assert!(!raft.grant_vote(&RequestVote { term: 9, candidate_id: 2, last_log_term: 10, last_log_index: 1 }));
        assert_eq!(raft.term, 10);
        assert_eq!(raft.voted_for, None);
    }

    #[test]
    fn grant_vote_grants_same_term_when_not_voted_and_log_up_to_date() {
        let mut raft = node(5, None, &[5]);
        assert!(raft.grant_vote(&RequestVote { term: 5, candidate_id: 2, last_log_term: 5, last_log_index: 1 }));
        assert_eq!(raft.voted_for, Some(2));
    }

    #[test]
    fn grant_vote_rejects_same_term_when_already_voted() {
        let mut raft = node(5, Some(3), &[5]);
        assert!(!raft.grant_vote(&RequestVote { term: 5, candidate_id: 2, last_log_term: 5, last_log_index: 1 }));
        assert_eq!(raft.voted_for, Some(3)); // unchanged
    }

    #[test]
    fn grant_vote_rejects_when_our_log_is_more_up_to_date() {
        // our log: term=10 at index 2 — candidate only has term=5 at index 1
        let mut raft = node(10, None, &[5, 10]);
        assert!(!raft.grant_vote(&RequestVote { term: 10, candidate_id: 2, last_log_term: 5, last_log_index: 1 }));
        assert_eq!(raft.voted_for, None);
    }

    #[test]
    fn grant_vote_higher_term_grants_when_log_up_to_date() {
        // previously voted for 3 at term 5; new candidate at term 6 with equal log
        let mut raft = node(5, Some(3), &[5]);
        assert!(raft.grant_vote(&RequestVote { term: 6, candidate_id: 2, last_log_term: 5, last_log_index: 1 }));
        assert_eq!(raft.voted_for, Some(2));
        assert_eq!(raft.term, 6);
    }

    #[test]
    fn grant_vote_higher_term_rejects_when_log_outdated() {
        // our log: term=10 index=2; candidate at higher node term but stale log
        let mut raft = node(5, None, &[5, 10]);
        assert!(!raft.grant_vote(&RequestVote { term: 6, candidate_id: 2, last_log_term: 10, last_log_index: 1 }));
        assert_eq!(raft.voted_for, None);
    }

    #[test]
    fn grant_vote_higher_term_rejects_when_log_outdated_and_wipes_out_previous_vote() {
        // our log: term=10 index=2; candidate at higher node term but stale log
        let mut raft = node(5, Some(3), &[5, 10]);
        assert!(!raft.grant_vote(&RequestVote { term: 6, candidate_id: 2, last_log_term: 10, last_log_index: 1 }));
        assert_eq!(raft.voted_for, None);
    }

    fn sm_entry(term: Term) -> LogEntry {
        LogEntry { term, command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 1 })) }
    }

    fn joint_config_entry(term: Term, old_peers: Vec<PeerId>, new_peers: Vec<PeerId>) -> LogEntry {
        LogEntry { term, command: Command::ConfigurationCommand(ConfigurationCommand::AddJointConfiguration(AddJointConfiguration { old_peers, new_peers })) }
    }

    fn single_config_entry(term: Term, peers: Vec<PeerId>) -> LogEntry {
        LogEntry { term, command: Command::ConfigurationCommand(ConfigurationCommand::AddSingleConfiguration(AddSingleConfiguration { peers })) }
    }

    fn raft_with_peers(node_id: PeerId, peers: Vec<PeerId>) -> Raft<Joining> {
        let mut raft = Raft::new_joining(node_id);
        raft.configuration = ConsensusConfiguration::single_configuration(node_id, HashSet::from_iter(peers));
        raft
    }

    #[test]
    fn process_new_log_entries_appends_and_returns_indices() {
        let mut raft = Raft::new_joining(1);
        let indices = raft.process_new_log_entries(Some(1), vec![sm_entry(1), sm_entry(1)]);
        assert_eq!(indices, vec![1, 2]);
        assert_eq!(raft.log.last_index(), 2);
    }

    #[test]
    fn process_new_log_entries_none_starting_index_appends_after_last() {
        let mut raft = Raft::new_joining(1);
        raft.process_new_log_entries(Some(1), vec![sm_entry(1), sm_entry(1)]);
        let indices = raft.process_new_log_entries(None, vec![sm_entry(2)]);
        assert_eq!(indices, vec![3]);
        assert_eq!(raft.log.last_index(), 3);
    }

    #[test]
    fn process_new_log_entries_applies_joint_configuration_for_new_entry() {
        let mut raft = raft_with_peers(1, vec![1, 2, 3]);
        raft.process_new_log_entries(Some(1), vec![joint_config_entry(1, vec![1, 2, 3], vec![1, 2, 3, 4])]);
        let peers: HashSet<PeerId> = HashSet::from_iter(raft.configuration.peers());
        assert!(peers.contains(&4));
    }

    #[test]
    fn process_new_log_entries_retransmission_does_not_reapply_joint_configuration() {
        // Bug scenario: leader retransmits AddJointConfiguration on next heartbeat.
        // The second call must not panic with "Already in joint configuration".
        let mut raft = raft_with_peers(1, vec![1, 2, 3]);
        let entries = vec![joint_config_entry(1, vec![1, 2, 3], vec![1, 2, 3, 4])];
        raft.process_new_log_entries(Some(1), entries.clone());
        raft.process_new_log_entries(Some(1), entries); // retransmission — must not panic
        let peers: HashSet<PeerId> = HashSet::from_iter(raft.configuration.peers());
        assert!(peers.contains(&4));
    }

    #[test]
    fn process_new_log_entries_applies_config_only_for_genuinely_new_entries() {
        // Indices 1-2 already in log; index 3 (joint config) is new — only index 3 must be applied.
        let mut raft = raft_with_peers(1, vec![1, 2, 3]);
        raft.process_new_log_entries(Some(1), vec![sm_entry(1), sm_entry(1)]);
        let entries = vec![
            sm_entry(1),                                                               // index 1 — already exists
            sm_entry(1),                                                               // index 2 — already exists
            joint_config_entry(1, vec![1, 2, 3], vec![1, 2, 3, 4]),                   // index 3 — new
        ];
        raft.process_new_log_entries(Some(1), entries);
        let peers: HashSet<PeerId> = HashSet::from_iter(raft.configuration.peers());
        assert!(peers.contains(&4));
    }

    #[test]
    fn process_new_log_entries_applies_single_configuration_after_joint() {
        let mut raft = raft_with_peers(1, vec![1, 2, 3]);
        raft.process_new_log_entries(Some(1), vec![joint_config_entry(1, vec![1, 2, 3], vec![1, 2, 3, 4])]);
        raft.process_new_log_entries(Some(2), vec![single_config_entry(1, vec![1, 2, 3, 4])]);
        let peers: HashSet<PeerId> = HashSet::from_iter(raft.configuration.peers());
        assert_eq!(peers, HashSet::from([1, 2, 3, 4]));
    }
}
