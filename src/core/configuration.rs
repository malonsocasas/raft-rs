use std::{cmp::min, collections::{HashMap, HashSet}};

use crate::{core::data::{AddJointConfiguration, AddSingleConfiguration, ConfigurationCommand, LogIndex, PeerId}, error::{RaftResult, RaftError}, peer};


#[derive(Debug)]
pub enum ConsensusConfigurationMode {
    Single(HashSet<PeerId>),
    Joint(HashSet<PeerId>, HashSet<PeerId>)
}

#[derive(Debug)]
pub struct ConsensusConfiguration {
    membership: ConsensusConfigurationMode,
    node_id: PeerId
}

impl ConsensusConfiguration {
    pub fn add_peer_command(&self, new_peer: PeerId) -> ConfigurationCommand {
        ConfigurationCommand::AddJointConfiguration(
            AddJointConfiguration { 
                old_peers: self.peers(),
                new_peers: {
                    let mut peers = self.peers();
                    peers.push(new_peer);
                    peers
                }
            }
        )
    }
    
    pub fn single_configuration_command(&self) -> ConfigurationCommand {
        ConfigurationCommand::AddSingleConfiguration(
            AddSingleConfiguration { peers: self.newest_configuration().iter().copied().collect() }
        )
    }
    
    pub fn apply_command(&mut self, command: &ConfigurationCommand) {
        match command {
            ConfigurationCommand::AddJointConfiguration(add_joint_configuration) => self.transition_to_joint_configuration(add_joint_configuration.old_peers.clone(), add_joint_configuration.new_peers.clone()).unwrap(),
            ConfigurationCommand::AddSingleConfiguration(add_single_configuration) => self.transition_to_single_configuration(add_single_configuration.peers.clone()).unwrap(),
        };
    }

    pub fn has_majority(&self, voters: &HashSet<PeerId>) -> bool {
        let voting_groups = match &self.membership {
            ConsensusConfigurationMode::Single(peers) => vec![peers],
            ConsensusConfigurationMode::Joint(old_peers, new_peers) => vec![old_peers, new_peers],
        };

        for group in voting_groups {
            let votes_count = group.iter().filter(|peer| voters.contains(peer)).count();

            if votes_count <= group.len() / 2 {
                return false
            }
        };
        true
    }


    pub fn majority_commit_index(&self, matching_index: &HashMap<PeerId, LogIndex>, commit_index: LogIndex) -> LogIndex {
        let voting_groups = match &self.membership {
            ConsensusConfigurationMode::Single(peers) => vec![peers],
            ConsensusConfigurationMode::Joint(old_peers, new_peers) => vec![old_peers, new_peers],
        };
        
        let mut minimum_majority: LogIndex = LogIndex::MAX;
        let mut matching_index = matching_index.clone();
        matching_index.insert(self.node_id, commit_index);

        for group in voting_groups {
            let mut group_matching_index = matching_index.iter()
                .filter_map(|(key, value)| if group.contains(key) { Some(*value) } else { None })
                .collect::<Vec<LogIndex>>();

            if group_matching_index.len() == 0 {
                continue;
            }
            group_matching_index.sort();

            let voter_count = group_matching_index.len();

            let group_quorum = if voter_count % 2 == 0 
            { voter_count / 2 - 1 } 
            else { voter_count / 2 };
       
            minimum_majority = min(group_matching_index[group_quorum], minimum_majority);
        };

        minimum_majority
    }
    
    pub fn single_node(node_id: PeerId) -> Self {
        ConsensusConfiguration {
            membership: ConsensusConfigurationMode::Single(HashSet::from([node_id])),
            node_id,
        }
    }

    pub fn single_configuration(node_id: PeerId, peers: HashSet<PeerId>) -> Self {
        ConsensusConfiguration{
            membership: ConsensusConfigurationMode::Single(peers), 
            node_id
        }
    }

    pub fn joint_configuration(node_id: PeerId, old_peers: HashSet<PeerId>, new_peers: HashSet<PeerId>) -> Self {
        ConsensusConfiguration{
            membership: ConsensusConfigurationMode::Joint(old_peers, new_peers), 
            node_id
        }
    }

    pub fn transition_to_joint_configuration(&mut self, old_peers: Vec<PeerId>, new_peers: Vec<PeerId>) -> RaftResult<()> {
        match &self.membership {
            ConsensusConfigurationMode::Single(_) => {
                self.membership = ConsensusConfigurationMode::Joint(
                    HashSet::from_iter(old_peers.iter().copied()), 
                    HashSet::from_iter(new_peers.iter().copied())
                );
                println!("Switch to Joint configuration: {:?}", self.membership);
                Ok(())
            },
            ConsensusConfigurationMode::Joint(_, _) => Err(RaftError::Msg(String::from("Already in joint configuration"))),
        }
    }

    pub fn transition_to_single_configuration(&mut self, peers: Vec<PeerId>) -> RaftResult<()> {
        match &self.membership {
            ConsensusConfigurationMode::Single(_) => Err(RaftError::Msg(String::from("Already in single configuration"))),
            ConsensusConfigurationMode::Joint(_, _) => {
                self.membership = ConsensusConfigurationMode::Single(
                    HashSet::from_iter(peers.iter().copied())
                );
                println!("Switch to Single configuration: {:?}", self.membership);
                Ok(())
            },
        }
    }

    pub fn with_new_peers(&self, new_peers: &[PeerId]) -> RaftResult<Self> {
        match &self.membership {
            ConsensusConfigurationMode::Single(old_configuration) => {
                let mut new_configuration = old_configuration.clone();
                for new_peer in new_peers {
                    new_configuration.insert(*new_peer);
                }
                Ok(ConsensusConfiguration::joint_configuration(self.node_id, old_configuration.clone(), new_configuration))
            },
            ConsensusConfigurationMode::Joint(_, _) => 
                Err(RaftError::Msg(String::from("Already in joint configuration, cannot transition"))),
        }
    }

    pub fn without_old_peers(&mut self) -> RaftResult<Self>{
        match &self.membership {
            ConsensusConfigurationMode::Single(_) => {
                Err(RaftError::Msg(String::from("Already in single configuration, cannot transition")))
            },
            ConsensusConfigurationMode::Joint(_, new) => {
                Ok(ConsensusConfiguration::single_configuration(self.node_id, new.clone()))
            }
        }
    }

    fn quorum(peer_ids: &HashSet<PeerId>) -> usize {
        (peer_ids.len() / 2) + 1
    }

    pub fn newest_configuration(&self) -> &HashSet<PeerId> {
        match &self.membership {
            ConsensusConfigurationMode::Single(peers) => peers,
            ConsensusConfigurationMode::Joint(_, new_peers) => new_peers,
        }
    }

    pub fn peers(&self) -> Vec<PeerId> {
        match &self.membership {
            ConsensusConfigurationMode::Single(peers) => peers.iter().copied().collect(),
            ConsensusConfigurationMode::Joint(old_peers, new_peers) => 
                old_peers.union(&new_peers).copied().collect(),
        }
    }


    pub fn other_peers(&self) -> Vec<PeerId> {
        self.peers().iter().filter(|peer_id| **peer_id != self.node_id).copied().collect()
    }

    pub fn is_part_of_cluster(&self, peer_id: PeerId) -> bool {
        match &self.membership {
            ConsensusConfigurationMode::Single(peers) => peers.contains(&peer_id),
            ConsensusConfigurationMode::Joint(old_peers, new_peers) => old_peers.contains(&peer_id) || new_peers.contains(&peer_id),
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_find_majority_single_node_configuration() {
        let configuration = ConsensusConfiguration::single_configuration(1, HashSet::from([1]));

        let commit_index = 17;
        let matching_index = HashMap::new();

        let result = configuration.majority_commit_index(&matching_index, commit_index);

        assert_eq!(result, 17);
    }

    #[test]
    fn test_find_majority_single_odd_configuration() {
        let configuration = ConsensusConfiguration::single_configuration(1, HashSet::from([1, 2, 3]));

        let commit_index = 17;
        let matching_index = HashMap::<PeerId, LogIndex>::from([
            (2, 4),
            (3, 11),
        ]);

        let result = configuration.majority_commit_index(&matching_index, commit_index);

        assert_eq!(result, 11);
    }

    #[test]
    fn test_find_majority_single_pair_configuration() {
        let configuration = ConsensusConfiguration::single_configuration(1, HashSet::from([1, 2, 3, 4]));

        let commit_index = 17;
        let matching_index = HashMap::<PeerId, LogIndex>::from([
            (2, 4),
            (3, 11),
            (4, 2),
        ]);

        let result = configuration.majority_commit_index(&matching_index, commit_index);

        assert_eq!(result, 4);
    }

    #[test]
    fn test_find_majority_joint_configuration() {
        let configuration = ConsensusConfiguration::joint_configuration(1, 
            HashSet::from([1, 2, 3]),
            HashSet::from([1, 2, 3, 4]),
        );

        let commit_index = 17;
        let matching_index = HashMap::<PeerId, LogIndex>::from([
            (2, 4),
            (3, 11),
            (4, 2),
        ]);

        let result = configuration.majority_commit_index(&matching_index, commit_index);

        assert_eq!(result, 4);
    }
}

