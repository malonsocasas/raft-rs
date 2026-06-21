use std::collections::HashMap;

use crate::core::data::{Key, StateMachineCommand, Value};

#[derive(Debug)]
pub struct StateMachine {
    pub data: HashMap<Key, Value>,
}

impl StateMachine {
    pub fn new() -> Self {
        Self { data: HashMap::new() }
    }

    pub fn get(&self, key: Key) -> Option<Value> {
        self.data.get(&key).cloned()
    }

    pub fn apply_command(&mut self, command: &StateMachineCommand) {
        match command {
            StateMachineCommand::UpsertValue(upsert_value) => {
                self.data.insert(upsert_value.key, upsert_value.value);
            },
            StateMachineCommand::DeleteKey(delete_key) => {
                self.data.remove(&delete_key.key);
            }
        }
    }
}

impl From<HashMap<Key, Value>> for StateMachine {
    fn from(data: HashMap<Key, Value>) -> Self {
        Self { data }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::data::{UpsertValue, DeleteKey, StateMachineCommand};

    #[test]
    fn test_apply_command_upsert_and_delete() {
        let mut sm = StateMachine::new();

        // Insert a value
        let upsert = StateMachineCommand::UpsertValue(UpsertValue { key: 42, value: 100 });
        sm.apply_command(&upsert);
        assert_eq!(sm.data.get(&42), Some(&100));

        // Update the same key
        let upsert2 = StateMachineCommand::UpsertValue(UpsertValue { key: 42, value: 200 });
        sm.apply_command(&upsert2);
        assert_eq!(sm.data.get(&42), Some(&200));

        // Delete the key
        let delete = StateMachineCommand::DeleteKey(DeleteKey { key: 42 });
        sm.apply_command(&delete);
        assert_eq!(sm.data.get(&42), None);
    }
}

