use crate::{core::data::{LogEntry, LogIndex, Term}, error::RaftResult};

#[derive(Debug)]
pub struct Log {
    pub(crate) entries: Vec<LogEntry>,
    pub(crate) commit_index: LogIndex,
}

impl Log {

    fn replace(&mut self, index: LogIndex, entry: LogEntry) {
        self.entries[(index - 1) as usize] = entry.clone();
    }

    fn append(&mut self, entry: LogEntry) {
        self.entries.push(entry);
    }

    pub fn new() -> Self {
        Self { entries: Vec::new(), commit_index: 0 }
    }

    pub fn last_index(&self) -> LogIndex {
        self.entries.len() as LogIndex
    }

    pub fn last_entry(&self) -> &LogEntry {
        self.entry_at(self.last_index()).unwrap()
    }

    pub fn replace_or_append_entries(&mut self, starting_index:LogIndex, entries: &[LogEntry]) -> RaftResult<Vec<LogIndex>> {
        assert!(starting_index <= self.last_index() + 1, "starting_index must have been checked before with matches_log_term");
        let mut indices = Vec::new();
        let mut insert_position = starting_index;
        for entry in entries {
            if insert_position <= self.last_index() { 
                self.replace(insert_position, entry.clone()); 
            } else { self.append(entry.clone()); }
            indices.push(insert_position.clone());
            insert_position += 1;
        }
        Ok(indices)
    }

    pub fn set_commit_index(&mut self, commit_index: LogIndex) {
        self.commit_index = commit_index;
    }

    pub fn entry_at(&self, index: LogIndex) -> Option<&LogEntry> {
        if index > 0 {
            self.entries
                .get((index - 1) as usize)
        } else { None }
    }

    pub fn entries_from(&self, index: LogIndex) -> &[LogEntry] {
        if index > self.last_index() {
            return &[];
        } 
        &self.entries[((index - 1) as usize)..]
    }
    
    pub fn is_more_up_to_date_than(&self, term: Term, index: LogIndex) -> bool {
        let current_term = self.last_entry().term;
        let current_index = self.last_index();
        (current_term, current_index) > (term, index)
    }

    pub fn matches_log_term(&self, checked_index: LogIndex, checked_term: Term) -> bool {
        checked_index == 0 // index=0 means no index, nothing to check then
        || matches!(self.entry_at(checked_index).map(|e| e.term), Some(term) if term == checked_term)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::data::{Command, StateMachineCommand, UpsertValue};

    fn entry(term: Term) -> LogEntry {
        LogEntry {
            term,
            command: Command::StateMachineCommand(StateMachineCommand::UpsertValue(UpsertValue { key: 1, value: 1 })),
        }
    }

    fn log_with_terms(terms: &[Term]) -> Log {
        Log {
            entries: terms.iter().map(|&t| entry(t)).collect(),
            commit_index: 0,
        }
    }

    // --- matches_log_term ---

    #[test]
    fn matches_log_term_returns_true_when_term_matches() {
        let log = log_with_terms(&[10, 20, 30]);
        assert!(log.matches_log_term(2, 20));
    }

    #[test]
    fn matches_log_term_returns_false_when_term_differs() {
        let log = log_with_terms(&[10, 20, 30]);
        assert!(!log.matches_log_term(2, 99));
    }

    #[test]
    fn matches_log_term_returns_false_for_out_of_bounds_index() {
        let log = log_with_terms(&[10, 20]);
        assert!(!log.matches_log_term(5, 10));
    }

    #[test]
    fn matches_log_term_returns_false_for_index_zero() {
        let log = log_with_terms(&[10]);
        assert!(!log.matches_log_term(0, 10));
    }

    // --- replace_or_append_entries ---

    #[test]
    fn replace_or_append_appends_to_empty_log() {
        let mut log = Log::new();
        let entries = vec![entry(1), entry(2)];
        let indices = log.replace_or_append_entries(1, &entries).unwrap();
        assert_eq!(indices, vec![1, 2]);
        assert_eq!(log.last_index(), 2);
        assert_eq!(log.entry_at(1).unwrap().term, 1);
        assert_eq!(log.entry_at(2).unwrap().term, 2);
    }

    #[test]
    fn replace_or_append_appends_after_existing_entries() {
        let mut log = log_with_terms(&[10, 20]);
        let new_entries = vec![entry(30), entry(40)];
        let indices = log.replace_or_append_entries(3, &new_entries).unwrap();
        assert_eq!(indices, vec![3, 4]);
        assert_eq!(log.last_index(), 4);
        assert_eq!(log.entry_at(3).unwrap().term, 30);
        assert_eq!(log.entry_at(4).unwrap().term, 40);
    }

    #[test]
    fn replace_or_append_replaces_conflicting_entries() {
        let mut log = log_with_terms(&[10, 20, 30]);
        let new_entries = vec![entry(99), entry(100)];
        let indices = log.replace_or_append_entries(2, &new_entries).unwrap();
        assert_eq!(indices, vec![2, 3]);
        assert_eq!(log.last_index(), 3);
        assert_eq!(log.entry_at(1).unwrap().term, 10); // unchanged
        assert_eq!(log.entry_at(2).unwrap().term, 99); // replaced
        assert_eq!(log.entry_at(3).unwrap().term, 100); // replaced
    }

    #[test]
    fn replace_or_append_spans_replace_and_append() {
        let mut log = log_with_terms(&[10, 20]);
        let new_entries = vec![entry(99), entry(100), entry(101)];
        let indices = log.replace_or_append_entries(2, &new_entries).unwrap();
        assert_eq!(indices, vec![2, 3, 4]);
        assert_eq!(log.last_index(), 4);
        assert_eq!(log.entry_at(1).unwrap().term, 10);
        assert_eq!(log.entry_at(2).unwrap().term, 99);
        assert_eq!(log.entry_at(3).unwrap().term, 100);
        assert_eq!(log.entry_at(4).unwrap().term, 101);
    }

    #[test]
    fn replace_or_append_with_empty_entries_is_a_no_op() {
        let mut log = log_with_terms(&[10, 20]);
        let indices = log.replace_or_append_entries(3, &[]).unwrap();
        assert!(indices.is_empty());
        assert_eq!(log.last_index(), 2);
    }
}