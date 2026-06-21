use std::{array::TryFromSliceError, fmt, io, sync::{PoisonError, mpsc::SendError}};

use crate::core::data::JoinClusterResponse;

#[derive(Debug)]
pub enum RaftError {
    Io(io::Error),
    LockPoison(String),
    SliceConversion(TryFromSliceError),
    SendError(String),
    Msg(String),
    RedirectToLeader(JoinClusterResponse)
}

impl From<io::Error> for RaftError {
    fn from(value: io::Error) -> Self {
        RaftError::Io(value)
    }
}

impl From<TryFromSliceError> for RaftError {
    fn from(value: TryFromSliceError) -> Self {
        RaftError::SliceConversion(value)
    }
}

impl<T> From<PoisonError<T>> for RaftError {
    fn from(value: PoisonError<T>) -> Self {
        RaftError::LockPoison(value.to_string())
    }
}

impl<T> From<SendError<T>> for RaftError {
    fn from(value: SendError<T>) -> Self {
        RaftError::SendError(value.to_string())
    }
}

impl From<String> for RaftError {
    fn from(value: String) -> Self {
        RaftError::Msg(value)
    }
}

impl From<&str> for RaftError {
    fn from(value: &str) -> Self {
        RaftError::Msg(value.to_owned())
    }
}

impl fmt::Display for RaftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftError::Io(e) => write!(f, "IO error: {}", e),
            RaftError::LockPoison(msg) => write!(f, "Lock poisoned: {}", msg),
            RaftError::SliceConversion(e) => write!(f, "Slice conversion error: {}", e),
            RaftError::Msg(msg) => write!(f, "{}", msg),
            RaftError::SendError(msg) => write!(f, "Send Error: {}", msg),
            RaftError::RedirectToLeader(join_cluster_response) => write!(f, "{:?}", join_cluster_response),
        }
    }
}

impl std::error::Error for RaftError {}

pub type RaftResult<T> = Result<T, RaftError>;