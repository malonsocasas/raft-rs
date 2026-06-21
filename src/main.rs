use std::{
    cell::RefCell, cmp::{max, min}, collections::{HashMap, HashSet}, fmt::{Debug, Display}, hash::Hash, io::{Read, Write}, net::{SocketAddr, TcpListener, TcpStream}, process::id, str::FromStr, sync::{Arc, Mutex, RwLock, mpsc::{Receiver, Sender}}, thread::{self, JoinHandle, sleep}, time::{Duration, Instant, SystemTime, UNIX_EPOCH}
};

mod serializer;
use serializer::SerializeField;

mod core;

mod error;
mod server;
mod client;
mod peer;
mod network;
mod client_service;
use crate::{client::setup_client, core::{configuration::ConsensusConfiguration, data::{AddJointConfiguration, AddSingleConfiguration, AppendEntry, AppendEntryResponse, Command, ConfigurationCommand, DeleteKey, JoinClusterRequest, JoinClusterResponse, LogEntry, LogIndex, Message, PeerId, Term, UpsertValue}, log::Log, state_machine::StateMachine}, error::{RaftResult, RaftError}, server::setup_server};

use std::sync::mpsc::channel;

fn main() {
    // Parse command-line arguments to handle special case for "-c"
    let mut args = std::env::args().skip(1);

    if let Some(first_arg) = args.next() {
        if first_arg == "-c" {
            // "-c": Client mode, only expects contact servers
            let contact_servers = args.next()
                .map(|servers| servers.split(",").map(|s| s.parse::<SocketAddr>().unwrap()).collect::<Vec<SocketAddr>>())
                .unwrap_or_else(|| {
                    eprintln!("Expected bootstrap servers after '-c'");
                    std::process::exit(1);
                });

            setup_client(contact_servers);
        } else {
            // Server mode: expect listening_address first, then optional bootstrap servers
            let peer_listening_address = first_arg.parse::<SocketAddr>().unwrap();
            let client_listening_address = args.next().unwrap().parse::<SocketAddr>().unwrap();
            let bootstrap_servers = args.next()
                .map(|servers| servers.split(",").map(|s| s.parse::<SocketAddr>().unwrap()).collect::<Vec<SocketAddr>>())
                .unwrap_or(Vec::new());

                setup_server(peer_listening_address, client_listening_address, bootstrap_servers);
        }
    } else {
        eprintln!("Usage: cargo run [ADDRESS:PORT] [ADDRESS:PORT] [BOOTSTRAP_SERVERS] or cargo run -c [BOOTSTRAP_SERVERS]");
        std::process::exit(1);
    }
}
