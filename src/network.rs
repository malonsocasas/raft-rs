use std::{io::{Read, Write}, net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs}, sync::Mutex};

use crate::{core::data::Envelope, error::{RaftResult, RaftError}, serializer::SerializeField};



pub struct IncomingConnections {
    listener: TcpListener
}

impl Iterator for IncomingConnections {
    type Item = RaftResult<TcpConnection>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(TcpConnection::accept(self.listener.accept().map(|s| s.0)))
    }
}

#[derive(Debug)]
pub struct TcpConnection {
    read_stream: Mutex<TcpStream>,
    write_stream: Mutex<TcpStream>
}

impl TcpConnection {

    fn new(stream: std::io::Result<TcpStream>) -> RaftResult<Self> {
        let stream = stream?;
        let cloned_stream = stream.try_clone()?;

        Ok(TcpConnection {
            read_stream: Mutex::new(stream),
            write_stream: Mutex::new(cloned_stream),
        })
    } 

    pub fn close(&self) {
        let _ = self.read_stream.lock().unwrap().shutdown(std::net::Shutdown::Both);
        let _ = self.write_stream.lock().unwrap().shutdown(std::net::Shutdown::Both);
    }

    pub fn listen(listening_address: SocketAddr) -> RaftResult<IncomingConnections> {
        let listener = TcpListener::bind(listening_address)?;
        Ok(IncomingConnections{listener})
    }

    pub fn accept(stream: std::io::Result<TcpStream>) -> RaftResult<Self> {
        TcpConnection::new(stream)
    }

    pub fn connect<A: ToSocketAddrs>(addr: &A) -> RaftResult<Self> {
        TcpConnection::accept(TcpStream::connect(addr))
    }

    pub fn read(&self) -> RaftResult<Envelope> {
        // TODO: handle case for messages split into several TCP packets
        let mut arr = [0; 2048];
        let mut stream = self.read_stream.lock()?;
        let read_size = stream.read(&mut arr)?;
        if read_size == 0 {
            return Err(RaftError::Msg(String::from("Closed connection")))
        }
        let (msg, _) = Envelope::deserialize(&arr)?;
        Ok(msg)
    }

    pub fn write(&self, message: &Envelope) -> RaftResult<usize> {
        let mut stream = self.write_stream.lock()?;
        let mut buf = Vec::new();
        Envelope::serialize(message, &mut buf);
        let written = stream.write(&buf)?;
        Ok(written)
    }

}
