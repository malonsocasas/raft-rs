use std::{
    collections::HashMap, fmt::Debug, hash::Hash, mem, net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6}
};

use crate::{error::{RaftError, RaftResult}, main};

pub trait SerializeField<'a>
where
    Self: Sized,
{
    fn serialize(&self, buf: &mut Vec<u8>);
    fn deserialize(data: &'a [u8]) -> RaftResult<(Self, &'a [u8])>;
}


pub trait SerializeKnownSizeField {
    type BytesRepr: AsRef<[u8]>;
    
    fn to_bytes(&self) -> Self::BytesRepr;
    fn from_bytes(bytes: Self::BytesRepr) -> Self;
}

pub trait SerializeCollectionField {
    fn to_vec<'a, T: SerializeField<'a>>(&self) -> Vec<T>;
    fn from_vec<'a, T: SerializeField<'a>>(vec: Vec<T>) -> Self;
}

impl<'a> SerializeField<'a> for String {
    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        <Vec<u8> as SerializeField>::serialize(&Vec::from(self.as_bytes()), buf);
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<(Self, &'a [u8])> {
        <Vec<u8> as SerializeField>::deserialize(data).and_then(|(vec, next)| {
            String::from_utf8(vec)
                .map(|s| (s, next))
                .map_err(|e| RaftError::from(e.to_string()))
        })
    }
} 

impl<'a, T> SerializeField<'a> for T
where
    T: SerializeKnownSizeField,
    T::BytesRepr: TryFrom<&'a [u8]>,
    <T::BytesRepr as TryFrom<&'a [u8]>>::Error: Debug,
{

    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        buf.extend_from_slice(self.to_bytes().as_ref());
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<(T, &'a [u8])> {
        let n = std::mem::size_of::<T::BytesRepr>();

        if data.len() < n {
            return Err(RaftError::from(format!(
                "Data of size {} required, only received {} bytes",
                n,
                data.len()
            )));
        }

        let next = &data[n..];
        
        let bytes = data[0..n]
            .try_into()
            .map_err(|e| RaftError::from(format!("{:?}", e)))?;
        let value = Self::from_bytes(bytes);
        Ok((value, next))
    }
}

macro_rules! impl_serialize_known_size_for_numbers {
    ($t:ty) => {
        impl SerializeKnownSizeField for $t {
            type BytesRepr = [u8; mem::size_of::<Self>()];
            fn to_bytes(&self) -> Self::BytesRepr {
                self.to_be_bytes()
            }
            fn from_bytes(bytes: Self::BytesRepr) -> Self {
                <$t>::from_be_bytes(bytes)
            }
        }
    };
}

impl_serialize_known_size_for_numbers!(u8);
impl_serialize_known_size_for_numbers!(u16);
impl_serialize_known_size_for_numbers!(u32);
impl_serialize_known_size_for_numbers!(u64);
impl_serialize_known_size_for_numbers!(u128);
impl_serialize_known_size_for_numbers!(f32);

impl SerializeKnownSizeField for bool {
    type BytesRepr = [u8; 1];
    
    fn to_bytes(&self) -> Self::BytesRepr {
        [*self as u8]
    }
    
    fn from_bytes(bytes: Self::BytesRepr) -> Self {
        match bytes[0] {
            0 => false,
            _ => true // all non zero values are considered "truthy"
        }
    }
    
}

impl<const N: usize> SerializeKnownSizeField for [u8; N] {
    type BytesRepr = [u8; N];
    fn to_bytes(&self) -> Self::BytesRepr {
        *self
    }
    fn from_bytes(bytes: Self::BytesRepr) -> Self {
        bytes
    }
}



#[macro_export]
macro_rules! serializable_struct {    
    ($struct:ident { $($attr:ident:$t:ty),* }) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $struct {
            $(
                pub $attr: $t,
            )*
        }

        
        impl<'a> SerializeField<'a> for $struct {
            fn serialize(&self, buf: &mut Vec<u8>) -> () {
                $(
                    <$t as SerializeField>::serialize(&self.$attr, buf);
                )*
            }

            fn deserialize(data: &[u8]) -> $crate::error::RaftResult<(Self, &[u8])> {
                let next = data;
                $(
                    let ($attr, next) = <$t as SerializeField>::deserialize(next)?;
                )*
                Ok(($struct { $($attr, )* }, next))
            }
        }
    }
}


impl<'a, T> SerializeField<'a> for Vec<T>
where
    T: SerializeField<'a>,
{
    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        let size: u32 = self.len() as u32;
        size.serialize(buf);

        for e in self {
            e.serialize(buf);
        }
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<(Vec<T>, &'a [u8])> {
        u32::deserialize(data).and_then(|(length, next)| {
            let mut result = Vec::new();
            let mut next = next;
            for _ in 0..length {
                match T::deserialize(next) {
                    Ok((element, _next)) => {
                        result.push(element);
                        next = _next;
                    },
                    Err(e) => return Err(e),
                }
            }
            Ok((result, next))
        })
    }
}

impl<'a, K, V> SerializeField<'a> for (K, V)
where
    K: SerializeField<'a>,
    V: SerializeField<'a>
{
    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        self.0.serialize(buf);
        self.1.serialize(buf);
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<((K, V), &'a [u8])> {
        let (k, next) = K::deserialize(data)?;
        let (v, next) = V::deserialize(next)?;
        Ok(((k, v), next))
    }
}

impl<'a, T> SerializeField<'a> for Option<T>
where
    T: SerializeField<'a>,
{
    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        match self {
            Some(value) => {
                u8::serialize(&1u8, buf);
                T::serialize(&value, buf);
            },
            None => u8::serialize(&0u8, buf),
        };
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<(Option<T>, &'a [u8])> {
        let result = match u8::deserialize(data)? {
            (0, next) => (None, next),
            (1, next) => {
                let (value, next) = T::deserialize(next)?;
                (Some(value), next)
            },
            (d, _) => return Err(RaftError::from(
                format!("Unable to deserialize as Option, unknown discriminant {}", d)
            ))
        };
        Ok(result)
    }
}

impl<'a, K, V> SerializeField<'a> for HashMap<K, V>
where
    K: SerializeField<'a> + Copy + Hash + Eq,
    V: SerializeField<'a>,
{
    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        let size = self.len() as u32;
        size.serialize(buf);
        for (k, v) in self {
            k.serialize(buf);
            v.serialize(buf);
        }
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<(HashMap<K, V>, &'a [u8])> {
        let (as_vec, next) = Vec::<(K, V)>::deserialize(data)?;
        Ok((HashMap::from_iter(as_vec), next))
    }
}

impl<'a> SerializeField<'a> for SocketAddr {
    fn serialize(&self, buf: &mut Vec<u8>) -> () {
        match self {
            SocketAddr::V4(socket_addr_v4) => {
                u8::serialize(&4, buf);
                u32::serialize(&socket_addr_v4.ip().to_bits(), buf);
            },
            SocketAddr::V6(socket_addr_v6) => {
                u8::serialize(&6, buf);
                u32::serialize(&socket_addr_v6.flowinfo(), buf);
                u32::serialize(&socket_addr_v6.scope_id(), buf);
                u128::serialize(&socket_addr_v6.ip().to_bits(), buf);
            },
        }
        u16::serialize(&self.port(), buf);
    }

    fn deserialize(data: &'a [u8]) -> RaftResult<(Self, &'a [u8])> {
        let (version, next) = u8::deserialize(data)?;
        match version {
            4 => {
                let (ip, next) = u32::deserialize(next)?;
                let (port, next) = u16::deserialize(next)?;
                Ok((SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from_bits(ip), port)), next))
            },
            6 => {
                let (flow_info, next) = u32::deserialize(next)?;
                let (scope_id, next) = u32::deserialize(next)?;
                let (ip, next) =  u128::deserialize(next)?;
                let (port, next) = u16::deserialize(next)?;
                Ok((SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::from_bits(ip), port, flow_info, scope_id)), next))
            },
            _ => panic!(""),
            // _ => Err(RaftError::from(format!(
            //     "Unable to deserialize as SocketAddr, unknown ip version {}",
            //     version
            // )))
        }
    }
}


#[macro_export]
macro_rules! serializable_enum_type {
    ($enum:ident ( $($variant:ident($payload:ident) = $discriminant:literal),* $(,)?)) => {
        #[repr(u32)]
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum $enum {
            $(
                $variant($payload) = $discriminant,
            )*
        }

        impl<'a> SerializeField<'a> for $enum {
            fn serialize(&self, buf: &mut Vec<u8>) -> () {
                match self {
                    $(
                        $enum::$variant(data) => {
                            u32::serialize(&$discriminant, buf);
                            <$payload as SerializeField>::serialize(data, buf);
                        }
                    )*
                }
            }

            fn deserialize(data: &[u8]) -> RaftResult<(Self, &[u8])> {
                u32::deserialize(data).and_then(|(discriminant, next)| match discriminant {
                    $(
                        $discriminant => <$payload as SerializeField>::deserialize(next)
                            .map(|(inner, next)| ($enum::$variant(inner), next)),
                    )*
                    _ => Err(RaftError::from(format!(
                        "Unable to deserialize as {}, unknown discriminant {}",
                        stringify!($enum),
                        discriminant
                    ))),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{net::SocketAddr, str::FromStr};

    fn roundtrip<T>(value: &T) -> T
    where
        for<'a> T: SerializeField<'a>,
    {
        let mut buf = Vec::new();
        value.serialize(&mut buf);
        let (decoded, remainder) = T::deserialize(&buf).expect("deserialize");
        assert!(remainder.is_empty(), "leftover bytes after deserialize");
        decoded
    }

    // --- SerializeKnownSizeField / numeric types ---

    #[test]
    fn test_u8_roundtrip() {
        assert_eq!(roundtrip(&0u8), 0u8);
        assert_eq!(roundtrip(&255u8), 255u8);
    }

    #[test]
    fn test_u16_roundtrip() {
        assert_eq!(roundtrip(&0u16), 0u16);
        assert_eq!(roundtrip(&65535u16), 65535u16);
    }

    #[test]
    fn test_u32_roundtrip() {
        assert_eq!(roundtrip(&0u32), 0u32);
        assert_eq!(roundtrip(&u32::MAX), u32::MAX);
    }

    #[test]
    fn test_u64_roundtrip() {
        assert_eq!(roundtrip(&0u64), 0u64);
        assert_eq!(roundtrip(&u64::MAX), u64::MAX);
    }

    #[test]
    fn test_u128_roundtrip() {
        assert_eq!(roundtrip(&0u128), 0u128);
        assert_eq!(roundtrip(&u128::MAX), u128::MAX);
    }

    #[test]
    fn test_f32_roundtrip() {
        assert_eq!(roundtrip(&0.0f32), 0.0f32);
        assert_eq!(roundtrip(&std::f32::consts::PI), std::f32::consts::PI);
    }

    #[test]
    fn test_fixed_array_roundtrip() {
        let arr: [u8; 4] = [1, 2, 3, 4];
        assert_eq!(roundtrip(&arr), arr);
        let arr: [u8; 0] = [];
        assert_eq!(roundtrip(&arr), arr);
    }

    // --- String ---

    #[test]
    fn test_string_empty() {
        let s = String::new();
        assert_eq!(roundtrip(&s), s);
    }

    #[test]
    fn test_string_ascii() {
        let s = String::from("hello world");
        assert_eq!(roundtrip(&s), s);
    }

    #[test]
    fn test_string_unicode() {
        let s = String::from("café 日本語 🦀");
        assert_eq!(roundtrip(&s), s);
    }

    // --- Vec<T> ---

    #[test]
    fn test_vec_u8_empty() {
        let v: Vec<u8> = vec![];
        assert_eq!(roundtrip(&v), v);
    }

    #[test]
    fn test_vec_u32() {
        let v = vec![1u32, 2, 3];
        assert_eq!(roundtrip(&v), v);
    }

    #[test]
    fn test_vec_string() {
        let v = vec![String::from("a"), String::from("bb"), String::from("ccc")];
        assert_eq!(roundtrip(&v), v);
    }

    // --- SocketAddr ---

    #[test]
    fn test_socket_addr_v4() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        assert_eq!(roundtrip(&addr), addr);
    }

    #[test]
    fn test_socket_addr_v6() {
        let addr: SocketAddr = "[::1]:9000".parse().unwrap();
        assert_eq!(roundtrip(&addr), addr);
    }

    // --- serializable_struct ---

    serializable_struct!(
        TestStruct {
            id: u32,
            name: String,
            count: u64
        }
    );

    #[test]
    fn test_serializable_struct_roundtrip() {
        let s = TestStruct {
            id: 42,
            name: String::from("test"),
            count: 100,
        };
        let decoded = roundtrip(&s);
        assert_eq!(decoded.id, s.id);
        assert_eq!(decoded.name, s.name);
        assert_eq!(decoded.count, s.count);
    }

    #[test]
    fn test_serializable_struct_multiple_fields_consume_all_bytes() {
        let s = TestStruct {
            id: 1,
            name: String::from("x"),
            count: 2,
        };
        let mut buf = Vec::new();
        s.serialize(&mut buf);
        let (decoded, remainder) = TestStruct::deserialize(&buf).unwrap();
        assert!(remainder.is_empty());
        assert_eq!(decoded.id, 1);
        assert_eq!(decoded.name, "x");
        assert_eq!(decoded.count, 2);
    }

    // --- Error cases: insufficient data ---

    #[test]
    fn test_deserialize_u32_insufficient_data() {
        let data = [0u8, 0u8]; // only 2 bytes, need 4
        let r = u32::deserialize(&data);
        assert!(r.is_err());
    }

    #[test]
    fn test_deserialize_vec_length_only_no_elements() {
        // length = 2 but no bytes for elements
        let mut data = vec![0u8; 4];
        data[0..4].copy_from_slice(&2u32.to_be_bytes());
        let r = Vec::<u32>::deserialize(&data);
        assert!(r.is_err());
    }

    #[test]
    fn test_deserialize_vec_of_socket_addr() {
        // length = 2 but no bytes for elements
        let data = vec![
            SocketAddr::from_str("127.0.0.1:8080").unwrap(),
            SocketAddr::from_str("127.0.0.1:8081").unwrap(),
        ];
        assert_eq!(data, roundtrip(&data));
    }

    #[test]
    fn test_deserialize_string_invalid_utf8() {
        // length-prefixed vec: length=2, then two bytes that are invalid UTF-8
        let mut data = vec![0, 0, 0, 2, 0xFF, 0xFF];
        let r = String::deserialize(&data);
        assert!(r.is_err());
    }

    #[test]
    fn test_deserialize_socket_addr_unknown_version() {
        let data = [9u8, 0, 0, 0, 0]; // version 9
        let r = SocketAddr::deserialize(&data);
        assert!(r.is_err());
    }

    // --- Chained deserialize (remainder passed to next field) ---

    #[test]
    fn test_chained_deserialize_primitive_then_string() {
        let mut buf = Vec::new();
        42u32.serialize(&mut buf);
        "hello".to_string().serialize(&mut buf);
        let (n, rest) = u32::deserialize(&buf).unwrap();
        assert_eq!(n, 42);
        let (s, rest) = String::deserialize(rest).unwrap();
        assert_eq!(s, "hello");
        assert!(rest.is_empty());
    }
}

