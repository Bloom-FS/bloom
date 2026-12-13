//! Primary keys: the elements of a key and the traits the derive implements. No packing: a key element is a PostgreSQL column value.
use std::fmt::{Display, Formatter};

use crate::errors::RecordError;

#[derive(Debug, PartialEq, Clone)]
pub enum ElementOwned {
    Nil,
    Bytes(Vec<u8>),
    String(String),
    Tuple(Vec<ElementOwned>),
    Int(i64),
    Float(f32),
    Double(f64),
    Bool(bool),
}

impl Display for ElementOwned {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Nil => write!(f, "nil"),
            Self::Bytes(b) => write!(f, "bytes({})", b.len()),
            Self::String(s) => write!(f, "{s:?}"),
            Self::Tuple(t) => {
                write!(f, "(")?;
                for (i, e) in t.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{e}")?;
                }
                write!(f, ")")
            }
            Self::Int(i) => write!(f, "{i}"),
            Self::Float(x) => write!(f, "{x}"),
            Self::Double(x) => write!(f, "{x}"),
            Self::Bool(b) => write!(f, "{b}"),
        }
    }
}

/// One component of a primary key as the derive hands it over.
pub trait KeyPart {
    fn into_element(self) -> ElementOwned;
}
impl KeyPart for i64 {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Int(self)
    }
}
impl KeyPart for i32 {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Int(i64::from(self))
    }
}
impl KeyPart for u32 {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Int(i64::from(self))
    }
}
impl KeyPart for u16 {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Int(i64::from(self))
    }
}
impl KeyPart for u8 {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Int(i64::from(self))
    }
}
impl KeyPart for bool {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Bool(self)
    }
}
impl KeyPart for String {
    fn into_element(self) -> ElementOwned {
        ElementOwned::String(self)
    }
}
impl KeyPart for &str {
    fn into_element(self) -> ElementOwned {
        ElementOwned::String(self.to_string())
    }
}
impl KeyPart for Vec<u8> {
    fn into_element(self) -> ElementOwned {
        ElementOwned::Bytes(self)
    }
}

/// A tuple of key parts, `(layer, ino, idx,)`.
pub trait KeyTuple {
    fn into_elements(self) -> Vec<ElementOwned>;
}
macro_rules! key_tuple {
    ($($t:ident $i:tt),+) => { impl<$($t: KeyPart),+> KeyTuple for ($($t,)+) { fn into_elements(self) -> Vec<ElementOwned> { vec![$(self.$i.into_element()),+] } } };
}
key_tuple!(A 0);
key_tuple!(A 0, B 1);
key_tuple!(A 0, B 1, C 2);
key_tuple!(A 0, B 1, C 2, D 3);
key_tuple!(A 0, B 1, C 2, D 3, E 4);
key_tuple!(A 0, B 1, C 2, D 3, E 4, F 5);
key_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
key_tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);

/// The elements of a primary key built from a tuple of its parts.
pub fn format_primary_key<T: KeyTuple>(pk: T) -> Result<Vec<ElementOwned>, RecordError> {
    Ok(pk.into_elements())
}

/// A record type's primary key.
pub trait PrimaryKey {
    /// The record type name (the table name).
    fn get_record_type() -> Result<String, RecordError> {
        Ok(std::any::type_name::<Self>()
            .split("::")
            .last()
            .ok_or(RecordError::NoRecordTypeFound)?
            .to_string())
    }
    fn get_primary_key(&self) -> Result<Vec<ElementOwned>, RecordError>;
    fn get_primary_length() -> usize;
}

/// The names of the primary-key fields.
pub trait PrimaryKeyDefinition: PrimaryKey {
    fn get_definition() -> Result<Vec<String>, RecordError>;
}
