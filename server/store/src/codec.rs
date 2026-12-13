//! Codec choice of a record type and the schema fingerprint. The datum bytes are Avro.
use apache_avro::Schema;
use sha2::Sha256;

use crate::errors::{CodecError, RecordError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecKind {
    Avro { schema: &'static str },
    SelfDescribingAvro { schema: &'static str },
}

pub trait CodecDefinition {
    fn get_codec_info() -> CodecKind;
}

/// The SHA-256 hex fingerprint (Avro canonical form) of a raw schema, and the raw bytes: pinned by the model registry.
pub fn encode_schema(raw_schema: &str) -> Result<(String, Vec<u8>), RecordError> {
    let schema = Schema::parse_str(raw_schema).map_err(CodecError::from)?;
    let fingerprint = schema.fingerprint::<Sha256>().to_string();
    Ok((fingerprint, raw_schema.as_bytes().to_vec()))
}
