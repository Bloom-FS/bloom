//! The model registry: record types, their Avro schema revisions with reader/writer generation windows, fingerprints locked at `build()`, and the indexes.
//! Rollout rules (reader-first rollouts: `added_in = N`, `writer_from = N + 1`; the writer for a generation is the revision with the greatest
//! `writer_from <= generation`; the reader for a generation is the newest revision added by then), reduced to what bloom-fs uses.
use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::{Display, Formatter};

use apache_avro::Schema;

use crate::codec::{CodecDefinition, encode_schema};
use crate::index::Index;
use crate::key::{PrimaryKey, PrimaryKeyDefinition};

/// A monotonic generation counter, 1-based.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ModelGeneration(pub u64);
impl Display for ModelGeneration {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The generation a model starts at.
pub const DEFAULT_RECORD_DATA_GENERATION: u64 = 1;

/// SHA-256 hex fingerprint of a schema revision.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Fingerprint(pub String);
impl Fingerprint {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl Display for Fingerprint {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaRevision {
    schema: Cow<'static, str>,
    fingerprint: Fingerprint,
    added_in: ModelGeneration,
    writer_from: Option<ModelGeneration>,
}
impl SchemaRevision {
    #[must_use]
    pub fn new(schema: impl Into<Cow<'static, str>>, added_in: ModelGeneration, writer_from: ModelGeneration) -> Self {
        Self {
            schema: schema.into(),
            fingerprint: Fingerprint(String::new()),
            added_in,
            writer_from: Some(writer_from),
        }
    }
    #[must_use]
    pub fn reader_only(schema: impl Into<Cow<'static, str>>, added_in: ModelGeneration) -> Self {
        Self {
            schema: schema.into(),
            fingerprint: Fingerprint(String::new()),
            added_in,
            writer_from: None,
        }
    }
    #[must_use]
    pub fn at(schema: impl Into<Cow<'static, str>>, generation: ModelGeneration) -> Self {
        Self::new(schema, generation, generation)
    }
    #[must_use]
    pub fn schema(&self) -> &str {
        &self.schema
    }
    #[must_use]
    pub fn fingerprint(&self) -> &Fingerprint {
        &self.fingerprint
    }
    #[must_use]
    pub fn added_in(&self) -> ModelGeneration {
        self.added_in
    }
    #[must_use]
    pub fn writer_from(&self) -> Option<ModelGeneration> {
        self.writer_from
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    index: Index,
    added_in: ModelGeneration,
}
impl IndexDef {
    #[must_use]
    pub fn index(&self) -> &Index {
        &self.index
    }
    #[must_use]
    pub fn added_in(&self) -> ModelGeneration {
        self.added_in
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordType {
    name: String,
    primary_key_fields: Vec<String>,
    added_in: ModelGeneration,
    removed_in: Option<ModelGeneration>,
    schemas: Vec<SchemaRevision>,
    indexes: Vec<IndexDef>,
}
impl RecordType {
    #[must_use]
    pub fn new(name: impl Into<String>, primary_key_fields: Vec<String>, added_in: ModelGeneration) -> Self {
        Self {
            name: name.into(),
            primary_key_fields,
            added_in,
            removed_in: None,
            schemas: Vec::new(),
            indexes: Vec::new(),
        }
    }
    #[must_use]
    pub fn with_removed_in(mut self, g: ModelGeneration) -> Self {
        self.removed_in = Some(g);
        self
    }
    #[must_use]
    pub fn with_schema(mut self, r: SchemaRevision) -> Self {
        self.schemas.push(r);
        self
    }
    #[must_use]
    pub fn with_index(mut self, index: Index, added_in: ModelGeneration) -> Self {
        self.indexes.push(IndexDef { index, added_in });
        self
    }
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    #[must_use]
    pub fn primary_key_fields(&self) -> &[String] {
        &self.primary_key_fields
    }
    #[must_use]
    pub fn added_in(&self) -> ModelGeneration {
        self.added_in
    }
    #[must_use]
    pub fn removed_in(&self) -> Option<ModelGeneration> {
        self.removed_in
    }
    #[must_use]
    pub fn schemas(&self) -> &[SchemaRevision] {
        &self.schemas
    }
    #[must_use]
    pub fn indexes(&self) -> &[IndexDef] {
        &self.indexes
    }
    fn is_active_at(&self, g: ModelGeneration) -> bool {
        g >= self.added_in && self.removed_in.is_none_or(|r| g < r)
    }
}

/// The derive implements this for every record type.
pub trait DescribeRecord: PrimaryKey + PrimaryKeyDefinition + CodecDefinition {
    fn describe() -> RecordType;
}

#[derive(Debug, Clone)]
pub struct RecordMetadata {
    generation: ModelGeneration,
    types: Vec<RecordType>,
}
impl RecordMetadata {
    #[must_use]
    pub fn builder() -> RecordMetadataBuilder {
        RecordMetadataBuilder::default()
    }
    /// The model generation this binary knows.
    #[must_use]
    pub fn data_generation(&self) -> ModelGeneration {
        self.generation
    }
    #[must_use]
    pub fn types(&self) -> &[RecordType] {
        &self.types
    }
    #[must_use]
    pub fn find_type(&self, name: &str) -> Option<&RecordType> {
        self.types.iter().find(|t| t.name == name)
    }
    #[must_use]
    pub fn schemas(&self) -> Vec<&SchemaRevision> {
        self.types.iter().flat_map(|t| t.schemas.iter()).collect()
    }
    /// The writer revision of `record_type` as of generation `as_of`.
    #[must_use]
    pub fn writer_schema(&self, record_type: &str, as_of: ModelGeneration) -> Option<&SchemaRevision> {
        resolve_writer(&self.find_type(record_type)?.schemas, as_of).0
    }
    /// The reader revision of `record_type` at the model's own generation.
    #[must_use]
    pub fn schema_for(&self, record_type: &str) -> Option<&SchemaRevision> {
        reader_at(&self.find_type(record_type)?.schemas, self.generation)
    }
}

fn resolve_writer(revisions: &[SchemaRevision], g: ModelGeneration) -> (Option<&SchemaRevision>, bool) {
    let mut best: Option<(&SchemaRevision, ModelGeneration)> = None;
    let mut ambiguous = false;
    for r in revisions {
        let Some(wf) = r.writer_from else { continue };
        if wf > g {
            continue;
        }
        match best {
            None => best = Some((r, wf)),
            Some((_, cur)) => {
                if wf > cur {
                    best = Some((r, wf));
                    ambiguous = false;
                } else if wf == cur {
                    ambiguous = true;
                }
            }
        }
    }
    (best.map(|(r, _)| r), ambiguous)
}
fn reader_at(revisions: &[SchemaRevision], g: ModelGeneration) -> Option<&SchemaRevision> {
    revisions
        .iter()
        .filter(|r| r.added_in <= g)
        .max_by_key(|r| (r.added_in, r.writer_from))
}

#[derive(Debug, thiserror::Error)]
pub enum MetadataError {
    #[error("model generation not set")]
    MissingGeneration,
    #[error("invalid model generation {0}")]
    InvalidGeneration(ModelGeneration),
    #[error("duplicate record type {0}")]
    DuplicateRecordType(String),
    #[error("duplicate index name {0}")]
    DuplicateIndexName(String),
    #[error("index {index} belongs to {found} but is declared on {expected}")]
    IndexRecordTypeMismatch {
        index: String,
        expected: String,
        found: String,
    },
    #[error("{record_type}: empty primary key")]
    EmptyPrimaryKey { record_type: String },
    #[error("{record_type}: no schema revision")]
    NoSchemaRevisions { record_type: String },
    #[error("{record_type}: schema added in {added_in} does not parse: {error}")]
    SchemaDoesNotParse {
        record_type: String,
        added_in: ModelGeneration,
        error: String,
    },
    #[error("{record_type}: primary key field {field} missing from the schema added in {added_in}")]
    PrimaryKeyFieldMissing {
        record_type: String,
        field: String,
        added_in: ModelGeneration,
    },
    #[error("{record_type}: two writers at generation {generation}")]
    AmbiguousWriterForGeneration {
        record_type: String,
        generation: ModelGeneration,
    },
    #[error("{record_type}: no writer at generation {generation}")]
    NoWriterForGeneration {
        record_type: String,
        generation: ModelGeneration,
    },
}

#[derive(Default)]
pub struct RecordMetadataBuilder {
    generation: Option<ModelGeneration>,
    types: Vec<RecordType>,
}
impl RecordMetadataBuilder {
    pub fn data_generation(&mut self, generation: u64) -> &mut Self {
        self.generation = Some(ModelGeneration(generation));
        self
    }
    pub fn register<T: DescribeRecord>(&mut self) -> &mut Self {
        self.types.push(T::describe());
        self
    }
    pub fn register_raw(&mut self, record_type: RecordType) -> &mut Self {
        self.types.push(record_type);
        self
    }
    pub fn build(self) -> Result<RecordMetadata, MetadataError> {
        let generation = self.generation.ok_or(MetadataError::MissingGeneration)?;
        if generation.0 < 1 {
            return Err(MetadataError::InvalidGeneration(generation));
        }
        let mut types = self.types;
        let mut seen = HashSet::new();
        for t in &types {
            if !seen.insert(t.name.clone()) {
                return Err(MetadataError::DuplicateRecordType(t.name.clone()));
            }
        }
        let mut seen_idx = HashSet::new();
        for t in &types {
            for d in &t.indexes {
                if !seen_idx.insert(d.index.name.clone()) {
                    return Err(MetadataError::DuplicateIndexName(d.index.name.clone()));
                }
                if d.index.record_type != t.name {
                    return Err(MetadataError::IndexRecordTypeMismatch {
                        index: d.index.name.clone(),
                        expected: t.name.clone(),
                        found: d.index.record_type.clone(),
                    });
                }
            }
        }
        for t in &mut types {
            if t.primary_key_fields.is_empty() {
                return Err(MetadataError::EmptyPrimaryKey {
                    record_type: t.name.clone(),
                });
            }
            if t.schemas.is_empty() {
                return Err(MetadataError::NoSchemaRevisions {
                    record_type: t.name.clone(),
                });
            }
            for r in &mut t.schemas {
                let schema = Schema::parse_str(r.schema()).map_err(|e| MetadataError::SchemaDoesNotParse {
                    record_type: t.name.clone(),
                    added_in: r.added_in,
                    error: e.to_string(),
                })?;
                if let Schema::Record(rec) = &schema {
                    for pk in &t.primary_key_fields {
                        if !rec.fields.iter().any(|f| &f.name == pk) {
                            return Err(MetadataError::PrimaryKeyFieldMissing {
                                record_type: t.name.clone(),
                                field: pk.clone(),
                                added_in: r.added_in,
                            });
                        }
                    }
                }
                let (fp, _) = encode_schema(r.schema()).map_err(|e| MetadataError::SchemaDoesNotParse {
                    record_type: t.name.clone(),
                    added_in: r.added_in,
                    error: e.to_string(),
                })?;
                r.fingerprint = Fingerprint(fp);
            }
            for g in 1..=generation.0 {
                let g = ModelGeneration(g);
                if !t.is_active_at(g) {
                    continue;
                }
                let (w, amb) = resolve_writer(&t.schemas, g);
                if amb {
                    return Err(MetadataError::AmbiguousWriterForGeneration {
                        record_type: t.name.clone(),
                        generation: g,
                    });
                }
                if w.is_none() {
                    return Err(MetadataError::NoWriterForGeneration {
                        record_type: t.name.clone(),
                        generation: g,
                    });
                }
            }
        }
        Ok(RecordMetadata { generation, types })
    }
}
