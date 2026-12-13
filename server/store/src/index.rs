//! The two index kinds the bloom-fs model uses (sum and max_ever) and the key expressions that name their fields. Maintained by the PG store in side tables.

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyExpression {
    Field(String),
    Composite(Vec<KeyExpression>),
    Nil,
}

impl std::fmt::Display for KeyExpression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Field(x) => write!(f, "field({x})"),
            Self::Composite(parts) => {
                let p: Vec<String> = parts.iter().map(ToString::to_string).collect();
                write!(f, "composite({})", p.join(", "))
            }
            Self::Nil => write!(f, "nil"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SumIndex {
    pub field: KeyExpression,
    pub grouping_key: KeyExpression,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MaxEverIndex {
    pub field: KeyExpression,
    pub grouping_key: KeyExpression,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IndexKind {
    Sum(SumIndex),
    MaxEver(MaxEverIndex),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Index {
    pub name: String,
    pub record_type: String,
    pub kind: IndexKind,
}

impl Index {
    #[must_use]
    pub fn new_max_ever_index_on_field(
        name: &str,
        record_type: &str,
        field: KeyExpression,
        grouping_key: KeyExpression,
    ) -> Self {
        Self {
            name: format!("{record_type}-{name}-{field}-{grouping_key}-max-ever"),
            record_type: record_type.to_string(),
            kind: IndexKind::MaxEver(MaxEverIndex { field, grouping_key }),
        }
    }
    #[must_use]
    pub fn new_sum_index_on_field(
        name: &str,
        record_type: &str,
        field: KeyExpression,
        grouping_key: KeyExpression,
    ) -> Self {
        Self {
            name: format!("{record_type}-{name}-{field}-{grouping_key}-sum"),
            record_type: record_type.to_string(),
            kind: IndexKind::Sum(SumIndex { field, grouping_key }),
        }
    }
}
