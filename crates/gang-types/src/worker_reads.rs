//! Which keys of a configuration section a worker reads.
//!
//! A section derives [`WorkerReads`], and every field declares what a worker does with it, so a
//! new key cannot compile unclassified. The worker digest hashes only the worker-read leaves: a
//! change to a controller-only key does not roll the worker fleet.

/// What the worker does with one configuration key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadKind {
    /// A code path in the worker process, or in a child it spawns, uses the value.
    Worker,
    /// The worker behaves identically for every value; `why` names the consumer.
    Controller {
        /// The controller code that consumes the key, or why nothing does.
        why: &'static str,
    },
    /// The key's value is a section with its own classification.
    Nested {
        /// The classified keys of the section.
        fields: &'static [WorkerField],
        /// Whether the section's mere presence changes the worker, even when it renders no
        /// worker-read key: selecting a plugin is a read, and so is enabling an optional policy
        /// table.
        presence: bool,
    },
}

/// One key of a section and what the worker does with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerField {
    /// The key as it is written in the configuration file.
    pub key: &'static str,
    /// What the worker does with it.
    pub kind: ReadKind,
}

/// A configuration section whose keys are classified by what a worker reads; derive it with
/// `#[derive(WorkerReads)]`.
///
/// Every field carries exactly one of `#[worker_reads(worker)]`,
/// `#[worker_reads(controller = "why")]`, `#[worker_reads(nested)]` and
/// `#[worker_reads(nested, presence)]` (a section whose presence alone changes the worker). A
/// struct-level `#[worker_reads(controller = "why")]` classifies every field as controller-only. The key is
/// the field's `#[serde(rename = "..")]`, else its name.
///
/// ```
/// use gang_types::{ReadKind, WorkerReads};
///
/// #[derive(WorkerReads)]
/// struct Section {
///     #[worker_reads(worker)]
///     limit: u32,
///     #[worker_reads(controller = "read only by the scheduler")]
///     retries: u32,
/// }
///
/// assert_eq!(Section::FIELDS.len(), 2);
/// assert_eq!(Section::FIELDS[0].kind, ReadKind::Worker);
/// ```
///
/// A field without a classification does not compile:
///
/// ```compile_fail
/// use gang_types::WorkerReads;
///
/// #[derive(WorkerReads)]
/// struct Section {
///     limit: u32,
/// }
/// ```
pub trait WorkerReads {
    /// The classified keys of the section, in declaration order.
    const FIELDS: &'static [WorkerField];
}

impl<T: WorkerReads> WorkerReads for Option<T> {
    const FIELDS: &'static [WorkerField] = T::FIELDS;
}

/// Appends the dotted paths of the worker-read leaves of `fields` under `prefix` to `out`, in
/// declaration order. An empty `prefix` names the configuration root.
pub fn worker_paths(prefix: &str, fields: &[WorkerField], out: &mut Vec<String>) {
    for field in fields {
        let path = child_path(prefix, field.key);
        match field.kind {
            ReadKind::Worker => out.push(path),
            ReadKind::Controller { .. } => {}
            ReadKind::Nested { fields, .. } => worker_paths(&path, fields, out),
        }
    }
}

/// Appends the dotted paths of the sections of `fields` under `prefix` whose presence alone
/// changes the worker, in declaration order, parents before their children.
pub fn worker_present_paths(prefix: &str, fields: &[WorkerField], out: &mut Vec<String>) {
    for field in fields {
        let ReadKind::Nested { fields, presence } = field.kind else {
            continue;
        };
        let path = child_path(prefix, field.key);
        if presence {
            out.push(path.clone());
        }
        worker_present_paths(&path, fields, out);
    }
}

fn child_path(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_owned()
    } else {
        format!("{prefix}.{key}")
    }
}
