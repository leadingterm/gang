//! `#[derive(WorkerReads)]`: the classified keys of a section and the worker-read paths they name.

use gang_types::{ReadKind, WorkerField, WorkerReads, worker_paths, worker_present_paths};
use serde::Deserialize;

#[derive(Debug, Deserialize, WorkerReads)]
struct Leaf {
    #[worker_reads(worker)]
    size: u32,
    #[worker_reads(controller = "read only by the scheduler")]
    retries: u32,
}

#[derive(Debug, Deserialize, WorkerReads)]
struct Middle {
    #[worker_reads(nested)]
    leaf: Leaf,
    #[worker_reads(worker)]
    mode: String,
}

#[derive(Debug, Deserialize, WorkerReads)]
struct Section {
    #[worker_reads(worker)]
    region: String,
    #[worker_reads(controller = "read only by the fleet loop")]
    poll_interval: u32,
    #[worker_reads(nested)]
    middle: Middle,
    #[worker_reads(nested, presence)]
    optional: Option<Leaf>,
    #[serde(rename = "kebab-key")]
    #[worker_reads(worker)]
    renamed: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[worker_reads(worker)]
    r#type: Option<String>,
}

#[derive(Debug, Deserialize, WorkerReads)]
#[worker_reads(controller = "never read by a worker")]
struct ControllerOnly {
    one: u32,
    two: u32,
}

#[derive(WorkerReads)]
struct Empty {}

fn paths(prefix: &str, fields: &[WorkerField]) -> Vec<String> {
    let mut out = Vec::new();
    worker_paths(prefix, fields, &mut out);
    out
}

#[test]
fn fields_keep_declaration_order_and_classification() {
    let keys: Vec<&str> = Section::FIELDS.iter().map(|field| field.key).collect();
    assert_eq!(
        keys,
        [
            "region",
            "poll_interval",
            "middle",
            "optional",
            "kebab-key",
            "type"
        ]
    );
    assert_eq!(Section::FIELDS[0].kind, ReadKind::Worker);
    assert_eq!(
        Section::FIELDS[1].kind,
        ReadKind::Controller {
            why: "read only by the fleet loop"
        }
    );
    assert_eq!(
        Section::FIELDS[2].kind,
        ReadKind::Nested {
            fields: Middle::FIELDS,
            presence: false
        }
    );
    assert_eq!(
        Section::FIELDS[3].kind,
        ReadKind::Nested {
            fields: Leaf::FIELDS,
            presence: true
        }
    );
}

#[test]
fn paths_name_the_worker_leaves_only() {
    assert_eq!(
        paths("provisioner.aws", Section::FIELDS),
        [
            "provisioner.aws.region",
            "provisioner.aws.middle.leaf.size",
            "provisioner.aws.middle.mode",
            "provisioner.aws.optional.size",
            "provisioner.aws.kebab-key",
            "provisioner.aws.type",
        ]
    );
}

#[derive(Deserialize, WorkerReads)]
struct Outer {
    #[worker_reads(nested, presence)]
    section: Section,
    #[worker_reads(nested)]
    plain: Middle,
}

fn present(prefix: &str, fields: &[WorkerField]) -> Vec<String> {
    let mut out = Vec::new();
    worker_present_paths(prefix, fields, &mut out);
    out
}

#[test]
fn present_paths_name_the_presence_significant_sections_at_any_depth() {
    assert_eq!(present("x", Section::FIELDS), ["x.optional"]);
    assert_eq!(
        present("x", Outer::FIELDS),
        ["x.section", "x.section.optional"]
    );
    assert!(present("x", Leaf::FIELDS).is_empty());
    assert_eq!(present("", Section::FIELDS), ["optional"]);
}

#[test]
fn presence_does_not_add_or_remove_worker_leaves() -> Result<(), toml::de::Error> {
    let outer: Outer = toml::from_str(
        "[section]\nregion = \"eu\"\npoll_interval = 1\nkebab-key = 2\n\
         [section.middle]\nmode = \"m\"\n[section.middle.leaf]\nsize = 1\nretries = 1\n\
         [plain]\nmode = \"p\"\n[plain.leaf]\nsize = 2\nretries = 2\n",
    )?;
    assert_eq!(
        (outer.section.region.as_str(), outer.plain.mode.as_str()),
        ("eu", "p")
    );
    assert_eq!(
        paths("", Outer::FIELDS).len(),
        paths("", Section::FIELDS).len() + paths("", Middle::FIELDS).len()
    );
    Ok(())
}

#[test]
fn an_empty_prefix_names_the_root() {
    assert_eq!(paths("", Leaf::FIELDS), ["size"]);
}

#[test]
fn option_shares_the_classification_of_its_content() {
    assert_eq!(<Option<Leaf> as WorkerReads>::FIELDS, Leaf::FIELDS);
}

#[test]
fn a_controller_struct_has_no_worker_paths() {
    assert!(ControllerOnly::FIELDS.iter().all(|field| matches!(
        field.kind,
        ReadKind::Controller {
            why: "never read by a worker"
        }
    )));
    assert_eq!(ControllerOnly::FIELDS.len(), 2);
    assert!(paths("x", ControllerOnly::FIELDS).is_empty());
}

#[test]
fn a_struct_without_fields_has_no_paths() {
    assert!(Empty::FIELDS.is_empty());
    assert!(paths("x", Empty::FIELDS).is_empty());
}

#[test]
fn paths_append_to_the_output() {
    let mut out = vec!["existing".to_owned()];
    worker_paths("a", Leaf::FIELDS, &mut out);
    assert_eq!(out, ["existing", "a.size"]);
}

#[test]
fn declared_keys_are_the_keys_the_file_uses() -> Result<(), toml::de::Error> {
    let text = "region = \"eu\"\npoll_interval = 3\nkebab-key = 7\ntype = \"t\"\n\
                [middle]\nmode = \"fast\"\n[middle.leaf]\nsize = 1\nretries = 2\n\
                [optional]\nsize = 5\nretries = 6\n";
    let section: Section = toml::from_str(text)?;
    assert_eq!(section.renamed, 7);
    assert_eq!(section.r#type.as_deref(), Some("t"));
    assert_eq!(
        (
            section.region.as_str(),
            section.poll_interval,
            section.middle.mode.as_str()
        ),
        ("eu", 3, "fast")
    );
    assert_eq!(
        (section.middle.leaf.size, section.middle.leaf.retries),
        (1, 2)
    );
    assert_eq!(
        section.optional.map(|leaf| (leaf.size, leaf.retries)),
        Some((5, 6))
    );
    let table: toml::Table = text.parse()?;
    for field in Section::FIELDS {
        assert!(
            table.contains_key(field.key),
            "no `{}` in the file",
            field.key
        );
    }
    let controller: ControllerOnly = toml::from_str("one = 1\ntwo = 2\n")?;
    assert_eq!(controller.one + controller.two, 3);
    Ok(())
}
