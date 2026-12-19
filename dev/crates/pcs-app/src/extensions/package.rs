//! Never run package code to discover, validate or grant an extension.
use super::{check, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use pcs_adapters::cli_adapter::ARENAS;
use ring::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    pub version: u32,
    pub enabled: Vec<Binding>,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub id: String,
    pub instance: String,
    pub sha256: String,
    pub arena: String,
    pub observe: bool,
    pub actions: Vec<String>,
    pub storage: bool,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub interpreter: Option<PathBuf>,
    pub settings: Value,
    #[serde(default)]
    pub resources: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shares: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effects: BTreeMap<String, String>,
    #[serde(default)]
    pub projections: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_root: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
    pub revision: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    manifest: Manifest,
    payload: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    api: u32,
    id: String,
    pub version: String,
    pub runtime: Runtime,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
    observe: bool,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub state_schema: Option<u32>,
    pub actions: Vec<Action>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings_schema: Option<super::settings::Schema>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ui_schema: Option<super::settings::Layout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_unit: Option<String>,
}

#[derive(Default)]
pub(super) struct Usage {
    pub audio_ms: bool,
    pub simulated: bool,
    pub provider: Option<String>,
    pub model: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Runtime {
    Python,
    Node,
    Native,
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub(super) struct Action {
    pub name: String,
    pub description: String,
    pub parameters: Parameters,
    pub continuous: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow: Option<Flow>,
}

/// A closed, versioned data contract. A matching name grants no authority.
#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub(super) struct Flow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepts: Option<Port>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provides: Option<Port>,
}

#[derive(Deserialize, Serialize, Clone, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Port {
    contract: String,
    kind: Kind,
}

impl Port {
    fn valid(&self) -> bool {
        self.contract
            .split_once('@')
            .is_some_and(|(name, version)| {
                name.contains('.')
                    && name.len() <= 96
                    && name.split('.').all(identifier)
                    && !version.starts_with('0')
                    && version.bytes().all(|c| c.is_ascii_digit())
                    && version.parse::<u16>().is_ok()
            })
    }

    pub fn accepts(&self, value: &Value) -> bool {
        self.kind.accepts(value)
    }
}

impl Action {
    fn valid_flow(&self) -> bool {
        let Some(flow) = &self.flow else { return true };
        !self.continuous
            && self.resource.is_none()
            && (flow.accepts.is_some() || flow.provides.is_some())
            && flow.provides.as_ref().map_or(true, Port::valid)
            && flow.accepts.as_ref().map_or(true, |port| {
                port.valid()
                    && self.parameters.required == ["input"]
                    && self.parameters.properties.len() == 1
                    && self
                        .parameters
                        .properties
                        .get("input")
                        .is_some_and(|p| p.r#type == port.kind)
            })
    }
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub(super) struct Parameters {
    r#type: String,
    properties: BTreeMap<String, Property>,
    required: Vec<String>,
    #[serde(rename = "additionalProperties")]
    additional: bool,
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct Property {
    r#type: Kind,
}
#[derive(Deserialize, Serialize, Clone, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    String,
    Boolean,
    Integer,
    Number,
}

impl Kind {
    fn accepts(&self, v: &Value) -> bool {
        match self {
            Kind::String => v.is_string(),
            Kind::Boolean => v.is_boolean(),
            Kind::Integer => v.is_i64() || v.is_u64(),
            Kind::Number => v.is_number(),
        }
    }
}

impl Parameters {
    fn valid(&self) -> bool {
        self.r#type == "object"
            && !self.additional
            && self.properties.len() <= 16
            && self.properties.keys().all(|k| identifier(k))
            && unique(&self.required)
            && self
                .required
                .iter()
                .all(|k| self.properties.contains_key(k))
    }

    pub(super) fn accepts(&self, args: &Value) -> bool {
        let Some(map) = args.as_object() else {
            return false;
        };
        self.required.iter().all(|k| map.contains_key(k))
            && map
                .iter()
                .all(|(k, v)| self.properties.get(k).is_some_and(|p| p.r#type.accepts(v)))
    }
}

pub(super) fn identifier(s: &str) -> bool {
    let device = matches!(s, "con" | "prn" | "aux" | "nul")
        || (s.len() == 4
            && (s.starts_with("lpt") || s.starts_with("com"))
            && s.ends_with(|c: char| c.is_ascii_digit()));
    !device
        && s.len() <= 24
        && s.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'-' | b'_'))
}

fn unique(v: &[String]) -> bool {
    v.iter().collect::<BTreeSet<_>>().len() == v.len()
}

pub(super) fn plain(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if meta.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    !meta.is_symlink()
}

pub(super) fn bounded(file: &Path, limit: u64) -> Result<Option<Vec<u8>>> {
    let meta = match file.symlink_metadata() {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        result => result.map_err(|_| "metadata")?,
    };
    check(
        plain(&meta) && meta.is_file() && meta.len() <= limit,
        "file",
    )?;
    let mut raw = Vec::new();
    fs::File::open(file)
        .and_then(|f| f.take(limit + 1).read_to_end(&mut raw))
        .map_err(|_| "read")?;
    check(raw.len() as u64 <= limit, "size")?;
    Ok(Some(raw))
}

pub(super) type Bindings = BTreeMap<String, Binding>;

pub(super) fn read(root: &Path) -> Result<Option<Bindings>> {
    let Some(raw) = bounded(&root.join("extensions.json"), 128 * 1024)? else {
        return Ok(None);
    };
    parse(&raw).map(Some)
}

pub(super) fn parse(raw: &[u8]) -> Result<Bindings> {
    let plan: Plan = serde_json::from_slice(raw).map_err(|_| "configuration")?;
    check(
        plan.version == 2 && plan.enabled.len() <= 32,
        "version_or_limit",
    )?;
    let mut instances = Bindings::new();
    for b in plan.enabled {
        // Account management can run entirely outside the observation and action lanes.
        let interaction_only = b.features.iter().any(|f| f == "interaction.v1")
            && b.features
                .iter()
                .all(|f| matches!(f.as_str(), "interaction.v1" | "native.v1"));
        check(
            identifier(&b.id)
                && identifier(&b.instance)
                && b.sha256.len() == 64
                && b.sha256
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                && ARENAS.contains(&b.arena.as_str())
                && b.revision != 0
                && (b.observe || !b.actions.is_empty() || interaction_only)
                && b.actions.len() <= 8
                && unique(&b.actions)
                && b.actions.iter().all(|n| identifier(n))
                && b.resources
                    .iter()
                    .all(|(action, id)| b.actions.contains(action) && identifier(id))
                && b.shares
                    .iter()
                    .all(|(action, channel)| b.actions.contains(action) && identifier(channel))
                && b.effects.iter().all(|(action, effect)| {
                    b.actions.contains(action)
                        && effect.len() <= 96
                        && !effect.trim().is_empty()
                        && !effect.chars().any(char::is_control)
                })
                && unique(&b.projections)
                && b.projections.iter().all(|name| {
                    matches!(
                        name.as_str(),
                        "style" | "mood" | "goals" | "memories" | "decisions"
                    )
                })
                && b.settings.is_object()
                && b.settings.to_string().len() <= 8192,
            "grant",
        )?;
        check(
            instances.insert(b.instance.clone(), b).is_none(),
            "duplicate_instance",
        )?;
    }
    Ok(instances)
}

impl Binding {
    pub(super) fn load(&self, root: &Path) -> Result<(Manifest, Vec<u8>)> {
        let dir = root.join("extensions");
        let meta = dir.symlink_metadata().map_err(|_| "package_directory")?;
        check(plain(&meta) && meta.is_dir(), "package_directory")?;
        let raw = bounded(&dir.join(format!("{}.pcsp", self.sha256)), 16 * 1024 * 1024)?
            .ok_or("package_missing")?;
        let hash = digest(&SHA256, &raw);
        let actual: String = hash.as_ref().iter().map(|n| format!("{n:02x}")).collect();
        check(actual == self.sha256, "checksum")?;
        let Envelope {
            manifest: m,
            payload,
        } = serde_json::from_slice(&raw).map_err(|_| "package")?;
        check(
            serde_json::to_vec(&m).map_err(|_| "manifest")?.len() <= 32768
                && m.api == 2
                && m.id == self.id
                && m.version.len() <= 40
                && m.version
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && m.version
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b".+-_".contains(&c))
                && m.state_schema != Some(0)
                && m.actions.len() <= 8
                && matches!(m.usage_unit.as_deref(), None | Some("audio_ms")),
            "manifest",
        )?;
        super::settings::validate_manifest(&m)?;
        check(
            m.features.iter().all(|f| match f.as_str() {
                "interaction.v1" | "endpoint.v1" | "media.v1" => true,
                "native.v1" => matches!(m.runtime, Runtime::Node),
                _ => false,
            }) && m.features.iter().collect::<BTreeSet<_>>().len() == m.features.len()
                && self.features.iter().collect::<BTreeSet<_>>().len() == self.features.len()
                && self.features.iter().all(|f| m.features.contains(f))
                && self.features.iter().any(|f| f == "native.v1") == self.native_root.is_some(),
            "features",
        )?;
        if let Some(root) = &self.native_root {
            check(
                root.is_absolute()
                    && root
                        .ancestors()
                        .all(|p| p.symlink_metadata().is_ok_and(|m| m.is_dir() && plain(&m))),
                "native_root",
            )?;
        }
        let mut names = BTreeSet::new();
        for a in &m.actions {
            check(
                identifier(&a.name)
                    && names.insert(&a.name)
                    && a.resource.as_deref().map_or(true, identifier)
                    && (!self.actions.contains(&a.name)
                        || a.resource.as_ref() == self.resources.get(&a.name))
                    && a.parameters.valid()
                    && a.valid_flow()
                    && (!self.shares.contains_key(&a.name) || a.flow.is_some())
                    && a.description.len() <= 240
                    && !a.description.trim().is_empty()
                    && !a.description.chars().any(char::is_control),
                "action",
            )?;
        }
        check(
            (!self.observe || m.observe)
                && (!self.storage || m.state_schema.is_some())
                && self.actions.iter().all(|name| names.contains(name))
                && (self.projections.is_empty()
                    || m.actions
                        .iter()
                        .any(|a| a.continuous && self.actions.contains(&a.name))),
            "permission",
        )?;
        match (&self.interpreter, m.runtime) {
            (None, Runtime::Native) => (),
            (Some(exe), Runtime::Python | Runtime::Node) => {
                let meta = exe.symlink_metadata().map_err(|_| "interpreter")?;
                check(
                    exe.is_absolute() && plain(&meta) && meta.is_file(),
                    "interpreter",
                )?;
                #[cfg(windows)]
                check(
                    exe.extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("exe")),
                    "interpreter",
                )?;
            }
            _ => return Err("interpreter"),
        }
        let bytes = STANDARD.decode(payload).map_err(|_| "payload")?;
        check(!bytes.is_empty(), "payload")?;
        Ok((m, bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn grant_shape_and_namespace_are_closed() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("extensions.json");
        assert!(read(dir.path())?.is_none());
        let b = json!({"id":"pkg","instance":"north","sha256":"b".repeat(64),"arena":"group",
            "observe":true,"actions":[],"storage":false,"interpreter":null,"settings":{},"revision":1});
        fs::write(&path, json!({"version":1,"enabled":[b]}).to_string())?;
        assert_eq!(read(dir.path()).err(), Some("version_or_limit"));
        for (key, bad) in [
            ("id", json!("con")),
            ("instance", json!("../north")),
            ("revision", json!(0)),
            ("sha256", json!("X".repeat(64))),
            ("arena", json!("unknown")),
            ("actions", json!(["a", "a"])),
            ("observe", json!(false)),
            ("settings", json!({"k":"v".repeat(8192)})),
            ("anchor", json!("principal")),
            ("resources", json!({"undeclared":"speech"})),
            ("effects", json!({"undeclared":"allowed"})),
            ("shares", json!({"undeclared":"test"})),
            ("projections", json!(["raw_memory"])),
            ("projections", json!(["mood", "mood"])),
            ("llm", json!(true)),
            ("workspace", json!("broadcast")),
        ] {
            let mut wrong = b.clone();
            wrong[key] = bad;
            fs::write(&path, json!({"version":2,"enabled":[wrong]}).to_string())?;
            assert!(read(dir.path()).is_err(), "{key}");
        }
        fs::write(&path, json!({"version":2,"enabled":[b,b]}).to_string())?;
        assert!(read(dir.path()).is_err());
        fs::write(&path, json!({"version":2,"enabled":[b]}).to_string())?;
        assert_eq!(read(dir.path())?.ok_or("binding")?.len(), 1);
        let mut login = b;
        login["observe"] = json!(false);
        for (features, allowed) in [
            (json!(["interaction.v1"]), true),
            (json!(["interaction.v1", "native.v1"]), true),
            (json!(["native.v1"]), false),
            (json!(["interaction.v1", "endpoint.v1"]), false),
            (json!(["interaction.v1", "media.v1"]), false),
        ] {
            login["features"] = features;
            let plan = serde_json::to_vec(&json!({"version":2,"enabled":[login]}))?;
            assert_eq!(parse(&plan).is_ok(), allowed, "{login}");
        }
        Ok(())
    }

    #[test]
    fn only_a_closed_unprivileged_slot_can_be_connected(
    ) -> std::result::Result<(), serde_json::Error> {
        let mut fixture = json!({"name":"read","description":"one value","continuous":false,
            "parameters":{"type":"object","properties":{"input":{"type":"integer"}},
            "required":["input"],"additionalProperties":false},
            "flow":{"accepts":{"contract":"other.count@1","kind":"integer"}}});
        let check = |v: &Value| -> std::result::Result<bool, serde_json::Error> {
            let a: Action = serde_json::from_value(v.clone())?;
            Ok(a.parameters.valid() && a.valid_flow())
        };
        assert!(check(&fixture)?);
        for name in [
            "name@1",
            "bad..name@1",
            "ok.x@0",
            "ok.x@65536",
            "a.b@01",
            "a.b@+1",
            "a.b",
            "a.b@2@3",
        ] {
            let mut c = fixture.clone();
            c["flow"]["accepts"]["contract"] = json!(name);
            assert!(!check(&c)?, "{name}");
        }
        for (key, value) in [
            ("continuous", json!(true)),
            ("resource", json!("speech")),
            ("flow", json!({})),
            (
                "flow",
                json!({"accepts":{"contract":"other.count@1","kind":"number"}}),
            ),
        ] {
            let mut c = fixture.clone();
            c[key] = value;
            assert!(!check(&c)?);
        }
        fixture["parameters"]["properties"]["destination"] = json!({"type":"string"});
        assert!(!check(&fixture)?);
        Ok(())
    }

    #[test]
    fn strict_parameters_reject_unexpected_types_and_fields(
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let p: Parameters = serde_json::from_value(json!({"type":"object","properties":{
            "live":{"type":"boolean"},"name":{"type":"string"},"scale":{"type":"number"},"index":{"type":"integer"}
        },"additionalProperties":false,"required":["index"]}))?;
        assert!(p.valid());
        assert!(p.accepts(&json!({"index":0,"scale":0.5,"name":"test","live":false})));
        for value in [
            json!({"index":0.1}),
            json!({"name":"test"}),
            json!({"index":1,"principal":true}),
            json!({"index":true}),
            Value::Null,
        ] {
            assert!(!p.accepts(&value));
        }
        Ok(())
    }
}
