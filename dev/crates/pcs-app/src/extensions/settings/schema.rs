//! A closed, declarative subset. No script, expression, path, HTML or host URL is evaluated.
use super::super::{
    check,
    package::{identifier, Manifest},
    Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Schema {
    r#type: String,
    pub(super) properties: BTreeMap<String, Property>,
    required: Vec<String>,
    #[serde(default, rename = "additionalProperties")]
    additional: bool,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Property {
    r#type: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    r#enum: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    minimum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    maximum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxLength")]
    max_length: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) default: Option<Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Layout {
    pages: Vec<Page>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) catalog: Option<Catalog>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Catalog {
    providers: Vec<Provider>,
    models: Vec<Model>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    id: String,
    label: String,
    #[serde(default)]
    simulated: bool,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Model {
    id: String,
    label: String,
    provider: String,
    kind: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Page {
    id: String,
    title: String,
    groups: Vec<Group>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Group {
    title: String,
    fields: Vec<Field>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Field {
    pub(super) key: String,
    label: String,
    pub(super) widget: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    help: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) visible_if: Option<Condition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) provider_field: Option<String>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Condition {
    pub(super) field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    equals: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    r#in: Option<Vec<Value>>,
}

fn label(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 512 && !s.chars().any(char::is_control)
}
fn unique_names(list: &[String]) -> bool {
    list.iter().collect::<BTreeSet<_>>().len() == list.len()
}

impl Layout {
    // Only closed private catalog IDs can reach the untrusted usage ledger.
    pub(super) fn attribution(&self, values: &Value) -> Option<(String, String, bool)> {
        let catalog = self.catalog.as_ref()?;
        let mut providers = self
            .fields()
            .filter(|f| f.widget == "provider-picker" && f.private());
        let field = providers.next()?;
        if providers.next().is_some() {
            return None;
        }
        let id = values.get(&field.key)?.as_str()?;
        let mut models = catalog.models.iter().filter(|m| m.provider == id);
        let model = models.next()?;
        if models.next().is_some() {
            return None;
        }
        let simulated = catalog.providers.iter().find(|p| p.id == id)?.simulated;
        Some((model.provider.clone(), model.id.clone(), simulated))
    }
    pub(super) fn fields(&self) -> impl Iterator<Item = &Field> {
        self.pages
            .iter()
            .flat_map(|p| p.groups.iter())
            .flat_map(|g| g.fields.iter())
    }

    pub(super) fn published(&self) -> bool {
        self.fields().any(|f| f.reference() && !f.private())
    }
}

impl Field {
    pub(super) fn managed(&self) -> bool {
        matches!(self.widget.as_str(), "credential" | "media-resource")
    }
    pub(super) fn reference(&self) -> bool {
        matches!(
            self.widget.as_str(),
            "provider-picker" | "model-picker" | "route-editor"
        )
    }
    pub(super) fn private(&self) -> bool {
        self.source.as_deref() == Some("private")
    }
    pub(super) fn visible(&self, values: &Map<String, Value>) -> bool {
        self.visible_if.as_ref().map_or(true, |c| {
            values.get(&c.field).is_some_and(|v| {
                c.equals.as_ref() == Some(v)
                    || c.r#in.as_ref().is_some_and(|items| items.contains(v))
            })
        })
    }
    pub(super) fn in_catalog(
        &self,
        value: &Value,
        catalog: &Value,
        values: &Map<String, Value>,
    ) -> bool {
        if !self.reference() {
            return true;
        }
        let data = if self.private() {
            &catalog["private"]
        } else {
            catalog
        };
        let provider = self.provider_field.as_ref().map(|k| values.get(k));
        let model = |id: &Value| {
            data["models"].as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|m| m["id"] == *id && provider.map_or(true, |v| v == Some(&m["provider"])))
            })
        };
        match self.widget.as_str() {
            "provider-picker" => data["providers"]
                .as_array()
                .is_some_and(|items| items.iter().any(|p| p["id"] == *value)),
            "route-editor" => value
                .as_array()
                .is_some_and(|items| items.iter().all(model)),
            _ => model(value),
        }
    }
    fn compatible(&self, p: &Property) -> bool {
        let kind = p.r#type.as_str();
        match self.widget.as_str() {
            "text" | "credential" | "media-resource" | "model-picker" | "provider-picker" => {
                kind == "string"
            }
            "select" | "voice-picker" | "pricing-profile" => {
                kind == "string" && !p.r#enum.is_empty()
            }
            "generation-parameters" => kind == "object",
            "modality-selector" => kind == "array" && !p.r#enum.is_empty(),
            "route-editor" => kind == "array",
            "number" => matches!(kind, "number" | "integer"),
            "switch" => kind == "boolean",
            _ => false,
        }
    }
}

impl Property {
    fn accepts(&self, v: &Value) -> bool {
        let string = |s: &str| {
            !s.chars().any(char::is_control)
                && s.chars().count() <= self.max_length.unwrap_or(2048)
                && (self.r#enum.is_empty() || self.r#enum.iter().any(|x| x == s))
        };
        match self.r#type.as_str() {
            "string" => v.as_str().is_some_and(string),
            "number" | "integer" => v.as_f64().is_some_and(|x| {
                (self.r#type == "number" || v.is_i64() || v.is_u64())
                    && self.minimum.map_or(true, |lo| x >= lo)
                    && self.maximum.map_or(true, |hi| x <= hi)
            }),
            "boolean" => v.is_boolean(),
            "object" => v
                .as_object()
                .is_some_and(|o| o.iter().all(|(k, x)| generation(k, x))),
            "array" => v.as_array().is_some_and(|a| {
                let mut set = BTreeSet::new();
                a.len() <= 32
                    && a.iter().all(|x| {
                        x.as_str()
                            .is_some_and(|s| !s.is_empty() && string(s) && set.insert(s))
                    })
            }),
            _ => false,
        }
    }
}

fn generation(key: &str, v: &Value) -> bool {
    match key {
        "temperature" => v.as_f64().is_some_and(|x| (0.0..=2.0).contains(&x)),
        "top_p" => v.as_f64().is_some_and(|x| (0.0..=1.0).contains(&x)),
        "presence_penalty" | "frequency_penalty" => {
            v.as_f64().is_some_and(|x| (-2.0..=2.0).contains(&x))
        }
        "max_tokens" | "max_output_tokens" => {
            v.as_u64().is_some_and(|x| (1..=1_048_576).contains(&x))
        }
        "seed" => v.as_i64().is_some_and(|x| i32::try_from(x).is_ok()),
        "reasoning_effort" => matches!(
            v.as_str(),
            Some("none" | "minimal" | "low" | "medium" | "high" | "xhigh")
        ),
        _ => false,
    }
}

impl Schema {
    pub(super) fn valid(&self, f: &Field, v: Option<&Value>) -> bool {
        let required = self.required.contains(&f.key);
        match v {
            None => !required,
            Some(value) => {
                self.properties[&f.key].accepts(value)
                    && (!required
                        || !(value.as_array().is_some_and(Vec::is_empty)
                            || value.as_str().is_some_and(|s| s.trim().is_empty())))
            }
        }
    }
}

pub(crate) fn validate_manifest(m: &Manifest) -> Result<()> {
    let (s, ui) = match (&m.settings_schema, &m.ui_schema) {
        (None, None) => return Ok(()),
        (Some(s), Some(ui)) => (s, ui),
        _ => return Err("settings_schema"),
    };
    check(
        s.r#type == "object"
            && !s.additional
            && (1..=64).contains(&s.properties.len())
            && unique_names(&s.required)
            && s.required.iter().all(|k| s.properties.contains_key(k))
            && (1..=16).contains(&ui.pages.len()),
        "settings_schema",
    )?;
    let mut pages = BTreeSet::new();
    for p in &ui.pages {
        check(
            identifier(&p.id)
                && pages.insert(&p.id)
                && label(&p.title)
                && !p.groups.is_empty()
                && p.groups
                    .iter()
                    .all(|g| label(&g.title) && !g.fields.is_empty()),
            "settings_page",
        )?;
    }
    if let Some(c) = &ui.catalog {
        let mut ids = BTreeSet::new();
        let mut models = BTreeSet::new();
        check(
            c.providers
                .iter()
                .all(|p| label(&p.id) && label(&p.label) && ids.insert(&p.id))
                && c.models.iter().all(|m| {
                    label(&m.id)
                        && label(&m.label)
                        && label(&m.kind)
                        && models.insert(&m.id)
                        && ids.contains(&m.provider)
                }),
            "settings_catalog",
        )?;
    }
    let mut seen = BTreeMap::<&str, &Field>::new();
    for f in ui.fields() {
        let p = s.properties.get(&f.key).ok_or("settings_property")?;
        check(
            identifier(&f.key)
                && label(&f.label)
                && f.help.as_ref().map_or(true, |s| label(s))
                && f.compatible(p)
                && matches!(f.source.as_deref(), None | Some("private" | "pcs"))
                && (f.source.is_none() || f.reference())
                && (!f.private() || ui.catalog.is_some())
                && (!f.managed()
                    || (p.default.is_none() && p.r#enum.is_empty() && p.max_length.is_none()))
                && (p.r#enum.is_empty() || matches!(p.r#type.as_str(), "string" | "array"))
                && p.r#enum.iter().all(|s| label(s))
                && unique_names(&p.r#enum)
                && p.max_length.map_or(true, |n| {
                    n <= 8192 && matches!(p.r#type.as_str(), "string" | "array")
                })
                && ((p.minimum.is_none() && p.maximum.is_none())
                    || matches!(p.r#type.as_str(), "number" | "integer"))
                && p.minimum.zip(p.maximum).map_or(true, |(lo, hi)| lo <= hi)
                && p.default.as_ref().map_or(true, |v| s.valid(f, Some(v))),
            "settings_field",
        )?;
        // Dependencies must point backwards in the declared order. This also excludes cycles.
        if let Some(c) = &f.visible_if {
            let parent = seen.get(c.field.as_str()).ok_or("settings_condition")?;
            let prop = &s.properties[&parent.key];
            check(
                !parent.managed()
                    && !matches!(prop.r#type.as_str(), "array" | "object")
                    && match (&c.equals, &c.r#in) {
                        (Some(v), None) => prop.accepts(v),
                        (None, Some(v)) => !v.is_empty() && v.iter().all(|x| prop.accepts(x)),
                        _ => false,
                    },
                "settings_condition",
            )?;
        }
        if let Some(k) = &f.provider_field {
            let parent = seen.get(k.as_str()).ok_or("settings_provider")?;
            check(
                matches!(f.widget.as_str(), "model-picker" | "route-editor")
                    && parent.widget == "provider-picker"
                    && parent.private() == f.private(),
                "settings_provider",
            )?;
        }
        check(seen.insert(&f.key, f).is_none(), "settings_duplicate")?;
    }
    check(seen.len() == s.properties.len(), "settings_coverage")
}
