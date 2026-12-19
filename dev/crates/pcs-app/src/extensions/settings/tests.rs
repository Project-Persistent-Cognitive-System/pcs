use super::*;
use tempfile::TempDir;

fn manifest() -> Value {
    json!({
      "api":2,"id":"demo","version":"2","runtime":"native","observe":true,"state_schema":null,"actions":[],
      "settings_schema":{"type":"object","required":["vendor","key","audio"],"properties":{
        "vendor":{"type":"string","default":"local","enum":["local","cloud","other"]},
        "key":{"type":"string"},"audio":{"type":"string"},
        "voice":{"type":"string","enum":["one","two"]},"tail":{"type":"integer","minimum":0,"maximum":100},
        "pcs":{"type":"string"},"model":{"type":"string"},"routes":{"type":"array"},"generation":{"type":"object"},
        "modes":{"type":"array","enum":["audio","text"]},"pricing":{"type":"string","enum":["a","b"]}
      }},
      "usage_unit":"audio_ms",
      "ui_schema":{
        "catalog":{"providers":[{"id":"local","label":"Local","simulated":true},{"id":"cloud","label":"Cloud"},{"id":"other","label":"Other"}],
          "models":[{"id":"fake","provider":"local","label":"Fake","kind":"audio"}]},
        "pages":[{"id":"first","title":"Start","groups":[{"title":"Configure","fields":[
          {"key":"vendor","label":"Provider","widget":"provider-picker","source":"private"},
          {"key":"key","label":"Key","widget":"credential","visible_if":{"field":"vendor","in":["cloud","other"]}},
          {"key":"audio","label":"PCM","widget":"media-resource","visible_if":{"field":"vendor","in":["cloud","other"]}},
          {"key":"voice","label":"Speaker","widget":"voice-picker","visible_if":{"field":"vendor","equals":"local"}},
          {"key":"tail","label":"Tail","widget":"number"}
        ]}]},{"id":"models","title":"Routing","groups":[{"title":"Advanced","fields":[
          {"key":"pcs","label":"PCS","widget":"provider-picker","source":"pcs"},
          {"key":"model","label":"Model","widget":"model-picker","provider_field":"pcs"},
          {"key":"routes","label":"Route","widget":"route-editor","provider_field":"pcs"},
          {"key":"generation","label":"Params","widget":"generation-parameters"},
          {"key":"modes","label":"Modalities","widget":"modality-selector"},
          {"key":"pricing","label":"Pricing","widget":"pricing-profile"}
        ]}]}]
      }
    })
}

fn catalog() -> Value {
    json!({"providers":[{"id":"first","label":"p"}],"models":[
        {"id":"m1","label":"first model","provider":"first","kind":"chat"},
        {"id":"m2","label":"second model","provider":"other","kind":"chat"}]})
}

struct Demo(TempDir);
impl Demo {
    fn setup() -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        fs::create_dir(path.join("extensions"))?;
        let bytes = json!({"manifest":manifest(),"payload":"AQID"}).to_string();
        let sha = digest(&SHA256, bytes.as_bytes())
            .as_ref()
            .iter()
            .map(|n| format!("{n:02x}"))
            .collect::<String>();
        fs::write(path.join("extensions").join(format!("{sha}.pcsp")), bytes)?;
        let binding = |name: &str| {
            json!({"instance":name,"id":"demo","settings":{"cli_only":"hidden"},"sha256":sha,"actions":[],
            "arena":"group","observe":true,"storage":false,"interpreter":null,"revision":1})
        };
        fs::write(
            path.join("extensions.json"),
            json!({"version":2,"enabled":[binding("one"),binding("two")]}).to_string(),
        )?;
        Ok(Self(dir))
    }
    fn call(&self, op: &str, id: &str, body: Value) -> Api<Value> {
        handle(self.0.path(), catalog, op, id, &body)
    }
}

#[test]
fn malformed_schemas_never_register() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut bad = manifest();
    bad["settings_schema"]["properties"]["key"]["default"] = json!("token");
    assert!(validate_manifest(&serde_json::from_value(bad)?).is_err());
    let mut bad = manifest();
    bad["ui_schema"]["pages"][0]["groups"][0]["fields"][0]["visible_if"] =
        json!({"field":"vendor","equals":"local"});
    assert!(validate_manifest(&serde_json::from_value(bad)?).is_err());
    let mut bad = manifest();
    bad["ui_schema"]["catalog"]["providers"][0]["api_key"] = json!("secret");
    assert!(serde_json::from_value::<Manifest>(bad).is_err());
    Ok(())
}

#[test]
fn catalog_constraints_and_conflicts_are_checked_before_publish(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let app = Demo::setup()?;
    let get = app.call("get", "one", Value::Null).expect("read");
    assert_eq!(get["settings"], json!({"vendor":"local"}));
    let revision = &get["revision"];
    let validate = |settings: &Value| {
        app.call(
            "validate",
            "one",
            json!({"revision":revision,"settings":settings}),
        )
    };
    for value in [
        json!({"key":"bad"}),
        json!({"tail":101}),
        json!({"other":"bad"}),
        json!({"vendor":"cloud"}),
        json!({"pcs":"first","model":"m2"}),
        json!({"routes":["m1","m1"]}),
        json!({"modes":["text","video"]}),
        json!({"generation":{"temperature":3}}),
        json!({"pricing":"bad"}),
    ] {
        assert_eq!(
            validate(&value).expect("diagnosis")["valid"],
            false,
            "{value}"
        );
    }
    let settings = json!({"pcs":"first","model":"m1","routes":["m1"],"generation":{"temperature":0.2},
        "pricing":"a","voice":"one","modes":["text","audio"],"tail":50});
    let preview = validate(&settings).expect("validate");
    assert_eq!(preview["valid"], true);
    assert_eq!(preview["requires_confirmation"], true);
    let mut cmd = json!({"revision":revision,"settings":settings,"confirm":false});
    assert_eq!(app.call("save", "one", cmd.clone()), Err(422));
    cmd["confirm"] = json!(true);
    assert_eq!(
        handle(app.0.path(), || json!({}), "save", "one", &cmd),
        Err(409)
    );
    let lock = lock(app.0.path()).expect("writer lock");
    assert_eq!(app.call("save", "one", cmd.clone()), Err(409));
    drop(lock);
    let saved = app.call("save", "one", cmd.clone()).expect("save");
    assert_eq!(saved["state"], "pending");
    assert_ne!(saved["revision"], get["revision"]);
    assert_eq!(app.call("save", "one", cmd.clone()), Err(409));
    cmd["revision"] = saved["revision"].clone();
    assert_eq!(
        app.call("save", "one", cmd).expect("no-op")["revision"],
        saved["revision"]
    );
    let data = package::read(app.0.path())?.ok_or("missing")?;
    assert_eq!(data["one"].revision, 2);
    assert_eq!(data["two"].revision, 1);
    assert_eq!(data["one"].settings["cli_only"], "hidden");
    let (m, _) = data["one"].load(app.0.path())?;
    let run = activation(app.0.path(), &data["one"], &m)?;
    assert!(run.usage.simulated && run.usage.audio_ms);
    assert_eq!(run.usage.model.as_deref(), Some("fake"));
    Ok(())
}

#[test]
fn secret_and_pcm_staged_for_one_field_and_instance_only(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let app = Demo::setup()?;
    let root = app.0.path();
    // A different instance owns a live native session in the same private root.
    let bindings = package::read(root)?.ok_or("missing")?;
    let native = super::super::communication::private_directory(root, &bindings["two"])?;
    fs::write(native.join("session"), b"untouched")?;
    let get = app.call("get", "one", Value::Null).expect("read");
    let revision = &get["revision"];
    let secret = json!({"revision":revision,"field":"key","value":"dummy-test-credential"});
    let key = app
        .call("credentials", "one", secret.clone())
        .expect("credential upload");
    assert!(!key.to_string().contains("dummy-test"));
    assert_eq!(app.call("resources", "one", secret), Err(422));
    for bad in ["UklGRg==", "AA==", "not-base64"] {
        assert_eq!(app.call("resources","one",json!({"revision":revision,"field":"audio","media_type":"audio/pcm","data_base64":bad})),Err(422));
    }
    let resource=app.call("resources","one",json!({"revision":revision,"field":"audio","media_type":"audio/pcm","data_base64":"AQI="})).expect("pcm");
    let settings = json!({"vendor":"cloud","key":key["reference"],"audio":resource["reference"]});
    let mut cmd = json!({"revision":revision,"settings":settings,"confirm":true});
    let read_two = app.call("get", "two", Value::Null).expect("read");
    cmd["revision"] = read_two["revision"].clone();
    assert_eq!(app.call("save", "two", cmd.clone()), Err(422));
    cmd["revision"] = revision.clone();
    let saved = app.call("save", "one", cmd.clone()).expect("save");
    for secret in ["dummy-test", "extensions-private.d", "hidden", "AQI="] {
        assert!(!saved.to_string().contains(secret));
        assert!(
            !fs::read_to_string(root.join("extensions.json"))?.contains(secret)
                || secret == "hidden"
        );
    }
    let data = package::read(root)?.ok_or("missing")?;
    let (m, _) = data["one"].load(root)?;
    let run = activation(root, &data["one"], &m)?;
    let resolved: Value = serde_json::from_slice(&run.settings)?;
    assert_eq!(
        fs::read(resolved["audio"].as_str().ok_or("media")?)?,
        [1, 2]
    );
    assert_eq!(
        fs::read_to_string(resolved["key"].as_str().ok_or("key")?)?,
        "dummy-test-credential"
    );
    cmd["revision"] = saved["revision"].clone();
    cmd["settings"]["vendor"] = json!("other");
    assert_eq!(app.call("save", "one", cmd.clone()), Err(422));
    cmd["settings"]["vendor"] = json!("local");
    let cleared = app.call("save", "one", cmd).expect("hide credentials");
    assert!(cleared["settings"].get("key").is_none());
    assert!(cleared["settings"].get("audio").is_none());
    assert_eq!(fs::read(native.join("session"))?, b"untouched");
    Ok(())
}

#[test]
fn only_managed_uploads_expire_or_consume_quota(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, SystemTime};

    let app = Demo::setup()?;
    let revision = app.call("get", "one", Value::Null).expect("read")["revision"].clone();
    let upload = || {
        app.call(
            "credentials",
            "one",
            json!({"revision":revision,"field":"key","value":"fixture"}),
        )
    };
    let staged = upload().expect("first upload");
    let private = app.0.path().join("extensions-private.d");
    let id = staged["reference"]
        .as_str()
        .ok_or("reference")?
        .strip_prefix("pcs-ref:")
        .ok_or("prefix")?;
    let sha = &package::read(app.0.path())?.ok_or("bindings")?["one"].sha256;
    let old = private.join(format!("{sha}.one.group.key.credential.{id}"));
    let unrelated = private.join(format!("other.credential.{id}"));
    let policy = private.join(format!("{sha}.access"));
    let expired = SystemTime::now() - Duration::from_secs(90_000);
    fs::File::options()
        .write(true)
        .open(&old)?
        .set_modified(expired)?;
    fs::File::create(&unrelated)?.set_modified(expired)?;
    fs::File::create(&policy)?.set_len(256 * 1024 * 1024)?;
    upload().expect("only managed assets count");
    assert!(!old.exists());
    assert!(unrelated.is_file() && policy.is_file());

    fs::File::create(&old)?.set_len(256 * 1024 * 1024)?;
    assert_eq!(upload(), Err(413));
    fs::remove_file(&old)?;
    fs::create_dir(private.join("unexpected"))?;
    assert_eq!(upload(), Err(500));
    #[cfg(unix)]
    {
        fs::remove_dir(private.join("unexpected"))?;
        std::os::unix::fs::symlink(app.0.path(), private.join(sha))?;
        assert_eq!(upload(), Err(500));
    }
    Ok(())
}
