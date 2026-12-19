//! Offline, directly signed waves isolate delivery from model choice.
use super::*;
use pcs_core::{clock::MonoMs, schema::ConsciousWave};
use reqwest::Method;
use uuid::Uuid;
type Test<T> = Result<T, Box<dyn std::error::Error>>;

const ENDPOINT: &str = r#"
import { serve } from "@pcs/plugin-sdk";
import {readFileSync,writeFileSync} from "node:fs";
import {join} from "node:path";
const peers=[{id:"person",kind:"direct",label:"Alex"},{id:"room",kind:"group",label:"Alex"}];
let received=0, link, connections=0;
function profile(ctx,state="online") {
  ctx.ports.send("interaction.v1",{op:"profile",state,account:"sample",peers});
}
await serve({
 sense(ctx){
    const input=ctx.native.resolve("probe.txt");
    const output=join(ctx.native.privateRoot,"scratch");
    writeFileSync(output,readFileSync(input));
    if(readFileSync(output,"utf8")!=="fixture")throw Error("mount");
    profile(ctx);
 },
 port(ctx,{channel,json:q,data}){
  const {op,session,seq}=q;
  const event=(op,fields)=>ctx.ports.send("endpoint.v1",{op,peer:"person",...fields});
  if(channel==="interaction.v1"){
    if(op==="logout")profile(ctx,"offline");
    return {json:{state:op==="logout"?"offline":op==="cancel"?"cancelled":"online",reason:"SECRET_MUST_NOT_ESCAPE"}};
  }
  if(op==="access" && q.peers.some(p=>p.id==="person"&&p.answer))event("incoming",{call:"offer"});
  if(op==="send"){
    if(q.peer!=="room"||!q.text)throw Error("misrouted");
    return {json:{state:"delivered"}};
  }
  if(op==="answer"||op==="dial"){
    if(q.peer!=="person"||op==="answer"&&q.call!=="offer")throw Error("bad binding");
    connections++;
    link=session;
    received=0;
    let i=0;
    const timer=setInterval(()=>{
      if(i>=20||link!==session){clearInterval(timer);return}
      ctx.ports.send("media.v1",{op:"pcm",session,seq:++i},Buffer.alloc(640,9));
    },20);
    return {json:{state:"connected"}};
  }
  if(op==="pcm"){
    if(session!==link||seq!==++received||data.length!==640)throw Error("frame");
    ctx.ports.send("media.v1",{op:"consumed",session,seq});
    if(seq===10&&connections<=2)setTimeout(()=>{link=null;event("ended",{session});},100);
  }
  if(op==="hangup")link=null;
 }
});
"#;

fn install(root: &Path, voice: &str) -> Test<()> {
    let kit = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugin-kit");
    let manage = |args: &[&str]| -> Test<Value> {
        let out = std::process::Command::new("python")
            .current_dir(&kit)
            .args(["-B", "pcs_plugin.py", "--config"])
            .arg(root)
            .args(args)
            .output()?;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    let file = |name: &str| root.join(name).to_string_lossy().into_owned();
    let manifest = file("fixture.json");
    let entry = file("fixture.mjs");
    let package = file("fixture.pcsp");
    let config = file("duplex.json");
    std::fs::write(&manifest,json!({"id":"fixture","runtime":"node","api":2,"version":"1.0.0","actions":[],"observe":true,"state_schema":null,"features":["interaction.v1","endpoint.v1","media.v1","native.v1"]}).to_string())?;
    std::fs::write(&entry, ENDPOINT)?;
    std::fs::write(
        &config,
        json!({"provider":"replay-gpt","realtime":true}).to_string(),
    )?;
    let endpoint = std::env::var("PCS_ENDPOINT_PACKAGE").ok();
    let settings = std::env::var("PCS_ENDPOINT_SETTINGS").ok();
    let native = root.parent().ok_or("test directory")?.join("native");
    if let Some(path) = &endpoint {
        std::fs::copy(path, &package)?;
    } else {
        std::fs::create_dir(&native)?;
        std::fs::write(native.join("probe.txt"), "fixture")?;
        manage(&["pack", &manifest, &entry, &package, "--sdk"])?;
    }
    for (name, path) in [("endpoint", package.as_str()), ("voice", voice)] {
        let info = manage(&["inspect", path])?;
        let sha = info["sha256"].as_str().ok_or("digest")?;
        manage(&["install", path, "--sha256", sha])?;
        let mut args = vec![
            "enable",
            name,
            "--sha256",
            sha,
            "--trust-code",
            "--arena",
            "private",
            "--observe",
            "--feature",
            "media.v1",
        ];
        if name == "voice" {
            args.extend([
                "--action",
                "converse",
                "--resource",
                "converse=speech",
                "--settings",
                &config,
            ]);
        } else {
            args.extend(["--feature", "interaction.v1", "--feature", "endpoint.v1"]);
            // Never give an externally supplied test package native privileges.
            if endpoint.is_none() {
                args.extend([
                    "--feature",
                    "native.v1",
                    "--native-root",
                    native.to_str().ok_or("path")?,
                ]);
            }
            if let Some(path) = &settings {
                args.extend(["--settings", path]);
            }
        }
        manage(&args)?;
    }
    Ok(())
}

async fn sign(host: &TestHost, action: &str) -> Test<(Uuid, ArenaKey)> {
    let (key, a) = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            for (key, actions) in &host.app.world.execution.load().action_space {
                if key.as_ref().starts_with("remote.") {
                    if let Some(a) = actions.iter().find(|a| a.action_id.as_ref() == action) {
                        return (key.clone(), a.clone());
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| format!("missing {action}"))?;
    let cap = host
        .app
        .replay_host
        .arena_registrar
        .get_active_cap(&key)
        .ok_or("arena")?;
    let task_id = Uuid::new_v4();
    let effective_label = SecurityLabel {
        integrity: IntegrityLevel::UntrustedExternal,
        confidentiality: cap.clearance().clone(),
    };
    host.app
        .control
        .publish(ControlEvent::ConsciousBroadcast(ConsciousWave {
            identity: None,
            deliberation: None,
            wave_id: Uuid::new_v4(),
            arena_cap: cap,
            effective_label,
            gear: Gear::Gear2,
            needs_deep_recall: false,
            trigger_seq: 0,
            trigger_tail: Arc::from([]),
            mono_ts: MonoMs(1),
            actions: vec![ActionEnvelope {
                task_id,
                action_id: a.action_id,
                track_id: a.track_id,
                args: json!({}),
                cancel_tasks: vec![],
            }],
        }))?;
    Ok((task_id, key))
}

#[tokio::test]
#[ignore = "requires Node 26 and PCS_VOICE_PACKAGE with negotiated duplex ports"]
async fn endpoint_duplex() -> Test<()> {
    let dir = tempfile::tempdir()?;
    let project = config_fixture(dir.path()).await?;
    install(
        &dir.path().join("config"),
        &std::env::var("PCS_VOICE_PACKAGE")?,
    )?;
    crate::extensions::preflight(project.directory.clone()).await?;
    let host = TestHost::start(project, true).await?;
    let audit = host.app.control.subscribe("endpoint-audit")?;
    let prefix = "/plugins/instances/endpoint";
    let status = format!("{prefix}/status");
    let access = format!("{prefix}/access");
    let login = format!("{prefix}/interactions");
    let res = host
        .client
        .get(format!("{}{status}", host.url))
        .send()
        .await?;
    assert_eq!(res.status(), 401);
    let state = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if let Ok(res) = host.request(Method::GET, &status).send().await {
                if let Ok(s) = res.json::<Value>().await {
                    if s["state"] == "online" && s["voices"] == json!(["voice"]) {
                        return s;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .map_err(|_| {
        format!(
            "profile timeout {:?}",
            std::fs::read_to_string(dir.path().join("config/extensions.status.json"))
        )
    })?;
    assert!(host
        .app
        .world
        .execution
        .load()
        .action_space
        .keys()
        .all(|k| !k.as_ref().starts_with("remote.")));
    assert!(!host
        .app
        .world
        .execution
        .load()
        .action_space
        .values()
        .flat_map(|actions| actions.iter())
        .any(|a| a.action_id.as_ref().starts_with("ext.voice.")));
    let generation = &state["generation"];
    let peers = state["peers"].as_array().ok_or("peers")?;
    assert_eq!(peers.len(), 2);
    let who = |kind: &str| {
        peers
            .iter()
            .find(|p| p["kind"] == kind)
            .and_then(|p| p["id"].as_str())
            .ok_or("peer")
    };
    let direct = who("direct")?;
    let group = who("group")?;
    let mut grants = json!({"generation":generation,"voice":"voice","revision":state["revision"],"peers":[
        {"id":direct,"receive":false,"reply":false,"answer":true,"dial":true},
        {"id":group,"receive":true,"reply":true,"answer":false,"dial":true}
    ]});
    assert_eq!(
        host.request(Method::PUT, &access)
            .json(&grants)
            .send()
            .await?
            .status(),
        422
    );
    grants["peers"][1]["dial"] = json!(false);
    let saved = host
        .request(Method::PUT, &access)
        .json(&grants)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(
        host.request(Method::PUT, &access)
            .json(&grants)
            .send()
            .await?
            .status(),
        409
    );
    let mut first = None;
    for name in ["comm.answer", "comm.dial", "speak"] {
        let (task, key) = sign(&host, name).await?;
        if let Some(ref direct) = first {
            assert_eq!(direct == &key, name != "speak")
        } else {
            first = Some(key.clone())
        }
        let outcome = loop {
            let o = next_outcome(&audit).await?;
            if o.task_id == task {
                break o;
            }
        };
        assert!(outcome.succeeded, "{name}: {outcome:?}");
        let report = outcome.report.ok_or("no receipt")?;
        if name == "speak" {
            assert!(!report
                .delivery
                .ok_or("delivery")?
                .delivered_segments
                .is_empty())
        } else {
            let data = report.tool_output.ok_or("media report")?.content;
            assert_eq!(data["samples"]["consumed"], 3200);
            assert_eq!(data["samples"]["output"], 3200);
            assert!(data["samples"]["input"]
                .as_u64()
                .is_some_and(|s| s >= 6 * 320));
        }
    }
    let key = first.ok_or("no contact")?;
    let registrar = &host.app.replay_host.arena_registrar;
    assert!(registrar.get_active_cap(&key).is_some());
    let (interrupted, active_key) = sign(&host, "comm.dial").await?;
    assert_eq!(active_key, key);
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let s = host
                .request(Method::GET, &status)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            if s["call"]["phase"] == "connected"
                && s["call"]["acknowledged_frames"]
                    .as_u64()
                    .is_some_and(|n| n > 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, reqwest::Error>(())
    })
    .await??;
    grants["revision"] = saved["revision"].clone();
    grants["peers"][0]["answer"] = json!(false);
    grants["peers"][0]["dial"] = json!(false);
    host.request(Method::PUT, &access)
        .json(&grants)
        .send()
        .await?
        .error_for_status()?;
    assert!(registrar.get_active_cap(&key).is_none());
    tokio::time::timeout(Duration::from_secs(3), async {
        while host
            .app
            .world
            .execution
            .load()
            .running_tasks
            .contains_key(&interrupted)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let terminal = loop {
        let o = next_outcome(&audit).await?;
        if o.task_id == interrupted {
            break o;
        }
    };
    assert!(
        !terminal.succeeded && terminal.report.is_none(),
        "{terminal:?}"
    );
    let resp = host
        .request(Method::POST, &login)
        .json(&json!({"kind":"logout","generation":generation}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(resp.headers()["cache-control"], "no-store");
    let interaction = resp.json::<Value>().await?;
    assert_eq!(interaction["state"], "offline");
    assert!(interaction.get("reason").is_none());
    let url = format!(
        "{login}/{}",
        interaction["session"].as_str().ok_or("session")?
    );
    host.request(Method::DELETE, &url)
        .json(&json!({}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(host.request(Method::GET, &url).send().await?.status(), 404);
    host.app.shutdown().await?;
    Ok(())
}
