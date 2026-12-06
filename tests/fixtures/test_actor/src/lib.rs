wit_bindgen::generate!({
    path: "../../../wit/actor",
    world: "actor-worker",
    generate_all,
});

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use exports::ferropod::actor::handler::{ActorMessage, ActorResponse, Guest as HandlerGuest};
use ferropod::actor::storage::{self, KvPut, TxOp};

struct TestActor;

export!(TestActor);

static IN_MEMORY_COUNTER: AtomicU64 = AtomicU64::new(0);

fn read_u64(key: &str) -> Result<u64, String> {
    match storage::get(key)? {
        Some(bytes) => {
            let s = std::str::from_utf8(&bytes).map_err(|e| format!("utf8 error: {e}"))?;
            s.trim()
                .parse::<u64>()
                .map_err(|e| format!("parse u64 error: {e}"))
        }
        None => Ok(0),
    }
}

fn write_u64(key: &str, val: u64) -> Result<(), String> {
    storage::put(key, val.to_string().as_bytes())
}

fn ok_json(body: String) -> ActorResponse {
    ActorResponse {
        status: 200,
        body: body.into_bytes(),
        headers: vec![("content-type".to_string(), "application/json".to_string())],
    }
}

impl HandlerGuest for TestActor {
    fn on_message(actor_id: String, message: ActorMessage) -> Result<ActorResponse, String> {
        let payload_str = std::str::from_utf8(&message.payload).unwrap_or("");
        match message.kind.as_str() {
            "inc" | "inc_slow" => {
                let mem_count = IN_MEMORY_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
                let prev = read_u64("persisted_count")?;
                if message.kind == "inc_slow" {
                    std::thread::sleep(Duration::from_millis(5));
                }
                let persisted_count = prev + 1;
                write_u64("persisted_count", persisted_count)?;
                let alarm_count = read_u64("alarm_count")?;
                Ok(ok_json(format!(
                    "{{\"actor_id\":\"{actor_id}\",\"mem_count\":{mem_count},\"persisted_count\":{persisted_count},\"alarm_count\":{alarm_count}}}"
                )))
            }
            "slow_echo" => {
                let delay_ms: u64 = payload_str.trim().parse().unwrap_or(150);
                std::thread::sleep(Duration::from_millis(delay_ms));
                let mem_count = IN_MEMORY_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(ok_json(format!(
                    "{{\"actor_id\":\"{actor_id}\",\"mem_count\":{mem_count}}}"
                )))
            }
            "tx_commit" => {
                storage::put("to_delete", b"temp")?;
                storage::commit_tx(&[
                    TxOp::Put(KvPut {
                        key: "tx_a".to_string(),
                        value: b"val_a".to_vec(),
                    }),
                    TxOp::Put(KvPut {
                        key: "tx_b".to_string(),
                        value: b"val_b".to_vec(),
                    }),
                    TxOp::Delete("to_delete".to_string()),
                ])?;
                let entries = storage::list(Some("tx_"), Some(10))?;
                let keys: Vec<String> = entries.into_iter().map(|e| e.key).collect();
                Ok(ok_json(format!(
                    "{{\"committed\":true,\"keys\":[\"{}\"]}}",
                    keys.join("\",\"")
                )))
            }
            "tx_rollback" => {
                storage::put("tx_a", b"before")?;
                let err_msg = match storage::commit_tx(&[
                    TxOp::Put(KvPut {
                        key: "tx_a".to_string(),
                        value: b"after_should_rollback".to_vec(),
                    }),
                    TxOp::Put(KvPut {
                        key: "tx_ghost".to_string(),
                        value: b"should_not_exist".to_vec(),
                    }),
                    TxOp::Put(KvPut {
                        key: String::new(),
                        value: b"invalid_empty_key".to_vec(),
                    }),
                ]) {
                    Ok(()) => return Err("expected commit_tx with empty key to fail".into()),
                    Err(e) => e,
                };
                let tx_a = storage::get("tx_a")?
                    .map(|b| String::from_utf8_lossy(&b).into_owned())
                    .unwrap_or_default();
                let ghost = storage::get("tx_ghost")?.is_some();
                Ok(ok_json(format!(
                    "{{\"rolled_back\":true,\"tx_a\":\"{tx_a}\",\"ghost_exists\":{ghost},\"error\":{:?}}}",
                    err_msg
                )))
            }
            "schedule_alarm" => {
                let delay_ms: i64 = payload_str.trim().parse().unwrap_or(200);
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                let target_ms = now_ms.saturating_add(delay_ms.max(1));
                storage::set_alarm(target_ms)?;
                let got = storage::get_alarm()?;
                if got != Some(target_ms) {
                    return Err(format!(
                        "get_alarm mismatch: expected Some({target_ms}), got {got:?}"
                    ));
                }
                Ok(ok_json(format!("{{\"scheduled_at_ms\":{target_ms}}}")))
            }
            "cancel_alarm" => {
                storage::delete_alarm()?;
                let got = storage::get_alarm()?;
                Ok(ok_json(format!(
                    "{{\"cleared\":{}}}",
                    got.is_none()
                )))
            }
            "kv_delete" => {
                storage::delete(payload_str.trim())?;
                Ok(ok_json("{\"deleted\":true}".to_string()))
            }
            "kv_list" => {
                let pfx = if payload_str.trim().is_empty() {
                    None
                } else {
                    Some(payload_str.trim())
                };
                let entries = storage::list(pfx, Some(100))?;
                Ok(ok_json(format!("{{\"count\":{}}}", entries.len())))
            }
            other => Err(format!("unknown actor message kind '{other}'")),
        }
    }

    fn on_alarm(_actor_id: String, scheduled_at_ms: i64) -> Result<(), String> {
        let prev = read_u64("alarm_count")?;
        let next = prev + 1;
        storage::commit_tx(&[
            TxOp::Put(KvPut {
                key: "alarm_count".to_string(),
                value: next.to_string().into_bytes(),
            }),
            TxOp::Put(KvPut {
                key: "last_alarm_ms".to_string(),
                value: scheduled_at_ms.to_string().into_bytes(),
            }),
        ])?;
        Ok(())
    }
}
