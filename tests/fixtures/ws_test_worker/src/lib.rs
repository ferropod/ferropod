wit_bindgen::generate!({
    path: "../../../wit/websocket",
    world: "ws-worker",
    generate_all,
});

use exports::ferropod::websocket::handler::{ConnectEvent, Guest as WsGuest, Message};
use ferropod::websocket::hub;

struct WsTestWorker;

export!(WsTestWorker);

fn query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        if k == key && !v.is_empty() {
            Some(v)
        } else {
            None
        }
    })
}

impl WsGuest for WsTestWorker {
    fn on_connect(event: ConnectEvent) -> Result<(), String> {
        if query_param(&event.query, "reject") == Some("1") {
            return Err("rejected by worker".into());
        }
        if let Some(room) = query_param(&event.query, "room") {
            hub::join_room(&event.conn_id, room)?;
        }
        if let Some(tag) = query_param(&event.query, "tag") {
            hub::add_tag(&event.conn_id, tag)?;
        }
        if let Some(user) = query_param(&event.query, "user") {
            hub::set_attachment(&event.conn_id, Some(user.as_bytes()))?;
        }
        let welcome = format!("connected:{}:{}", event.conn_id, event.path);
        hub::send(&event.conn_id, &hub::Payload::Text(welcome))?;
        Ok(())
    }

    fn on_message(conn_id: String, msg: Message) -> Result<(), String> {
        match msg {
            Message::Binary(bytes) => {
                hub::send(&conn_id, &hub::Payload::Binary(bytes))?;
            }
            Message::Text(text) => {
                if let Some(rest) = text.strip_prefix("join:") {
                    hub::join_room(&conn_id, rest)?;
                    hub::send(&conn_id, &hub::Payload::Text(format!("joined:{rest}")))?;
                } else if let Some(rest) = text.strip_prefix("leave:") {
                    hub::leave_room(&conn_id, rest)?;
                    hub::send(&conn_id, &hub::Payload::Text(format!("left:{rest}")))?;
                } else if let Some(rest) = text.strip_prefix("tag:") {
                    hub::add_tag(&conn_id, rest)?;
                    hub::send(&conn_id, &hub::Payload::Text(format!("tagged:{rest}")))?;
                } else if let Some(rest) = text.strip_prefix("room:") {
                    if let Some((room, body)) = rest.split_once(':') {
                        let sent =
                            hub::broadcast_room(room, &hub::Payload::Text(body.into()), None)?;
                        hub::send(&conn_id, &hub::Payload::Text(format!("room_sent:{sent}")))?;
                    }
                } else if let Some(rest) = text.strip_prefix("room_others:") {
                    if let Some((room, body)) = rest.split_once(':') {
                        let sent = hub::broadcast_room(
                            room,
                            &hub::Payload::Text(body.into()),
                            Some(&conn_id),
                        )?;
                        hub::send(
                            &conn_id,
                            &hub::Payload::Text(format!("room_others_sent:{sent}")),
                        )?;
                    }
                } else if let Some(rest) = text.strip_prefix("tag_send:") {
                    if let Some((tag, body)) = rest.split_once(':') {
                        let sent = hub::broadcast_tag(tag, &hub::Payload::Text(body.into()), None)?;
                        hub::send(&conn_id, &hub::Payload::Text(format!("tag_sent:{sent}")))?;
                    }
                } else if let Some(val) = text.strip_prefix("attach:") {
                    hub::set_attachment(&conn_id, Some(val.as_bytes()))?;
                    hub::send(&conn_id, &hub::Payload::Text("attached".into()))?;
                } else if text == "whoami" {
                    let att = hub::get_attachment(&conn_id)?
                        .map(|b| String::from_utf8_lossy(&b).into_owned())
                        .unwrap_or_default();
                    hub::send(&conn_id, &hub::Payload::Text(format!("att:{att}")))?;
                } else if let Some(rest) = text.strip_prefix("close:") {
                    if let Some((code_str, reason)) = rest.split_once(':') {
                        let code = code_str.parse::<u16>().unwrap_or(1000);
                        hub::close(&conn_id, code, reason)?;
                    }
                } else {
                    hub::send(&conn_id, &hub::Payload::Text(format!("echo:{text}")))?;
                }
            }
        }
        Ok(())
    }

    fn on_close(conn_id: String, code: u16, _reason: String) -> Result<(), String> {
        if let Ok(Some(att)) = hub::get_attachment(&conn_id) {
            let att_str = String::from_utf8_lossy(&att);
            if let Some(rest) = att_str.strip_prefix("notify_room:") {
                if let Some((room, user)) = rest.split_once(':') {
                    let _ = hub::broadcast_room(
                        room,
                        &hub::Payload::Text(format!("closed:{user}:{code}")),
                        Some(&conn_id),
                    );
                }
            }
        }
        Ok(())
    }
}
