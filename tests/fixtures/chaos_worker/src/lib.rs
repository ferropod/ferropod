wit_bindgen::generate!({
    path: "../../../wit",
    world: "worker",
    generate_all,
});

use std::time::Duration;

use exports::ferropod::platform::queue_consumer::{Guest as QueueGuest, JobOutcome, QueueJob};
use exports::ferropod::platform::scheduled::{CronEvent, Guest as ScheduledGuest};
use exports::wasi::http::incoming_handler::Guest as HttpGuest;
use ferropod::platform::kv;
use wasi::http::types::{
    Fields, IncomingRequest, OutgoingBody, OutgoingResponse, ResponseOutparam,
};

struct ChaosWorker;

export!(ChaosWorker);

fn send_response(out: ResponseOutparam, status: u16, body: &[u8]) {
    let headers = Fields::new();
    let _ = headers.set("content-type", &[b"text/plain".to_vec()]);
    let resp = OutgoingResponse::new(headers);
    let _ = resp.set_status_code(status);
    let out_body = resp.body().expect("outgoing response body");
    {
        let stream = out_body.write().expect("outgoing stream");
        for chunk in body.chunks(4096) {
            stream
                .blocking_write_and_flush(chunk)
                .expect("write response chunk");
        }
    }
    OutgoingBody::finish(out_body, None).expect("finish outgoing body");
    ResponseOutparam::set(out, Ok(resp));
}

impl HttpGuest for ChaosWorker {
    fn handle(_request: IncomingRequest, response_out: ResponseOutparam) {
        send_response(response_out, 200, b"chaos-ok");
    }
}

impl QueueGuest for ChaosWorker {
    fn handle_batch(_queue: String, jobs: Vec<QueueJob>) -> Vec<JobOutcome> {
        jobs.into_iter()
            .map(|job| {
                let payload = String::from_utf8_lossy(&job.payload);
                let trimmed = payload.trim().trim_matches('"');
                if let Some(tag) = trimmed.strip_prefix("hold-until-kill:") {
                    if job.attempts == 1 {
                        let _ = kv::put(
                            "KV",
                            &format!("claimed:{tag}"),
                            b"1",
                            None,
                            None,
                            false,
                        );
                        // Hold the lease open while the test harness injects SIGKILL.
                        for _ in 0..160 {
                            std::thread::sleep(Duration::from_millis(50));
                        }
                        return JobOutcome::Ack;
                    }
                    let _ = kv::put(
                        "KV",
                        &format!("reclaimed:{tag}"),
                        format!("attempts={}", job.attempts).as_bytes(),
                        None,
                        None,
                        false,
                    );
                    return JobOutcome::Ack;
                }
                JobOutcome::Ack
            })
            .collect()
    }
}

impl ScheduledGuest for ChaosWorker {
    fn handle_cron(_event: CronEvent) -> Result<(), String> {
        Ok(())
    }
}
