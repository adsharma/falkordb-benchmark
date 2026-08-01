use std::ops::Add;
use std::time::Duration;
use tokio::sync::mpsc::Sender;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::info;

#[derive(Debug)]
pub struct Msg<Payload: Send + Sync> {
    pub start_time: Instant,
    // offset in milliseconds from start_time
    pub offset: u64,
    pub payload: Payload,
}
impl<Payload: Send + Sync> Msg<Payload> {
    /// Compute the offset in milliseconds from the current time to the target time
    #[inline]
    pub fn compute_offset_ms(&self) -> i64 {
        let current_time = Instant::now();
        let target_time = self.start_time + Duration::from_millis(self.offset);

        let duration = if current_time >= target_time {
            current_time - target_time
        } else {
            target_time - current_time
        };

        let offset_ms = duration.as_millis() as i64;

        if current_time >= target_time {
            -offset_ms
        } else {
            offset_ms
        }
    }

    pub fn new(payload: Payload) -> Self {
        let start_time = Instant::now();
        Msg {
            start_time,
            offset: 0,
            payload,
        }
    }
}
/// schedule at a rate of msg_per_sec messages per second to sender for number_of_messages
/// returns a handle to the spawned task and the anchor time at which the first
/// message is due (spawn + 200 ms ramp). Workers sleep until the anchor, so the
/// caller should start timing at the anchor to exclude the ramp-up from the
/// measured elapsed.
/// The actual send should be done as fast as possible,
/// but each message contain an offset from the start time which should
/// server as a deadline for the message to be processed or delay depending on the system at test speed
pub fn spawn_scheduler<Payload: Send + Sync + 'static>(
    msg_per_sec: usize,
    sender: Sender<Msg<Payload>>,
    requests: Vec<Payload>,
) -> (JoinHandle<()>, Instant) {
    // anchor the start time to 200 ms from now so workers have time to ramp up
    let anchor = Instant::now().add(Duration::from_millis(200));
    let handle = tokio::spawn(async move {
        let interval_in_nanos = (1_000_000_000.0 / msg_per_sec as f64) as u64;
        let start_time = anchor;
        for (count, payload) in requests.into_iter().enumerate() {
            // compute offset in millis from an interval in nonos
            let offset = (count as u64 * interval_in_nanos) / 1_000_000;
            match sender
                .send(Msg {
                    start_time,
                    offset,
                    payload,
                })
                .await
            {
                Ok(_) => {}
                Err(e) => {
                    info!("Error sending message: {}, exiting", e);
                    return;
                }
            }
        }
        info!("All messages sent");
    });
    (handle, anchor)
}
