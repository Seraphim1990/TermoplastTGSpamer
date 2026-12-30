use chrono::Local;
use std::sync::Arc;
use tokio::sync::{broadcast, broadcast::error::RecvError, mpsc};
use tokio::time::Instant;
use crate::web_api::web_api_worker::IncomeData;

const TAG: &str = "KGU_generator_work";

/*

FormMashine1_wasStop

Zupunka_TP_1
 */

#[derive(PartialEq)]
enum StateCall {
    Emit,
    Clean
}

struct State {
    state: StateCall,
    msg: Arc<String>
}

impl State {
    fn new(msg: &str) -> Self {
        State {
            state: StateCall::Clean,
            msg: Arc::new(String::from(msg))
        }
    }
    fn check(&mut self, income: f64) -> Option<Arc<String>> {
        if income == 1.0 && self.state != StateCall::Emit{
            self.state = StateCall::Emit;
            return Some(self.msg.clone())
        }
        if income == 0.0 && self.state != StateCall::Clean{
            self.state = StateCall::Clean;
        }
        None
    }
}


/// A single actor owns both run totals and the report checkpoint. Stop and
/// snapshot events share one queue, preventing double counting at report time.
pub fn spawn_termoplast_monitor(
    mut data: broadcast::Receiver<Arc<IncomeData>>,
    notify: mpsc::UnboundedSender<Arc<String>>,
) {
    tokio::spawn(async move {
        let mut data = data;
        let mut notify = notify;
        let mut alarm = State::new("Alarm");
        let mut stop = State::new("Stop");
        while let Ok(s) = data.recv().await {
            for (tag, val) in s.as_ref() {
                match val {
                    Some(v) => {
                        match tag.as_str() {
                            "FormMashine1_wasStop" => {
                                if let Some(v) = alarm.check(*v) {
                                    notify.send(v);
                                }
                            },
                            "Zupunka_TP_1" => {
                                if let Some(v) = stop.check(*v) {
                                    notify.send(v);
                                }
                            },
                            _ => {},
                        }
                    }
                    None => {
                        // немає значення
                    }
                }
            }
        }
    });
}