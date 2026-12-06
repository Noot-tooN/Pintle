//! Test-only checkpoints around (never inside) each synchronous transaction,
//! mirroring `crates/cloudflare/src/schedule.rs`. Only a build with the
//! `test-hooks` feature contains the controller client, logical time and fault
//! injection. A normal build ignores `PINTLE_TEST_SCHEDULER` and the
//! `x-pintle-test-call` header: `at` returns at once and time is the real clock.

/// A fault injected inside one transaction, as the Worker's test build accepts.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Fault {
    /// Reading this key fails.
    Read { key: String },
    /// The write at this one-based position fails as a storage error.
    Sql { after_write: u8 },
    /// The transition fails right after the write at this position.
    Error { after_write: u8 },
}
/// Normal builds have no faults: this type has no values.
#[cfg(not(feature = "test-hooks"))]
#[derive(Clone, Debug)]
pub enum Fault {}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(feature = "test-hooks")]
struct Hooks {
    /// `127.0.0.1:port` of the loopback test controller.
    endpoint: Option<String>,
    real_alarm: bool,
}
#[cfg(feature = "test-hooks")]
static HOOKS: std::sync::OnceLock<Hooks> = std::sync::OnceLock::new();

/// Read the test-hook settings once at startup. A non-loopback controller is a
/// startup error, as it is a request error on the Worker.
pub fn configure(_config: &impl pintle_gateway::transport::Config) -> Result<(), String> {
    #[cfg(feature = "test-hooks")]
    {
        let endpoint = match _config.var("PINTLE_TEST_SCHEDULER") {
            Some(e) => Some(
                e.strip_prefix("http://127.0.0.1:")
                    .map(|port| format!("127.0.0.1:{port}"))
                    .ok_or("test controller must be loopback")?,
            ),
            None => None,
        };
        let real_alarm = _config
            .var("PINTLE_TEST_REAL_ALARM")
            .is_some_and(|v| v == "true");
        let _ = HOOKS.set(Hooks {
            endpoint,
            real_alarm,
        });
    }
    Ok(())
}

/// Timer delay to arm. With `PINTLE_TEST_REAL_ALARM=true` a test build fires
/// due work after 20 ms, as the Worker's test build does.
pub fn timer_delay(delay: u64) -> u64 {
    #[cfg(feature = "test-hooks")]
    if HOOKS.get().is_some_and(|h| h.real_alarm) {
        return 20;
    }
    delay
}

#[derive(Default, Clone)]
pub struct Schedule {
    #[cfg(feature = "test-hooks")]
    call: Option<String>,
    time: Option<u64>,
    signal_timer: bool,
}
impl Schedule {
    /// The schedule for one public request, keyed by its test call header.
    pub fn request(_call: Option<String>) -> Result<Self, String> {
        #[cfg(feature = "test-hooks")]
        if HOOKS.get().is_some_and(|h| h.endpoint.is_some())
            && let Some(call) = _call
        {
            if call.is_empty()
                || call.len() > 128
                || !call.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return Err("invalid test call".into());
            }
            return Ok(Self {
                call: Some(call),
                ..Self::default()
            });
        }
        Ok(Self::default())
    }
    /// A timer run: the controller sees it as the call `alarm`.
    pub fn alarm() -> Self {
        #[cfg(feature = "test-hooks")]
        if HOOKS.get().is_some_and(|h| h.endpoint.is_some()) {
            return Self {
                call: Some("alarm".into()),
                ..Self::default()
            };
        }
        Self::default()
    }
    /// The authority's own schedule for the same call. On the Worker the gateway
    /// and the Durable Object have separate schedules; keeping them separate
    /// keeps a gateway deadline-timer signal out of the authority's hold timer.
    pub fn authority(&self) -> Self {
        Self {
            #[cfg(feature = "test-hooks")]
            call: self.call.clone(),
            time: None,
            signal_timer: false,
        }
    }
    pub fn now(&self) -> u64 {
        self.time.unwrap_or_else(now_ms)
    }
    /// Resolve after `duration` real milliseconds; under logical time, only when
    /// the controller releases a `deadline_timer` checkpoint, if it asked for one.
    pub async fn timeout(mut self, duration: u64) -> Result<(), String> {
        if self.time.is_some() {
            if self.signal_timer {
                self.at("deadline_timer").await?;
            } else {
                std::future::pending::<()>().await;
            }
        } else {
            tokio::time::sleep(std::time::Duration::from_millis(duration)).await;
        }
        Ok(())
    }
    /// A named checkpoint. Under the controller it sets logical time and may
    /// return a fault for the next transaction, or fail as a lost acknowledgement.
    pub async fn at(&mut self, _stage: &str) -> Result<Option<Fault>, String> {
        #[cfg(feature = "test-hooks")]
        if let Some(call) = &self.call {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Directive {
                now: u64,
                #[serde(default)]
                fail: bool,
                fault: Option<Fault>,
                #[serde(default)]
                timer: bool,
            }
            let endpoint = HOOKS
                .get()
                .and_then(|h| h.endpoint.as_deref())
                .ok_or("test controller not configured")?;
            let body = controller::get(endpoint, &format!("/{call}/{_stage}")).await?;
            let directive: Directive = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
            self.time = Some(directive.now);
            self.signal_timer |= directive.timer;
            if directive.fail {
                return Err("injected acknowledgement/transport failure".into());
            }
            return Ok(directive.fault);
        }
        Ok(None)
    }
}

/// A minimal HTTP/1.1 GET to the loopback test controller. Test builds only.
#[cfg(feature = "test-hooks")]
mod controller {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    pub async fn get(endpoint: &str, path: &str) -> Result<Vec<u8>, String> {
        let mut stream = tokio::net::TcpStream::connect(endpoint)
            .await
            .map_err(|e| e.to_string())?;
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: {endpoint}\r\nConnection: close\r\n\r\n");
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .await
            .map_err(|e| e.to_string())?;
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or("malformed controller response")?;
        let head = String::from_utf8_lossy(&raw[..split]).to_ascii_lowercase();
        if !head.starts_with("http/1.1 200 ") {
            return Err("test controller rejected checkpoint".into());
        }
        let body = &raw[split + 4..];
        if head.contains("transfer-encoding: chunked") {
            chunked(body)
        } else {
            Ok(body.to_vec())
        }
    }
    fn chunked(mut body: &[u8]) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        loop {
            let line = body
                .windows(2)
                .position(|w| w == b"\r\n")
                .ok_or("malformed chunk")?;
            let size = std::str::from_utf8(&body[..line]).map_err(|e| e.to_string())?;
            let size = usize::from_str_radix(size.split(';').next().unwrap_or("").trim(), 16)
                .map_err(|e| e.to_string())?;
            body = &body[line + 2..];
            if size == 0 {
                return Ok(out);
            }
            out.extend_from_slice(body.get(..size).ok_or("truncated chunk")?);
            body = body.get(size + 2..).ok_or("truncated chunk")?;
        }
    }
}
