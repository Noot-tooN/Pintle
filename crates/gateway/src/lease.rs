//! Lock and semaphore wire mapping and the platform-neutral steps of one
//! authority transaction. All coordination decisions live in pintle-core.
use crate::{RpcError, RpcResult, invalid, unavailable};
use pintle_auth::identifier;
use pintle_core::Transaction;
use pintle_core::lease::{self, Command, Mutation, Rejection, Reply};
use pintle_core::session::{self, waiting};
use pintle_protocol::v1::*;
use prost::Message;

pub fn known(method: &str) -> bool {
    matches!(
        method,
        "Acquire"
            | "CancelPending"
            | "TryAcquire"
            | "Renew"
            | "Release"
            | "GetRequestStatus"
            | "OpenSession"
            | "AcknowledgeSession"
    )
}
#[derive(Clone, Copy)]
pub enum WaitKind {
    Acquire,
    CancelPending,
}
#[derive(Clone)]
pub enum Operation {
    Execute {
        command: Command,
        attempt: session::Frame,
    },
    Wait {
        command: Command,
        attempt: session::Frame,
        duration: u64,
        kind: WaitKind,
    },
    OpenSession,
    AcknowledgeSession {
        id: String,
        through: u64,
    },
}
pub struct Input {
    pub resource: ResourceId,
    pub operation: Operation,
}
pub fn decode(method: &str, bytes: &[u8], semaphore: bool) -> RpcResult<Input> {
    let (resource, operation) = match method {
        "Acquire" | "CancelPending" => {
            let (r, kind) = if method == "CancelPending" {
                (
                    CancelPendingRequest::decode(bytes)
                        .map_err(|_| invalid("malformed protobuf"))?
                        .acquire
                        .ok_or_else(|| invalid("acquire required"))?,
                    WaitKind::CancelPending,
                )
            } else {
                (
                    AcquireRequest::decode(bytes).map_err(|_| invalid("malformed protobuf"))?,
                    WaitKind::Acquire,
                )
            };
            let a = r
                .acquisition
                .ok_or_else(|| invalid("acquisition required"))?;
            (
                a.resource.clone(),
                Operation::Wait {
                    command: acquisition(&a, semaphore)?,
                    attempt: frame(a.attempt)?,
                    duration: u64::from(r.wait_timeout_ms),
                    kind,
                },
            )
        }
        "TryAcquire" => {
            let r = TryAcquireRequest::decode(bytes).map_err(|_| invalid("malformed protobuf"))?;
            (
                r.resource.clone(),
                Operation::Execute {
                    command: acquisition(&r, semaphore)?,
                    attempt: frame(r.attempt)?,
                },
            )
        }
        "Renew" => {
            let r = RenewRequest::decode(bytes).map_err(|_| invalid("malformed protobuf"))?;
            (
                r.resource,
                Operation::Execute {
                    command: Command::Renew {
                        id: r.request_id,
                        token: r.lease_id,
                        ttl_ms: r.lease_ttl_ms.into(),
                    },
                    attempt: frame(r.attempt)?,
                },
            )
        }
        "Release" => {
            let r = ReleaseRequest::decode(bytes).map_err(|_| invalid("malformed protobuf"))?;
            (
                r.resource,
                Operation::Execute {
                    command: Command::Release {
                        id: r.request_id,
                        token: r.lease_id,
                    },
                    attempt: frame(r.attempt)?,
                },
            )
        }
        "GetRequestStatus" => {
            let r = GetRequestStatusRequest::decode(bytes)
                .map_err(|_| invalid("malformed protobuf"))?;
            (
                r.resource,
                Operation::Execute {
                    command: Command::Status { id: r.request_id },
                    attempt: frame(r.attempt)?,
                },
            )
        }
        "OpenSession" => {
            let r = OpenSessionRequest::decode(bytes).map_err(|_| invalid("malformed protobuf"))?;
            (r.resource, Operation::OpenSession)
        }
        "AcknowledgeSession" => {
            let r = AcknowledgeSessionRequest::decode(bytes)
                .map_err(|_| invalid("malformed protobuf"))?;
            (
                r.resource,
                Operation::AcknowledgeSession {
                    id: r.session_id,
                    through: decimal(&r.acknowledged_through)?,
                },
            )
        }
        _ => return Err(RpcError::new("unimplemented", "unknown RPC", 501)),
    };
    Ok(Input {
        resource: checked_resource(resource)?,
        operation,
    })
}

pub fn checked_resource(resource: Option<ResourceId>) -> RpcResult<ResourceId> {
    let resource = resource.ok_or_else(|| invalid("resource required"))?;
    if !identifier(&resource.namespace, 64)
        || resource.key.is_empty()
        || resource.key.len() > 128
        || resource.key.chars().any(char::is_control)
    {
        return Err(invalid("invalid resource"));
    }
    Ok(resource)
}
fn acquisition(r: &TryAcquireRequest, semaphore: bool) -> RpcResult<Command> {
    if semaphore {
        if !(1..=pintle_core::semaphore::MAX_CAPACITY).contains(&r.semaphore_capacity) {
            return Err(invalid("semaphore capacity must be in 1..64"));
        }
        Ok(Command::AcquirePermit {
            id: r.request_id.clone(),
            holder: r.holder_ref.clone(),
            ttl_ms: r.lease_ttl_ms.into(),
            capacity: r.semaphore_capacity,
        })
    } else {
        if r.semaphore_capacity != 0 {
            return Err(invalid("mutex must not specify semaphore capacity"));
        }
        Ok(Command::Acquire {
            id: r.request_id.clone(),
            holder: r.holder_ref.clone(),
            ttl_ms: r.lease_ttl_ms.into(),
        })
    }
}
fn decimal(s: &str) -> RpcResult<u64> {
    pintle_core::counter(s).map_err(|_| invalid("invalid decimal counter"))
}
fn frame(a: Option<RequestAttempt>) -> RpcResult<session::Frame> {
    let a = a.ok_or_else(|| invalid("session attempt required"))?;
    Ok(session::Frame {
        session_id: a.session_id,
        sequence: decimal(&a.sequence)?,
        acknowledged: decimal(&a.acknowledged_through)?,
    })
}
pub fn rejection(r: Rejection) -> RpcError {
    match r {
        Rejection::SessionExpired => RpcError::new(
            "failed_precondition",
            "session_expired: old attempts cannot execute; reconcile before new work",
            400,
        ),
        Rejection::Acknowledged => RpcError::new(
            "failed_precondition",
            "result_acknowledged: receipt reclaimed; attempt cannot execute again",
            400,
        ),
        Rejection::InvalidArgument => invalid("invalid request, credential, or TTL (100..60000ms)"),
        Rejection::Conflict => RpcError::new(
            "already_exists",
            "request_id reused with different operation or parameters",
            409,
        ),
        Rejection::CapacityMismatch => RpcError::new(
            "failed_precondition",
            "semaphore capacity differs from configured capacity",
            400,
        ),
        Rejection::NotOwner => {
            RpcError::new("permission_denied", "not the current lease owner", 403)
        }
        Rejection::LeaseLost => {
            RpcError::new("failed_precondition", "lease expired or released", 400)
        }
        Rejection::Exhausted => RpcError::new(
            "resource_exhausted",
            "counter or receipt capacity exhausted",
            429,
        ),
        Rejection::ClockRegression => RpcError::new(
            "unavailable",
            "authority clock regressed; retry SAME request after clock recovery",
            503,
        ),
        Rejection::NotFound => RpcError::new(
            "not_found",
            "no committed receipt observed; in-flight requests may still commit",
            404,
        ),
        Rejection::PermissionDenied => RpcError::new(
            "permission_denied",
            "receipt belongs to another principal",
            403,
        ),
    }
}
fn wire_lease(l: lease::Lease, resource: &ResourceId) -> GrantReceipt {
    GrantReceipt {
        permit_slot: l.permit.as_ref().map_or(0, |p| p.slot),
        semaphore_capacity: l.permit.as_ref().map_or(0, |p| p.capacity),
        resource: Some(resource.clone()),
        request_id: l.acquisition_id,
        holder_ref: l.holder,
        fencing_token: l.fence,
        revision: l.revision,
        lease_id: l.token,
        expires_at_unix_ms: l.expires_at_ms,
    }
}
fn observation(o: Option<lease::Observation>, resource: &ResourceId) -> Option<LeaseObservation> {
    o.map(|o| LeaseObservation {
        state: match o.state {
            lease::LeaseState::Active => LeaseState::Active,
            lease::LeaseState::Expired => LeaseState::Expired,
            lease::LeaseState::Released => LeaseState::Released,
            lease::LeaseState::Superseded => LeaseState::Superseded,
        }
        .into(),
        current: o.current.map(|l| wire_lease(l, resource)),
    })
}
fn operation_outcome(
    reply: Reply,
    resource: &ResourceId,
) -> RpcResult<get_request_status_response::Outcome> {
    use get_request_status_response::Outcome;
    let (receipt, replayed, obs) = match reply {
        Reply::Rejected(r) => return Err(rejection(r)),
        Reply::Contended => {
            return Ok(Outcome::Acquired(TryAcquireResponse {
                outcome: Some(try_acquire_response::Outcome::Contended(Contended {})),
                replayed: false,
                observation: None,
            }));
        }
        Reply::Applied {
            receipt,
            replayed,
            observation: obs,
        } => (receipt, replayed, observation(obs, resource)),
    };
    Ok(match receipt.mutation {
        Mutation::Acquired(l) => Outcome::Acquired(TryAcquireResponse {
            outcome: Some(try_acquire_response::Outcome::Acquired(wire_lease(
                l, resource,
            ))),
            replayed,
            observation: obs,
        }),
        Mutation::Renewed(l) => Outcome::Renewed(RenewResponse {
            lease: Some(wire_lease(l, resource)),
            replayed,
            observation: obs,
        }),
        Mutation::Released { revision, .. } => {
            Outcome::Released(ReleaseResponse { revision, replayed })
        }
    })
}
pub fn encode(reply: session::Output, input: &Input) -> RpcResult<Vec<u8>> {
    use get_request_status_response::Outcome;
    let outcome = match reply {
        session::Output::Rejected(r) => return Err(rejection(r)),
        session::Output::Operation(r) => operation_outcome(r, &input.resource)?,
        session::Output::Waiting(s) => Outcome::Waiting(match s {
            waiting::State::Pending => WaitState::Pending,
            waiting::State::Cancelled => WaitState::Cancelled,
            waiting::State::Expired => WaitState::Expired,
            waiting::State::Complete => return Err(unavailable()),
        } as i32),
        session::Output::Session(s) => {
            let session = Some(RecoverySession {
                session_id: s.id,
                acknowledged_through: s.acknowledged.to_string(),
                expires_at_unix_ms: s.expires_at_ms.to_string(),
                request_window: session::WINDOW as u32,
            });
            return match &input.operation {
                Operation::OpenSession => Ok(OpenSessionResponse { session }.encode_to_vec()),
                Operation::AcknowledgeSession { .. } => {
                    Ok(AcknowledgeSessionResponse { session }.encode_to_vec())
                }
                _ => Err(unavailable()),
            };
        }
    };
    Ok(match &input.operation {
        Operation::Execute {
            command: Command::Status { .. },
            ..
        } => GetRequestStatusResponse {
            outcome: Some(outcome),
        }
        .encode_to_vec(),
        Operation::Execute { .. } => match outcome {
            Outcome::Acquired(r) => r.encode_to_vec(),
            Outcome::Renewed(r) => r.encode_to_vec(),
            Outcome::Released(r) => r.encode_to_vec(),
            Outcome::Waiting(_) => return Err(unavailable()),
        },
        Operation::Wait { kind, .. } => {
            let outcome = match outcome {
                Outcome::Acquired(r) => acquire_response::Outcome::Acquired(Box::new(r)),
                Outcome::Waiting(s) => acquire_response::Outcome::Waiting(s),
                _ => return Err(unavailable()),
            };
            let response = AcquireResponse {
                outcome: Some(outcome),
            };
            match kind {
                WaitKind::Acquire => response.encode_to_vec(),
                WaitKind::CancelPending => CancelPendingResponse {
                    result: Some(response),
                }
                .encode_to_vec(),
            }
        }
        Operation::OpenSession | Operation::AcknowledgeSession { .. } => return Err(unavailable()),
    })
}

impl Operation {
    /// The core action this operation performs.
    pub fn action(&self) -> waiting::Action<'_> {
        match self {
            Operation::Wait {
                command,
                attempt,
                duration,
                kind,
            } => waiting::Action::Acquire {
                frame: attempt,
                command,
                duration: *duration,
                cancel: matches!(kind, WaitKind::CancelPending),
            },
            Operation::OpenSession => waiting::Action::Open,
            Operation::AcknowledgeSession { id, through } => waiting::Action::Acknowledge {
                id,
                through: *through,
            },
            Operation::Execute { command, attempt } => waiting::Action::Execute {
                frame: attempt,
                command,
            },
        }
    }
    /// A blocking Acquire holds its request open waiting for a grant.
    pub fn holds_wait(&self) -> bool {
        matches!(
            self,
            Operation::Wait {
                kind: WaitKind::Acquire,
                ..
            }
        )
    }
}

/// The error when an authority cannot hold another waiting request.
pub fn subscriptions_exhausted() -> RpcError {
    rejection(Rejection::Exhausted)
}

/// The body of one authority transaction. Runs synchronously inside the
/// adapter's atomic transaction; an `Err` must roll back every write.
pub fn transact(
    tx: &mut impl Transaction,
    semaphore: bool,
    subject: &str,
    operation: &Operation,
    now: u64,
    tokens: &mut dyn FnMut() -> Result<String, String>,
) -> Result<session::Output, String> {
    if semaphore {
        pintle_core::semaphore::initialize(tx)?;
    } else if pintle_core::semaphore::is_semaphore(tx)? {
        return Err("primitive mismatch".into());
    }
    waiting::apply_with_tokens(tx, subject, operation.action(), now, tokens)
}

/// Re-read a waiting attempt's outcome after a wake-up hint.
pub fn recheck(
    tx: &mut impl Transaction,
    subject: &str,
    operation: &Operation,
    now: u64,
) -> Result<session::Output, String> {
    let Operation::Wait {
        command, attempt, ..
    } = operation
    else {
        return Err("only waiting operations are rechecked".into());
    };
    session::execute(
        tx,
        subject,
        attempt,
        &Command::Status {
            id: command.id().to_owned(),
        },
        now,
        "",
    )
}

/// Whether a reply means the attempt is still queued.
pub fn is_pending(reply: &session::Output) -> bool {
    matches!(reply, session::Output::Waiting(waiting::State::Pending))
}

/// How long one unary request may hold a pending wait open, leaving margin to
/// reply before the request deadline.
pub fn hold_ms(deadline: u64, now: u64) -> u64 {
    deadline.saturating_sub(now).saturating_sub(100).min(8_000)
}

/// Delay until the next time-driven transition, measured from the later of
/// `now` and the stored authority clock. `None` means nothing is scheduled.
pub fn next_wakeup_delay(tx: &impl Transaction, now: u64) -> Result<Option<u64>, String> {
    let Some(next) = waiting::next_wakeup(tx)? else {
        return Ok(None);
    };
    let floor = pintle_core::counter(&tx.get("clock")?.unwrap_or_else(|| "0".into()))?;
    Ok(Some(next.saturating_sub(now.max(floor)).max(1)))
}
