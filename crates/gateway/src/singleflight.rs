//! Singleflight wire mapping and the platform-neutral step of one authority
//! transaction. All flight decisions live in pintle-core.
use crate::{RpcError, RpcResult, invalid, lease, unavailable};
use pintle_core::{
    Transaction,
    singleflight::{
        self as sf,
        durable::{Action, Authority, Rejection, Reply},
    },
};
use pintle_protocol::v1::*;
use prost::Message;

const RECORD: &str = "singleflight/v1";

pub fn known(method: &str) -> bool {
    matches!(
        method,
        "GetFlightGeneration" | "JoinFlight" | "CompleteFlight" | "CancelFlight" | "ObserveFlight"
    )
}
fn message<M: Message + Default>(bytes: &[u8]) -> RpcResult<M> {
    M::decode(bytes).map_err(|_| invalid("malformed protobuf"))
}
pub fn decode(method: &str, bytes: &[u8]) -> RpcResult<(ResourceId, Action)> {
    let (resource, action) = match method {
        "GetFlightGeneration" => (
            message::<GetFlightGenerationRequest>(bytes)?.resource,
            Action::Generation,
        ),
        "JoinFlight" => {
            let r: JoinFlightRequest = message(bytes)?;
            let generation =
                pintle_core::counter(&r.generation).map_err(|_| invalid("invalid generation"))?;
            (
                r.resource,
                Action::Join {
                    generation,
                    request_id: r.request_id,
                },
            )
        }
        "ObserveFlight" => {
            let r: ObserveFlightRequest = message(bytes)?;
            (r.resource, Action::Observe(r.ticket))
        }
        "CancelFlight" => {
            let r: CancelFlightRequest = message(bytes)?;
            (r.resource, Action::Cancel(r.ticket))
        }
        "CompleteFlight" => {
            use complete_flight_request::Completion;
            let r: CompleteFlightRequest = message(bytes)?;
            let outcome = match r.completion {
                Some(Completion::Value(v)) if v.len() <= sf::MAX_RESULT_BYTES => {
                    sf::Outcome::Value(v)
                }
                Some(Completion::Value(_)) => sf::Outcome::ResultTooLarge,
                Some(Completion::Failure(f)) => match FlightFailure::try_from(f) {
                    Ok(FlightFailure::FillFailed) => sf::Outcome::FillFailed,
                    Ok(FlightFailure::ResultTooLarge) => sf::Outcome::ResultTooLarge,
                    _ => return Err(invalid("unknown failure")),
                },
                None => return Err(invalid("completion required")),
            };
            (
                r.resource,
                Action::Complete {
                    ticket: r.ticket,
                    outcome,
                },
            )
        }
        _ => return Err(RpcError::new("unimplemented", "unknown RPC", 501)),
    };
    Ok((lease::checked_resource(resource)?, action))
}
/// Whether this action needs a fresh ticket capability from the adapter.
pub fn needs_nonce(action: &Action) -> bool {
    matches!(action, Action::Join { .. })
}

pub fn rejection(e: Rejection) -> RpcError {
    match e {
        Rejection::Invalid => invalid("invalid flight request"),
        Rejection::ClosedGeneration => RpcError::new(
            "failed_precondition",
            "generation closed; reconcile the cache before a fresh admission",
            400,
        ),
        Rejection::Conflict => RpcError::new(
            "already_exists",
            "completion conflicts with recorded outcome",
            409,
        ),
        Rejection::Core(sf::Error::UnknownTicket) => {
            RpcError::new("not_found", "unknown flight ticket", 404)
        }
        Rejection::Core(sf::Error::WrongRole) => RpcError::new(
            "permission_denied",
            "ticket role cannot perform this operation",
            403,
        ),
        Rejection::Core(sf::Error::Capacity | sf::Error::GenerationExhausted) => {
            RpcError::new("resource_exhausted", "flight capacity exhausted", 429)
        }
        Rejection::Core(sf::Error::Clock) => unavailable(),
    }
}
pub fn encode(method: &str, reply: Reply) -> RpcResult<Vec<u8>> {
    Ok(match reply {
        Reply::Generation(generation) => GetFlightGenerationResponse {
            generation: generation.to_string(),
        }
        .encode_to_vec(),
        Reply::Joined { ticket, producer } => {
            JoinFlightResponse { ticket, producer }.encode_to_vec()
        }
        Reply::Observation(o) => {
            use flight_observation::Outcome;
            let outcome = match o {
                sf::Observation::Pending => Outcome::Status(FlightStatus::Pending as i32),
                sf::Observation::Cancelled => Outcome::Status(FlightStatus::Cancelled as i32),
                sf::Observation::Finished(result) => match result {
                    sf::Outcome::Value(v) => Outcome::Value(v),
                    sf::Outcome::FillFailed => Outcome::Status(FlightStatus::FillFailed as i32),
                    sf::Outcome::LeaderExpired => {
                        Outcome::Status(FlightStatus::LeaderExpired as i32)
                    }
                    sf::Outcome::ResultTooLarge => {
                        Outcome::Status(FlightStatus::ResultTooLarge as i32)
                    }
                },
            };
            let observation = Some(FlightObservation {
                outcome: Some(outcome),
            });
            match method {
                "CompleteFlight" => CompleteFlightResponse { observation }.encode_to_vec(),
                "ObserveFlight" => ObserveFlightResponse { observation }.encode_to_vec(),
                "CancelFlight" => CancelFlightResponse { observation }.encode_to_vec(),
                _ => return Err(unavailable()),
            }
        }
    })
}

/// The body of one singleflight authority transaction. `initialized` says the
/// adapter's storage already existed: an initialized store with a missing
/// snapshot must never silently reissue generation one. Every call persists
/// the snapshot, including on rejection.
pub fn transact(
    tx: &mut impl Transaction,
    initialized: bool,
    now: u64,
    subject: &str,
    action: Action,
    nonce: &str,
) -> Result<std::result::Result<Reply, Rejection>, String> {
    let mut group = if initialized {
        Authority::restore(&tx.get(RECORD)?.ok_or("missing flight record")?)?
    } else {
        Authority::default()
    };
    let reply = group.apply(now, subject, action, nonce);
    tx.put(
        RECORD,
        &serde_json::to_string(&group).map_err(|e| e.to_string())?,
    )?;
    Ok(reply)
}
