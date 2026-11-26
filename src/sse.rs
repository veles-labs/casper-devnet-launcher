//! SSE listener using the unreleased EVM-aware Casper wire types.

pub mod config {
    use thiserror::Error;

    #[derive(Debug, Error)]
    pub enum ListenerConfigError {
        #[error("missing SSE endpoint URL")]
        MissingEndpoint,
    }

    #[derive(Clone, Debug)]
    pub struct ListenerConfig {
        endpoint: String,
    }

    impl ListenerConfig {
        pub fn builder() -> ListenerConfigBuilder {
            ListenerConfigBuilder::default()
        }

        pub fn endpoint(&self) -> &str {
            &self.endpoint
        }
    }

    #[derive(Debug, Default)]
    pub struct ListenerConfigBuilder {
        endpoint: Option<String>,
    }

    impl ListenerConfigBuilder {
        pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
            self.endpoint = Some(endpoint.into());
            self
        }

        pub fn build(self) -> Result<ListenerConfig, ListenerConfigError> {
            let endpoint = self
                .endpoint
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
                .ok_or(ListenerConfigError::MissingEndpoint)?;

            Ok(ListenerConfig { endpoint })
        }
    }
}

pub mod event {
    use casper_types_evm::{
        Block, BlockHash, EraId, FinalitySignature, InitiatorAddr, ProtocolVersion, PublicKey,
        TimeDiff, Timestamp, Transaction, TransactionHash, contract_messages::Messages,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::value::RawValue;

    /// Event emitted by a Casper node's server-sent event stream.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum SseEvent {
        ApiVersion(ProtocolVersion),
        DeployAccepted(serde_json::Value),
        BlockAdded {
            block_hash: BlockHash,
            block: Block,
        },
        DeployProcessed(serde_json::Value),
        DeployExpired(serde_json::Value),
        TransactionAccepted(Transaction),
        TransactionProcessed {
            transaction_hash: TransactionHash,
            initiator_addr: InitiatorAddr,
            timestamp: Timestamp,
            ttl: TimeDiff,
            block_hash: BlockHash,
            // MCP forwards the full result, including effects from other node revisions.
            execution_result: Box<RawValue>,
            messages: Messages,
        },
        TransactionExpired {
            transaction_hash: TransactionHash,
        },
        Fault {
            era_id: EraId,
            public_key: Box<PublicKey>,
            timestamp: Timestamp,
        },
        Step {
            era_id: EraId,
            execution_effects: Box<RawValue>,
        },
        Shutdown,
        FinalitySignature(FinalitySignature),
    }
}

use casper_types_evm::{Gas, U512, evm::ReceiptStatus};
use futures::StreamExt;
use reqwest_eventsource::{Event, EventSource};
use serde::Deserialize;
use serde_json::value::RawValue;
use thiserror::Error;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::mpsc;
use tracing::trace;
use url::Url;

use self::config::ListenerConfig;
use self::event::SseEvent;

// Read only the fields used in the console. State effects and other result fields
// can change independently of this summary.
#[derive(Deserialize)]
enum ExecutionSummary {
    Version1(Version1Summary),
    Version2 {
        consumed: Gas,
        error_message: Option<String>,
    },
    Evm {
        error_message: Option<String>,
        receipt: ReceiptSummary,
    },
}

#[derive(Deserialize)]
enum Version1Summary {
    Success { cost: U512 },
    Failure { cost: U512, error_message: String },
}

#[derive(Deserialize)]
struct ReceiptSummary {
    gas_used: u64,
    status: ReceiptStatus,
}

pub(crate) fn execution_summary(
    result: &RawValue,
) -> Result<(U512, Option<String>), serde_json::Error> {
    let summary = serde_json::from_str(result.get())?;
    Ok(match summary {
        ExecutionSummary::Version1(Version1Summary::Success { cost }) => (cost, None),
        ExecutionSummary::Version1(Version1Summary::Failure {
            cost,
            error_message,
        }) => (cost, Some(error_message)),
        ExecutionSummary::Version2 {
            consumed,
            error_message,
        } => (consumed.value(), error_message),
        ExecutionSummary::Evm {
            error_message,
            receipt,
        } => (
            receipt.gas_used.into(),
            error_message.or_else(|| receipt.status.message().map(str::to_owned)),
        ),
    })
}

#[derive(Debug, Error)]
pub enum ListenerError {
    #[error("unexpected SSE event type: {0}")]
    UnexpectedEventType(String),
    #[error("invalid SSE endpoint URL: {0}")]
    Url(#[from] url::ParseError),
    #[error("event source error: {0}")]
    EventSource(#[from] reqwest_eventsource::Error),
    #[error("blocking task error: {0}")]
    TaskJoin(#[from] tokio::task::JoinError),
}

pub async fn listener(
    config: ListenerConfig,
) -> Result<impl futures::Stream<Item = Result<SseEvent, ListenerError>>, ListenerError> {
    let endpoint_url = Url::parse(config.endpoint())?.to_string();
    let (event_tx, mut event_rx) = mpsc::channel::<Result<SseEvent, ListenerError>>(256);
    let (raw_tx, mut raw_rx) = mpsc::channel::<String>(256);

    let parse_event_tx = event_tx.clone();
    let endpoint = endpoint_url.clone();
    tokio::spawn(async move {
        while let Some(data) = raw_rx.recv().await {
            let parse_result = match tokio::task::spawn_blocking(move || {
                decode_event(&data)
                    .map_err(|error| (data.chars().take(100).collect::<String>(), error))
            })
            .await
            {
                Ok(Ok(event)) => Ok(event),
                Ok(Err((head, error))) => {
                    let timestamp = OffsetDateTime::now_utc()
                        .format(&Rfc3339)
                        .unwrap_or_else(|_| "unknown-time".to_string());
                    eprintln!(
                        "{timestamp} Skipping SSE event from {endpoint} ({error}, payload {head:?})"
                    );
                    continue;
                }
                Err(error) => Err(ListenerError::TaskJoin(error)),
            };
            if parse_event_tx.send(parse_result).await.is_err() {
                break;
            }
        }
    });

    tokio::spawn(async move {
        let mut event_source = EventSource::get(endpoint_url);
        trace!("starting to receive EVM-aware SSE events");

        while let Some(event) = event_source.next().await {
            match event {
                Ok(Event::Open) => {}
                Ok(Event::Message(message)) => {
                    if message.event != "message" {
                        let _ = event_tx
                            .send(Err(ListenerError::UnexpectedEventType(message.event)))
                            .await;
                        break;
                    }
                    if raw_tx.send(message.data).await.is_err() {
                        break;
                    }
                }
                Err(error) => {
                    let _ = event_tx.send(Err(ListenerError::EventSource(error))).await;
                    break;
                }
            }
        }
        event_source.close();
    });

    Ok(async_stream::stream! {
        while let Some(event) = event_rx.recv().await {
            yield event;
        }
    })
}

fn decode_event(data: &str) -> Result<SseEvent, serde_json::Error> {
    match serde_json::from_str(data) {
        Ok(event) => Ok(event),
        Err(initial_error) if initial_error.to_string().contains("unknown field `parsed`") => {
            // SSE renders CLValues with a presentation-only `parsed` field, while casper-types
            // intentionally accepts only the canonical `cl_type` and `bytes` representation.
            let mut value: serde_json::Value = serde_json::from_str(data)?;
            remove_cl_value_parsed_fields(&mut value);
            serde_json::from_value(value)
        }
        Err(error) => Err(error),
    }
}

fn remove_cl_value_parsed_fields(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Array(values) => {
            for value in values {
                remove_cl_value_parsed_fields(value);
            }
        }
        serde_json::Value::Object(object) => {
            if object.contains_key("cl_type") && object.contains_key("bytes") {
                object.remove("parsed");
            }
            for value in object.values_mut() {
                remove_cl_value_parsed_fields(value);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, time::Duration};

    use axum::{
        Router,
        response::sse::{Event, Sse},
        routing::get,
    };
    use casper_types_evm::{
        BlockHash, Digest, EvmTransactionHash, InitiatorAddr, TimeDiff, Timestamp, TransactionHash,
        evm::Address,
    };
    use futures::{StreamExt, stream};
    use serde_json::json;
    use tokio::net::TcpListener;

    use super::{
        ListenerConfig, SseEvent, U512, decode_event, execution_summary, listener,
        remove_cl_value_parsed_fields,
    };

    #[test]
    fn transaction_processed_preserves_osaka_effects() {
        let transaction_hash = TransactionHash::Evm(EvmTransactionHash::from_raw([7; 32]));
        let payload = json!({
            "TransactionProcessed": {
                "transaction_hash": transaction_hash,
                "initiator_addr": InitiatorAddr::Eoa(Address::new([3; 20])),
                "timestamp": Timestamp::zero(),
                "ttl": TimeDiff::from_seconds(60),
                "block_hash": BlockHash::new(Digest::from([5; 32])),
                "execution_result": {
                    "Evm": {
                        "initiator": Address::new([3; 20]),
                        "error_message": null,
                        "current_price": 1,
                        "limit": "21000",
                        "cost": "21000",
                        "refund": "0",
                        "size_estimate": 100,
                        "effects": [
                            {
                                "key": format!("balance-{}", "04".repeat(32)),
                                "kind": { "Write": { "CLValue": {
                                    "cl_type": "U512", "bytes": "0132", "parsed": "50"
                                } } }
                            },
                            {
                                "key": format!("evm-byte-code-{}", "05".repeat(32)),
                                "kind": { "Write": { "ByteCode": { "kind": "EvmOsaka", "bytes": "00" } } }
                            }
                        ],
                        "receipt": {
                            "status": "Revert",
                            "gas_used": 21_000,
                            "effective_gas_price": 5_000_000_000_000u64,
                            "contract_address": null,
                            "logs": []
                        }
                    }
                },
                "messages": []
            }
        });

        let event = decode_event(&payload.to_string()).expect("decode Osaka transaction");
        assert_eq!(serde_json::to_value(&event).unwrap(), payload);
        let SseEvent::TransactionProcessed {
            execution_result, ..
        } = event
        else {
            panic!("expected processed transaction");
        };
        assert_eq!(
            execution_summary(&execution_result).unwrap(),
            (U512::from(21_000u64), Some("EVM reverted".to_string()))
        );
    }

    #[test]
    fn execution_summary_reads_casper_cost_and_gas() {
        let v1 = serde_json::value::to_raw_value(&json!({
            "Version1": { "Failure": { "cost": "42", "error_message": "failed to execute" } }
        }))
        .unwrap();
        let v2 = serde_json::value::to_raw_value(&json!({
            "Version2": { "consumed": "123", "cost": "456", "error_message": null }
        }))
        .unwrap();

        assert_eq!(
            execution_summary(&v1).unwrap(),
            (U512::from(42u64), Some("failed to execute".to_string()))
        );
        assert_eq!(execution_summary(&v2).unwrap(), (U512::from(123u64), None));
    }

    #[tokio::test]
    async fn listener_keeps_reading_after_an_unreadable_event() {
        let socket = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = socket.local_addr().unwrap();
        let app = Router::new().route(
            "/events",
            get(|| async {
                Sse::new(
                    stream::iter([
                        Ok::<_, Infallible>(Event::default().data("{")),
                        Ok(Event::default().data(r#"{"ApiVersion":"2.2.2"}"#)),
                    ])
                    .chain(stream::pending()),
                )
            }),
        );
        let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
        let config = ListenerConfig::builder()
            .with_endpoint(format!("http://{address}/events"))
            .build()
            .unwrap();
        let events = listener(config).await.unwrap();
        futures::pin_mut!(events);

        let event = tokio::time::timeout(Duration::from_secs(5), events.next()).await;
        server.abort();
        assert!(matches!(
            event,
            Ok(Some(Ok(SseEvent::ApiVersion(version)))) if version.to_string() == "2.2.2"
        ));
    }

    #[test]
    fn removes_only_cl_value_presentation_fields() {
        let mut value = json!({
            "write": {
                "CLValue": {
                    "cl_type": "U64",
                    "bytes": "0100000000000000",
                    "parsed": 1
                }
            },
            "receipt": { "parsed": "preserved" }
        });

        remove_cl_value_parsed_fields(&mut value);

        assert!(value["write"]["CLValue"].get("parsed").is_none());
        assert_eq!(value["receipt"]["parsed"], "preserved");
    }
}

#[cfg(test)]
mod live_tests {
    use std::time::Duration;

    use casper_types_evm::{Transaction, TransactionHash};
    use futures::StreamExt;

    use super::config::ListenerConfig;
    use super::event::SseEvent;

    #[tokio::test]
    #[ignore = "requires a live EVM-enabled devnet"]
    async fn live_stream_decodes_evm_transaction_events() {
        let endpoint = std::env::var("CASPER_DEVNET_E2E_SSE_ENDPOINT")
            .expect("CASPER_DEVNET_E2E_SSE_ENDPOINT must be set");
        let config = ListenerConfig::builder()
            .with_endpoint(endpoint)
            .build()
            .expect("valid listener config");
        let stream = super::listener(config).await.expect("connect to SSE");
        futures::pin_mut!(stream);

        let observed = tokio::time::timeout(Duration::from_secs(120), async {
            let mut accepted = false;
            let mut processed = false;
            while let Some(event) = stream.next().await {
                match event.expect("all live SSE events should decode") {
                    SseEvent::TransactionAccepted(Transaction::Evm(_)) => accepted = true,
                    SseEvent::TransactionProcessed {
                        transaction_hash: TransactionHash::Evm(_),
                        execution_result,
                        ..
                    } => {
                        let result: serde_json::Value =
                            serde_json::from_str(execution_result.get()).unwrap();
                        processed = result.get("Evm").is_some()
                            && super::execution_summary(&execution_result).is_ok();
                    }
                    _ => {}
                }
                if accepted && processed {
                    return (accepted, processed);
                }
            }
            (accepted, processed)
        })
        .await
        .expect("timed out waiting for EVM SSE events");

        assert_eq!(observed, (true, true));
    }
}
