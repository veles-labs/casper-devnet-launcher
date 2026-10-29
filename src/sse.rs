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
        execution::ExecutionResult,
    };
    use serde::{Deserialize, Serialize};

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
            execution_result: ExecutionResult,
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
            execution_effects: Box<serde_json::value::RawValue>,
        },
        Shutdown,
        FinalitySignature(FinalitySignature),
    }

    #[cfg(test)]
    mod tests {
        use casper_types_evm::evm::{Address, Receipt, ReceiptStatus};
        use casper_types_evm::execution::{Effects, EvmExecutionResult, ExecutionResult};
        use casper_types_evm::{
            BlockHash, Digest, EvmTransactionHash, Gas, InitiatorAddr, TimeDiff, Timestamp,
            TransactionHash, U512,
        };

        use super::SseEvent;

        #[test]
        fn evm_transaction_processed_roundtrips() {
            let transaction_hash = TransactionHash::Evm(EvmTransactionHash::from_raw([7; 32]));
            let event = SseEvent::TransactionProcessed {
                transaction_hash,
                initiator_addr: InitiatorAddr::Eoa(Address::new([9; 20])),
                timestamp: Timestamp::zero(),
                ttl: TimeDiff::from_seconds(60),
                block_hash: BlockHash::new(Digest::from([3; 32])),
                execution_result: ExecutionResult::Evm(Box::new(EvmExecutionResult {
                    initiator: Address::new([9; 20]),
                    error_message: None,
                    current_price: 1,
                    limit: Gas::new(21_000u64),
                    cost: U512::from(21_000u64),
                    refund: U512::zero(),
                    size_estimate: 100,
                    effects: Effects::new(),
                    receipt: Receipt {
                        status: ReceiptStatus::Success,
                        gas_used: 21_000,
                        effective_gas_price: 5_000_000_000_000,
                        contract_address: None,
                        logs: Vec::new(),
                    },
                })),
                messages: Vec::new(),
            };

            let json = serde_json::to_string(&event).expect("serialize EVM SSE event");
            let decoded: SseEvent = serde_json::from_str(&json).expect("deserialize EVM SSE event");

            let SseEvent::TransactionProcessed {
                transaction_hash: decoded_hash,
                execution_result: ExecutionResult::Evm(result),
                ..
            } = decoded
            else {
                panic!("expected EVM transaction-processed event");
            };
            assert_eq!(decoded_hash, transaction_hash);
            assert!(result.error_message.is_none());
            assert_eq!(result.receipt.status, ReceiptStatus::Success);
        }
    }
}

use futures::StreamExt;
use reqwest_eventsource::{Event, EventSource};
use thiserror::Error;
use tokio::sync::mpsc;
use tracing::trace;
use url::Url;

use self::config::ListenerConfig;
use self::event::SseEvent;

#[derive(Debug, Error)]
pub enum ListenerError {
    #[error("unexpected SSE event type: {0}")]
    UnexpectedEventType(String),
    #[error("failed to decode SSE event payload: {head}")]
    Decode {
        head: String,
        #[source]
        source: serde_json::Error,
    },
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
    tokio::spawn(async move {
        while let Some(data) = raw_rx.recv().await {
            let parse_result = match tokio::task::spawn_blocking(move || {
                let head = data.chars().take(100).collect::<String>();
                decode_event(&data).map_err(|source| ListenerError::Decode { head, source })
            })
            .await
            {
                Ok(result) => result,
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
    use serde_json::json;

    use super::remove_cl_value_parsed_fields;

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

    use casper_types_evm::execution::ExecutionResult;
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
                        execution_result: ExecutionResult::Evm(_),
                        ..
                    } => processed = true,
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
