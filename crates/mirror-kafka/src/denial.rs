//! Authorization and authentication failures of Kafka clients.
//!
//! A broker that refuses a credential, or a request made with one, does
//! so for as long as the credential and the ACLs stay as they are: trying
//! again is a silent hang. Everything else librdkafka reports (a broker
//! down, a timeout, a leader change) can pass, and is retried by the
//! callers as before.
//!
//! The refusal reaches a client in several ways, and each is classified
//! here, by [`Denial::of_code`]:
//!
//! - as the error of a call (`fetch_watermarks`, a delivery report);
//! - as an event from a poll (a consumer's per-partition and group errors,
//!   which are also given to the error callback);
//! - as an error callback alone, which only a poll serves: a wrong
//!   password makes every blocking call time out, and the callback is
//!   what says why. [`EventContext`] records the first such denial, and
//!   [`serve_events`] polls a client that nothing else polls.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::client::ClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError as RdKafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::metadata::Metadata;
use rdkafka::topic_partition_list::TopicPartitionList;
use rdkafka::util::Timeout;

use crate::{KafkaConnection, KafkaError};

/// What a broker refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Denial {
    /// The credential has no ACL on a topic for the operation (read,
    /// write, describe).
    Topic,
    /// The credential has no READ on a consumer group.
    Group,
    /// The credential has no ACL for an operation on the cluster.
    Cluster,
    /// The credential has no ACL on a transactional id.
    TransactionalId,
    /// The broker did not accept the credential: a wrong user name or
    /// password, or a mechanism the broker does not offer for it.
    Authentication,
}

impl Denial {
    /// The denial a librdkafka error code reports, or `None` for every
    /// error that can pass.
    pub fn of_code(code: RDKafkaErrorCode) -> Option<Self> {
        match code {
            RDKafkaErrorCode::TopicAuthorizationFailed => Some(Denial::Topic),
            RDKafkaErrorCode::GroupAuthorizationFailed => Some(Denial::Group),
            RDKafkaErrorCode::ClusterAuthorizationFailed => Some(Denial::Cluster),
            RDKafkaErrorCode::TransactionalIdAuthorizationFailed => Some(Denial::TransactionalId),
            RDKafkaErrorCode::SaslAuthenticationFailed | RDKafkaErrorCode::Authentication => {
                Some(Denial::Authentication)
            }
            _ => None,
        }
    }

    /// [`Self::of_code`] of whatever code `error` carries, whichever call,
    /// event or delivery report it came from.
    pub fn of_error(error: &RdKafkaError) -> Option<Self> {
        error.rdkafka_error_code().and_then(Self::of_code)
    }

    /// What was refused, naming the topic or group where `scope` has one,
    /// the cluster and the credential's user, `detail` (the broker's
    /// words), and what the operator can do about it.
    pub(crate) fn message(self, scope: &Scope<'_>, detail: &str) -> String {
        let cluster = scope.connection.describe();
        // librdkafka's reasons end in a full stop.
        let detail = detail.trim_end_matches('.');
        match self {
            Denial::Topic => {
                let topic = scope.topic.unwrap_or("a topic");
                format!(
                    "topic {topic} on {cluster}: {detail}; the credential needs ACLs on the \
                     topic (DESCRIBE and READ to read it, DESCRIBE and WRITE to write it)"
                )
            }
            Denial::Group => {
                let group = scope.group.unwrap_or("a consumer group");
                format!(
                    "consumer group {group} on {cluster}: {detail}; the credential needs READ \
                     on the group (source.group-id for a mirror, --group-id for restore)"
                )
            }
            Denial::Cluster => format!(
                "a cluster operation on {cluster}: {detail}; the credential lacks an ACL on \
                 the cluster"
            ),
            Denial::TransactionalId => format!(
                "a transactional id on {cluster}: {detail}; the credential lacks an ACL on the \
                 transactional id"
            ),
            Denial::Authentication => format!(
                "SASL authentication on {cluster}: {detail}; check the user name, the password \
                 and the mechanism"
            ),
        }
    }
}

/// What a client was doing when a broker refused it, for the message.
#[derive(Clone, Copy)]
pub(crate) struct Scope<'a> {
    pub connection: &'a KafkaConnection,
    pub topic: Option<&'a str>,
    pub group: Option<&'a str>,
}

impl<'a> Scope<'a> {
    pub fn new(connection: &'a KafkaConnection) -> Self {
        Self {
            connection,
            topic: None,
            group: None,
        }
    }

    pub fn topic(mut self, topic: &'a str) -> Self {
        self.topic = Some(topic);
        self
    }

    pub fn group(mut self, group: &'a str) -> Self {
        self.group = Some(group);
        self
    }

    /// The error for a denial, in the words of `detail`.
    pub fn denied(&self, denial: Denial, detail: &str) -> KafkaError {
        KafkaError::Denied(denial.message(self, detail))
    }

    /// `error` as [`KafkaError::Denied`] if it is a denial, else as
    /// `otherwise` makes it.
    pub fn classify(
        &self,
        error: RdKafkaError,
        otherwise: impl FnOnce(RdKafkaError) -> KafkaError,
    ) -> KafkaError {
        match Denial::of_error(&error) {
            Some(denial) => self.denied(denial, &error.to_string()),
            None => otherwise(error),
        }
    }
}

/// The first denial a client's error callback reported.
#[derive(Default)]
pub(crate) struct ClientEvents {
    denial: Mutex<Option<(Denial, String)>>,
}

impl ClientEvents {
    pub(crate) fn note(&self, denial: Denial, detail: &str) {
        let mut first = self.denial.lock().unwrap_or_else(|p| p.into_inner());
        first.get_or_insert_with(|| (denial, detail.to_string()));
    }

    /// The denial reported since the last call, if any. Only a failed
    /// call asks: a denial that a later call did not repeat is not held
    /// against it.
    pub fn take(&self) -> Option<(Denial, String)> {
        self.denial.lock().unwrap_or_else(|p| p.into_inner()).take()
    }

    /// [`Self::take`] as an error in the words of `scope`.
    pub fn take_error(&self, scope: &Scope<'_>) -> Option<KafkaError> {
        self.take().map(|(d, detail)| scope.denied(d, &detail))
    }
}

/// The context of every client: librdkafka's error callback logs, as
/// rdkafka's default does, and a denial is kept for the call that failed
/// because of it.
#[derive(Clone, Default)]
pub(crate) struct EventContext {
    events: Arc<ClientEvents>,
}

impl EventContext {
    pub(crate) fn events(&self) -> Arc<ClientEvents> {
        Arc::clone(&self.events)
    }
}

impl ClientContext for EventContext {
    fn error(&self, error: RdKafkaError, reason: &str) {
        tracing::error!("librdkafka: {}: {}", error, reason);
        if let Some(denial) = Denial::of_error(&error) {
            self.events.note(denial, &format!("{error}: {reason}"));
        }
    }
}

/// The commit callback is called for the commits librdkafka reports to
/// the application: the automatic ones, and none of the manual commits of
/// `commit_pending`, whose failure it only logs (`COMMITFAIL`), as
/// rust-rdkafka sets no offset commit callback of its own.
impl ConsumerContext for EventContext {
    fn commit_callback(&self, result: KafkaResult<()>, _offsets: &TopicPartitionList) {
        if let Err(e) = result {
            if let Some(denial) = Denial::of_error(&e) {
                self.events.note(denial, &e.to_string());
            }
        }
    }
}

/// A consumer that only the caller's blocking calls drive.
pub(crate) type EventConsumer = BaseConsumer<EventContext>;

/// How many events one [`serve_events`] serves at most.
const MAX_EVENTS: usize = 100;

/// Serve the events librdkafka queued for `consumer`: nothing else polls
/// a client that makes blocking calls only, and the error callback runs
/// in a poll. Returns the denial among them, if any. The consumer must
/// have nothing assigned, so that no message can arrive.
pub(crate) fn serve_events(
    consumer: &EventConsumer,
    events: &ClientEvents,
) -> Option<(Denial, String)> {
    for _ in 0..MAX_EVENTS {
        match consumer.poll(Duration::ZERO) {
            None => break,
            Some(Err(e)) => {
                tracing::debug!(error = %e, "client event");
                if let Some(denial) = Denial::of_error(&e) {
                    events.note(denial, &e.to_string());
                }
            }
            Some(Ok(_)) => {}
        }
    }
    events.take()
}

/// After a call of `consumer` failed, the denial that explains it, if
/// there is one: the denial among the client's queued events, and, when
/// `check_topic` (the call found no such topic), the refusal in the topic's
/// metadata: to a watermark query a topic the credential may not describe
/// is merely an unknown partition.
fn explain_failure(
    consumer: &EventConsumer,
    events: &ClientEvents,
    scope: &Scope<'_>,
    check_topic: bool,
) -> Option<KafkaError> {
    if let Some((denial, detail)) = serve_events(consumer, events) {
        return Some(scope.denied(denial, &detail));
    }
    let topic = scope.topic.filter(|_| check_topic)?;
    let metadata = consumer
        .fetch_metadata(Some(topic), Timeout::After(Duration::from_secs(2)))
        .ok()?;
    topic_refusal(&metadata, scope)
}

/// The denial in `metadata` for the scope's topic: a topic the credential
/// may not describe is answered with an error code for the topic, not
/// with a failed request.
pub(crate) fn topic_refusal(metadata: &Metadata, scope: &Scope<'_>) -> Option<KafkaError> {
    let topic = scope.topic?;
    metadata
        .topics()
        .iter()
        .filter(|t| t.name() == topic)
        .find_map(|t| t.error())
        .map(RDKafkaErrorCode::from)
        .and_then(|code| Denial::of_code(code).map(|denial| (denial, code)))
        .map(|(denial, code)| scope.denied(denial, &code.to_string()))
}

/// What a query that cannot find a topic says when the credential may not
/// describe it, as far as the query can tell.
fn is_unknown_topic(error: &RdKafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::UnknownPartition
                | RDKafkaErrorCode::UnknownTopic
                | RDKafkaErrorCode::UnknownTopicOrPartition
        )
    )
}

/// How long one slice of [`call_serving_events`] waits.
const SLICE: Duration = Duration::from_secs(1);

/// Run a blocking call of `consumer` that waits for `timeout` for an
/// answer, in slices, and serve the client's events between them: a
/// denial ends the call when it happens, not when `timeout` has run out.
///
/// A slice that fails after waiting its whole time is asked again until
/// `timeout` is out, as the one long call would have waited; a call that
/// fails sooner has its answer. So the call must be one that can be asked
/// twice (a query). A failure that is not a denial is `otherwise` of the
/// last error.
pub(crate) fn call_serving_events<T>(
    consumer: &EventConsumer,
    events: &ClientEvents,
    scope: &Scope<'_>,
    timeout: Duration,
    mut call: impl FnMut(Timeout) -> KafkaResult<T>,
    otherwise: impl FnOnce(RdKafkaError) -> KafkaError,
) -> Result<T, KafkaError> {
    let deadline = Instant::now() + timeout;
    loop {
        let slice = SLICE.min(deadline.saturating_duration_since(Instant::now()));
        let started = Instant::now();
        let e = match call(Timeout::After(slice)) {
            Ok(v) => {
                // The credential works: a denial reported earlier, by a
                // login that has since succeeded, is over.
                events.take();
                return Ok(v);
            }
            Err(e) => e,
        };
        // A call that was refused has its answer, however long it took.
        if Denial::of_error(&e).is_some() {
            return Err(scope.classify(e, otherwise));
        }
        // A slice this short is the last: an immediate failure in it would
        // be asked again until the deadline.
        let waited_the_slice = slice > SLICE_MARGIN && started.elapsed() + SLICE_MARGIN >= slice;
        let more_to_wait = waited_the_slice && Instant::now() < deadline;
        let check_topic = !more_to_wait && is_unknown_topic(&e);
        if let Some(denied) = explain_failure(consumer, events, scope, check_topic) {
            return Err(denied);
        }
        if !more_to_wait {
            return Err(scope.classify(e, otherwise));
        }
    }
}

/// A call that returns this much before its slice is out has waited it;
/// a slice no longer than this is the last.
const SLICE_MARGIN: Duration = Duration::from_millis(100);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_and_authentication_failures_are_denials() {
        use RDKafkaErrorCode::*;
        for (code, denial) in [
            (TopicAuthorizationFailed, Denial::Topic),
            (GroupAuthorizationFailed, Denial::Group),
            (ClusterAuthorizationFailed, Denial::Cluster),
            (TransactionalIdAuthorizationFailed, Denial::TransactionalId),
            (SaslAuthenticationFailed, Denial::Authentication),
            (Authentication, Denial::Authentication),
        ] {
            assert_eq!(Denial::of_code(code), Some(denial), "{code:?}");
        }
    }

    #[test]
    fn what_can_pass_is_not_a_denial() {
        use RDKafkaErrorCode::*;
        for code in [
            AllBrokersDown,
            BrokerTransportFailure,
            OperationTimedOut,
            RequestTimedOut,
            NotLeaderForPartition,
            LeaderNotAvailable,
            UnknownTopicOrPartition,
            UnknownPartition,
            NotCoordinator,
            CoordinatorNotAvailable,
            AutoOffsetReset,
            OffsetOutOfRange,
            SSL,
            MessageTimedOut,
            QueueFull,
        ] {
            assert_eq!(Denial::of_code(code), None, "{code:?}");
        }
    }

    /// Whichever way rdkafka wraps the code.
    #[test]
    fn a_denial_is_found_in_every_kind_of_error() {
        use RDKafkaErrorCode::*;
        let code = TopicAuthorizationFailed;
        for e in [
            RdKafkaError::MessageConsumption(code),
            RdKafkaError::MessageConsumptionFatal(code),
            RdKafkaError::MessageProduction(code),
            RdKafkaError::MetadataFetch(code),
            RdKafkaError::OffsetFetch(code),
            RdKafkaError::ConsumerCommit(code),
            RdKafkaError::Global(code),
        ] {
            assert_eq!(Denial::of_error(&e), Some(Denial::Topic), "{e:?}");
        }
        assert_eq!(
            Denial::of_error(&RdKafkaError::MessageConsumption(AllBrokersDown)),
            None
        );
        assert_eq!(Denial::of_error(&RdKafkaError::NoMessageReceived), None);
    }

    fn connection() -> KafkaConnection {
        KafkaConnection::new("kafka.example:9095").with_properties([
            ("sasl.username".to_string(), "site-a.reader".to_string()),
            ("sasl.password".to_string(), "not-printed".to_string()),
        ])
    }

    #[test]
    fn a_denial_names_what_was_refused_and_the_connection() {
        let conn = connection();
        let topic = Scope::new(&conn).topic("site-a.ops");
        let group = Scope::new(&conn).group("site-a.mirror-ops");
        let cases = [
            (
                Denial::Topic,
                topic,
                "topic site-a.ops on kafka.example:9095",
            ),
            (
                Denial::Group,
                group,
                "consumer group site-a.mirror-ops on kafka.example:9095",
            ),
            (
                Denial::Cluster,
                topic,
                "a cluster operation on kafka.example:9095",
            ),
            (
                Denial::TransactionalId,
                topic,
                "a transactional id on kafka.example:9095",
            ),
            (
                Denial::Authentication,
                topic,
                "SASL authentication on kafka.example:9095",
            ),
        ];
        for (denial, scope, names) in cases {
            let message = denial.message(&scope, "Broker: refused");
            assert!(message.starts_with(names), "{message}");
            assert!(message.contains("user site-a.reader"), "{message}");
            assert!(message.contains("Broker: refused"), "{message}");
            assert!(!message.contains("not-printed"), "{message}");
        }
    }

    #[test]
    fn classify_turns_a_denial_into_denied_and_leaves_the_rest() {
        let conn = connection();
        let scope = Scope::new(&conn).topic("ops");
        let denied = scope.classify(
            RdKafkaError::MessageProduction(RDKafkaErrorCode::TopicAuthorizationFailed),
            |e| KafkaError::Read(e.to_string()),
        );
        assert!(
            matches!(&denied, KafkaError::Denied(m) if m.starts_with("topic ops on")),
            "{denied:?}"
        );
        let passing = scope.classify(
            RdKafkaError::MessageProduction(RDKafkaErrorCode::AllBrokersDown),
            |e| KafkaError::Read(e.to_string()),
        );
        assert!(matches!(passing, KafkaError::Read(_)), "{passing:?}");
    }

    /// A call that fails at once has its answer: it is not asked again
    /// until the deadline, whatever the slice, and a failure that is not
    /// about an unknown topic costs no metadata request.
    #[test]
    fn a_failure_that_comes_at_once_is_not_asked_again() {
        let conn = KafkaConnection::new("127.0.0.1:1");
        let context = EventContext::default();
        let events = context.events();
        let consumer: EventConsumer = conn
            .client_config()
            .create_with_context(context)
            .expect("client");
        let scope = Scope::new(&conn).topic("ops");
        for timeout in [Duration::from_millis(50), Duration::from_millis(600)] {
            let mut calls = 0;
            let started = Instant::now();
            let err = call_serving_events(
                &consumer,
                &events,
                &scope,
                timeout,
                |_| -> KafkaResult<()> {
                    calls += 1;
                    Err(RdKafkaError::MetadataFetch(
                        RDKafkaErrorCode::AllBrokersDown,
                    ))
                },
                |e| KafkaError::Read(e.to_string()),
            )
            .expect_err("fails");
            assert!(matches!(err, KafkaError::Read(_)), "{err:?}");
            assert_eq!(calls, 1, "{timeout:?}");
            assert!(
                started.elapsed() < Duration::from_millis(400),
                "{timeout:?}"
            );
        }
    }

    #[test]
    fn only_an_unknown_topic_is_looked_up_in_the_metadata() {
        use RDKafkaErrorCode::*;
        for code in [UnknownPartition, UnknownTopic, UnknownTopicOrPartition] {
            assert!(
                is_unknown_topic(&RdKafkaError::MetadataFetch(code)),
                "{code:?}"
            );
        }
        for code in [OperationTimedOut, AllBrokersDown, NotCoordinator] {
            assert!(
                !is_unknown_topic(&RdKafkaError::MetadataFetch(code)),
                "{code:?}"
            );
        }
    }

    /// An automatic commit that fails is reported to the commit callback
    /// only.
    #[test]
    fn the_commit_callback_records_a_refused_commit_only() {
        use rdkafka::TopicPartitionList;
        let context = EventContext::default();
        let events = context.events();
        let offsets = TopicPartitionList::new();
        context.commit_callback(Ok(()), &offsets);
        context.commit_callback(
            Err(RdKafkaError::ConsumerCommit(
                RDKafkaErrorCode::RebalanceInProgress,
            )),
            &offsets,
        );
        assert!(events.take().is_none(), "a commit that can be tried again");
        context.commit_callback(
            Err(RdKafkaError::ConsumerCommit(
                RDKafkaErrorCode::GroupAuthorizationFailed,
            )),
            &offsets,
        );
        let (denial, detail) = events.take().expect("a denial");
        assert_eq!(denial, Denial::Group);
        assert!(detail.contains("Group authorization failed"), "{detail}");
    }

    /// A call that is refused is not asked again because its slice ran
    /// long: the answer is the denial.
    #[test]
    fn a_denied_call_is_not_asked_again_after_a_long_slice() {
        let conn = KafkaConnection::new("127.0.0.1:1");
        let context = EventContext::default();
        let events = context.events();
        let consumer: EventConsumer = conn
            .client_config()
            .create_with_context(context)
            .expect("client");
        let scope = Scope::new(&conn).topic("ops");
        let mut calls = 0;
        let err = call_serving_events(
            &consumer,
            &events,
            &scope,
            Duration::from_secs(5),
            |_| -> KafkaResult<()> {
                calls += 1;
                std::thread::sleep(SLICE);
                Err(RdKafkaError::MetadataFetch(
                    RDKafkaErrorCode::TopicAuthorizationFailed,
                ))
            },
            |e| KafkaError::Read(e.to_string()),
        )
        .expect_err("refused");
        assert!(matches!(err, KafkaError::Denied(_)), "{err:?}");
        assert_eq!(calls, 1);
    }

    #[test]
    fn the_error_callback_keeps_the_first_denial_until_asked() {
        let context = EventContext::default();
        let events = context.events();
        context.error(
            RdKafkaError::Global(RDKafkaErrorCode::AllBrokersDown),
            "all brokers down",
        );
        assert!(events.take().is_none(), "a broker down is not a denial");
        context.error(
            RdKafkaError::Global(RDKafkaErrorCode::Authentication),
            "bad password",
        );
        context.error(
            RdKafkaError::Global(RDKafkaErrorCode::GroupAuthorizationFailed),
            "later",
        );
        let (denial, detail) = events.take().expect("a denial");
        assert_eq!(denial, Denial::Authentication);
        assert!(detail.contains("bad password"), "{detail}");
        assert!(events.take().is_none(), "taken once");
    }
}
