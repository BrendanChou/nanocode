use std::{collections::BTreeMap, sync::Arc, time::Duration};

use nanocode_http::types::HeaderMap;
use nanocode_mcp::{
    CallToolOutcome, CallToolParams, DetailedTask, EventStreamMessage, ListEventsResult, Message,
    PollEventsParams, PollEventsResult, ServerNotification, Session, StreamEventsParams,
    StreamFrame, StreamHandle, SubscribeEventsParams, SubscribeEventsResult, SubscriptionFilter,
    SubscriptionsListenParams, UnsubscribeEventsParams, UpdateTaskParams,
    decode_event_stream_message, decode_task_notification, protocol::JsonObject,
};
use nanocode_mcp_http::stateless::{Stateless, StatelessError, StatelessStream, add_param_headers};
use nanocode_platform::timeout;

use crate::{
    traits::{McpEventStream, McpTaskStream, McpTransport},
    types::{McpFuture, McpTransportError},
};

fn map_stateless_error(error: StatelessError) -> McpTransportError {
    match error {
        StatelessError::Rpc(rpc) => McpTransportError::Rpc(rpc),
        other => McpTransportError::Transport(other.to_string()),
    }
}

fn map_session_error(error: nanocode_mcp::Error) -> McpTransportError {
    match error {
        nanocode_mcp::Error::Rpc(rpc) => McpTransportError::Rpc(rpc),
        nanocode_mcp::Error::Closed => McpTransportError::Closed,
        other => McpTransportError::Transport(other.to_string()),
    }
}

pub struct StatelessTransport {
    client: Arc<Stateless>,
    endpoint: String,
    headers: HeaderMap,
    param_headers: BTreeMap<String, BTreeMap<String, String>>,
}

impl StatelessTransport {
    #[must_use]
    pub fn new(client: Arc<Stateless>, endpoint: impl Into<String>, headers: HeaderMap) -> Self {
        Self {
            client,
            endpoint: endpoint.into(),
            headers,
            param_headers: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_param_headers(
        mut self,
        event_name: impl Into<String>,
        mapping: BTreeMap<String, String>,
    ) -> Self {
        self.param_headers.insert(event_name.into(), mapping);
        self
    }

    fn headers_for(
        &self,
        event_name: &str,
        arguments: &JsonObject,
    ) -> Result<HeaderMap, McpTransportError> {
        let mut headers = self.headers.clone();
        if let Some(mapping) = self.param_headers.get(event_name) {
            add_param_headers(&mut headers, mapping, arguments).map_err(map_stateless_error)?;
        }
        Ok(headers)
    }
}

struct StatelessEventStream {
    stream: StatelessStream,
}

impl McpEventStream for StatelessEventStream {
    fn next<'a>(
        &'a mut self,
        idle_timeout: Option<Duration>,
    ) -> McpFuture<'a, Result<Option<EventStreamMessage>, McpTransportError>> {
        Box::pin(async move {
            loop {
                let message = match self.stream.next_message(idle_timeout).await {
                    Ok(Some(message)) => message,
                    Ok(None) => return Ok(None),
                    Err(StatelessError::Unanswered(msg)) if msg.contains("was idle for") => {
                        return Err(McpTransportError::IdleTimeout);
                    }
                    Err(error) => return Err(map_stateless_error(error)),
                };
                match message {
                    Message::Notification { method, params } => {
                        let notification = ServerNotification { method, params };
                        if let Some(decoded) = decode_event_stream_message(&notification)
                            .map_err(|error| McpTransportError::Protocol(error.to_string()))?
                        {
                            return Ok(Some(decoded));
                        }
                    }
                    Message::Response { .. } => return Ok(Some(EventStreamMessage::Closed)),
                    Message::Error { error, .. } => return Err(McpTransportError::Rpc(error)),
                    Message::Request { .. } => {}
                }
            }
        })
    }
}

struct StatelessTaskStream {
    stream: StatelessStream,
}

impl McpTaskStream for StatelessTaskStream {
    fn next<'a>(
        &'a mut self,
        idle_timeout: Option<Duration>,
    ) -> McpFuture<'a, Result<Option<DetailedTask>, McpTransportError>> {
        Box::pin(async move {
            loop {
                let message = match self.stream.next_message(idle_timeout).await {
                    Ok(Some(message)) => message,
                    Ok(None) => return Ok(None),
                    Err(StatelessError::Unanswered(msg)) if msg.contains("was idle for") => {
                        return Err(McpTransportError::IdleTimeout);
                    }
                    Err(error) => return Err(map_stateless_error(error)),
                };
                match message {
                    Message::Notification { method, params } => {
                        let notification = ServerNotification { method, params };
                        if let Some(task) = decode_task_notification(&notification)
                            .map_err(|error| McpTransportError::Protocol(error.to_string()))?
                        {
                            return Ok(Some(task));
                        }
                    }
                    Message::Response { .. } => return Ok(None),
                    Message::Error { error, .. } => return Err(McpTransportError::Rpc(error)),
                    Message::Request { .. } => {}
                }
            }
        })
    }
}

impl McpTransport for StatelessTransport {
    fn call_tool<'a>(
        &'a self,
        params: &'a CallToolParams,
    ) -> McpFuture<'a, Result<CallToolOutcome, McpTransportError>> {
        Box::pin(async move {
            self.client
                .call_tool_outcome(&self.endpoint, params, &self.headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn get_task<'a>(
        &'a self,
        task_id: &'a str,
    ) -> McpFuture<'a, Result<DetailedTask, McpTransportError>> {
        Box::pin(async move {
            self.client
                .get_task(&self.endpoint, task_id, &self.headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn update_task<'a>(
        &'a self,
        params: &'a UpdateTaskParams,
    ) -> McpFuture<'a, Result<(), McpTransportError>> {
        Box::pin(async move {
            self.client
                .update_task(&self.endpoint, params, &self.headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn cancel_task<'a>(&'a self, task_id: &'a str) -> McpFuture<'a, Result<(), McpTransportError>> {
        Box::pin(async move {
            self.client
                .cancel_task(&self.endpoint, task_id, &self.headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn list_events<'a>(
        &'a self,
        cursor: Option<String>,
    ) -> McpFuture<'a, Result<ListEventsResult, McpTransportError>> {
        Box::pin(async move {
            self.client
                .list_events(&self.endpoint, cursor, &self.headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn poll_events<'a>(
        &'a self,
        params: &'a PollEventsParams,
    ) -> McpFuture<'a, Result<PollEventsResult, McpTransportError>> {
        Box::pin(async move {
            let headers = self.headers_for(&params.name, &params.arguments)?;
            self.client
                .poll_events(&self.endpoint, params, &headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn open_event_stream<'a>(
        &'a self,
        params: &'a StreamEventsParams,
    ) -> McpFuture<'a, Result<Box<dyn McpEventStream>, McpTransportError>> {
        Box::pin(async move {
            let headers = self.headers_for(&params.name, &params.arguments)?;
            let stream = self
                .client
                .stream_events(&self.endpoint, params, &headers)
                .await
                .map_err(map_stateless_error)?;
            Ok(Box::new(StatelessEventStream { stream }) as Box<dyn McpEventStream>)
        })
    }

    fn subscribe_events<'a>(
        &'a self,
        params: &'a SubscribeEventsParams,
    ) -> McpFuture<'a, Result<SubscribeEventsResult, McpTransportError>> {
        Box::pin(async move {
            let headers = self.headers_for(&params.name, &params.arguments)?;
            self.client
                .subscribe_events(&self.endpoint, params, &headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn unsubscribe_events<'a>(
        &'a self,
        params: &'a UnsubscribeEventsParams,
    ) -> McpFuture<'a, Result<(), McpTransportError>> {
        Box::pin(async move {
            let headers = self.headers_for(&params.name, &params.arguments)?;
            self.client
                .unsubscribe_events(&self.endpoint, params, &headers)
                .await
                .map_err(map_stateless_error)
        })
    }

    fn open_task_stream<'a>(
        &'a self,
        task_ids: &'a [String],
    ) -> McpFuture<'a, Result<Box<dyn McpTaskStream>, McpTransportError>> {
        Box::pin(async move {
            let params = SubscriptionsListenParams {
                notifications: SubscriptionFilter {
                    task_ids: Some(task_ids.to_vec()),
                    ..SubscriptionFilter::default()
                },
                meta: None,
            };
            let stream = self
                .client
                .listen_subscriptions(&self.endpoint, &params, &self.headers)
                .await
                .map_err(map_stateless_error)?;
            Ok(Box::new(StatelessTaskStream { stream }) as Box<dyn McpTaskStream>)
        })
    }
}

pub struct SessionTransport {
    session: Session,
}

impl SessionTransport {
    #[must_use]
    pub const fn new(session: Session) -> Self {
        Self { session }
    }
}

struct SessionEventStream {
    handle: StreamHandle,
}

impl McpEventStream for SessionEventStream {
    fn next<'a>(
        &'a mut self,
        idle_timeout: Option<Duration>,
    ) -> McpFuture<'a, Result<Option<EventStreamMessage>, McpTransportError>> {
        Box::pin(async move {
            loop {
                let frame = match idle_timeout {
                    Some(limit) => timeout(limit, self.handle.next())
                        .await
                        .map_err(|_| McpTransportError::IdleTimeout)?,
                    None => self.handle.next().await,
                };
                let Some(frame) = frame else {
                    return Ok(None);
                };
                match frame {
                    StreamFrame::Notification(notification) => {
                        if let Some(decoded) = decode_event_stream_message(&notification)
                            .map_err(|error| McpTransportError::Protocol(error.to_string()))?
                        {
                            return Ok(Some(decoded));
                        }
                    }
                    StreamFrame::Completed(_) => return Ok(Some(EventStreamMessage::Closed)),
                    StreamFrame::Error(error) => return Err(map_session_error(error)),
                }
            }
        })
    }
}

struct SessionTaskStream {
    handle: StreamHandle,
}

impl McpTaskStream for SessionTaskStream {
    fn next<'a>(
        &'a mut self,
        idle_timeout: Option<Duration>,
    ) -> McpFuture<'a, Result<Option<DetailedTask>, McpTransportError>> {
        Box::pin(async move {
            loop {
                let frame = match idle_timeout {
                    Some(limit) => timeout(limit, self.handle.next())
                        .await
                        .map_err(|_| McpTransportError::IdleTimeout)?,
                    None => self.handle.next().await,
                };
                let Some(frame) = frame else {
                    return Ok(None);
                };
                match frame {
                    StreamFrame::Notification(notification) => {
                        if let Some(task) = decode_task_notification(&notification)
                            .map_err(|error| McpTransportError::Protocol(error.to_string()))?
                        {
                            return Ok(Some(task));
                        }
                    }
                    StreamFrame::Completed(_) => return Ok(None),
                    StreamFrame::Error(error) => return Err(map_session_error(error)),
                }
            }
        })
    }
}

impl McpTransport for SessionTransport {
    fn call_tool<'a>(
        &'a self,
        params: &'a CallToolParams,
    ) -> McpFuture<'a, Result<CallToolOutcome, McpTransportError>> {
        Box::pin(async move {
            self.session
                .call_tool_outcome(params)
                .await
                .map_err(map_session_error)
        })
    }

    fn get_task<'a>(
        &'a self,
        task_id: &'a str,
    ) -> McpFuture<'a, Result<DetailedTask, McpTransportError>> {
        Box::pin(async move {
            self.session
                .get_task(task_id)
                .await
                .map_err(map_session_error)
        })
    }

    fn update_task<'a>(
        &'a self,
        params: &'a UpdateTaskParams,
    ) -> McpFuture<'a, Result<(), McpTransportError>> {
        Box::pin(async move {
            self.session
                .update_task(params)
                .await
                .map_err(map_session_error)
        })
    }

    fn cancel_task<'a>(&'a self, task_id: &'a str) -> McpFuture<'a, Result<(), McpTransportError>> {
        Box::pin(async move {
            self.session
                .cancel_task(task_id)
                .await
                .map_err(map_session_error)
        })
    }

    fn list_events<'a>(
        &'a self,
        cursor: Option<String>,
    ) -> McpFuture<'a, Result<ListEventsResult, McpTransportError>> {
        Box::pin(async move {
            self.session
                .list_events(cursor)
                .await
                .map_err(map_session_error)
        })
    }

    fn poll_events<'a>(
        &'a self,
        params: &'a PollEventsParams,
    ) -> McpFuture<'a, Result<PollEventsResult, McpTransportError>> {
        Box::pin(async move {
            self.session
                .poll_events(params)
                .await
                .map_err(map_session_error)
        })
    }

    fn open_event_stream<'a>(
        &'a self,
        params: &'a StreamEventsParams,
    ) -> McpFuture<'a, Result<Box<dyn McpEventStream>, McpTransportError>> {
        Box::pin(async move {
            let handle = self
                .session
                .stream_events(params)
                .map_err(map_session_error)?;
            Ok(Box::new(SessionEventStream { handle }) as Box<dyn McpEventStream>)
        })
    }

    fn subscribe_events<'a>(
        &'a self,
        params: &'a SubscribeEventsParams,
    ) -> McpFuture<'a, Result<SubscribeEventsResult, McpTransportError>> {
        Box::pin(async move {
            self.session
                .subscribe_events(params)
                .await
                .map_err(map_session_error)
        })
    }

    fn unsubscribe_events<'a>(
        &'a self,
        params: &'a UnsubscribeEventsParams,
    ) -> McpFuture<'a, Result<(), McpTransportError>> {
        Box::pin(async move {
            self.session
                .unsubscribe_events(params)
                .await
                .map_err(map_session_error)
        })
    }

    fn open_task_stream<'a>(
        &'a self,
        task_ids: &'a [String],
    ) -> McpFuture<'a, Result<Box<dyn McpTaskStream>, McpTransportError>> {
        Box::pin(async move {
            let params = SubscriptionsListenParams {
                notifications: SubscriptionFilter {
                    task_ids: Some(task_ids.to_vec()),
                    ..SubscriptionFilter::default()
                },
                meta: None,
            };
            let handle = self
                .session
                .listen_subscriptions(&params)
                .map_err(map_session_error)?;
            Ok(Box::new(SessionTaskStream { handle }) as Box<dyn McpTaskStream>)
        })
    }
}
