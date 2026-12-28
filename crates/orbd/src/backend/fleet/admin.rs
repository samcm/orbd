//! `orbd.control.v1.Admin` (local unix socket): join tokens and the agent registry.

use super::Inner;
use super::registry::{self, Removal};
use crate::coordinator::epoch;
use crate::coordinator::store::{self, PoolUse};
use crate::model::{AgentId, unix_ms_now};
use crate::pki::{self, JoinToken};
use orbd_proto::control::v1 as pb;
use orbd_proto::control::v1::admin_server::Admin;
use std::sync::Arc;
use std::time::Duration;
use tonic::{Request, Response, Status};

pub const DEFAULT_TOKEN_TTL: Duration = Duration::from_secs(3600);

pub struct AdminService(pub(super) Arc<Inner>);

impl AdminService {
    pub fn into_server(self) -> pb::admin_server::AdminServer<Self> {
        pb::admin_server::AdminServer::new(self)
    }
}

fn internal(e: anyhow::Error) -> Status {
    tracing::error!(error = %format!("{e:#}"), "admin request failed");
    Status::internal(format!("{e:#}"))
}

#[tonic::async_trait]
impl Admin for AdminService {
    async fn create_join_token(
        &self,
        request: Request<pb::CreateJoinTokenRequest>,
    ) -> Result<Response<pb::CreateJoinTokenResponse>, Status> {
        let r = request.into_inner();
        pki::validate_agent_id(&r.agent_id).map_err(Status::invalid_argument)?;
        let ttl = match r.ttl_secs {
            0 => DEFAULT_TOKEN_TTL,
            s => Duration::from_secs(s),
        };
        let expires = unix_ms_now().saturating_add(ttl.as_millis() as u64);
        let url = match r.url.as_str() {
            "" => &self.0.agent_urls[0],
            u => self.0.agent_urls.iter().find(|a| *a == u).ok_or_else(|| {
                Status::invalid_argument(format!(
                    "{u:?} is not public_url or one of extra_urls ({})",
                    self.0.agent_urls.join(", ")
                ))
            })?,
        };
        let token = JoinToken::new(url, &self.0.ca.cert_der, &r.agent_id);
        let encoded = token.encode();
        self.0
            .db
            .call(move |c| registry::create_token(c, &token, expires))
            .await
            .map_err(internal)??;
        tracing::info!(agent = %r.agent_id, ttl_secs = ttl.as_secs(), "join token created");
        Ok(Response::new(pb::CreateJoinTokenResponse {
            token: encoded,
        }))
    }

    async fn list_agents(
        &self,
        _: Request<pb::ListAgentsRequest>,
    ) -> Result<Response<pb::ListAgentsResponse>, Status> {
        let backend = self.0.id.to_string();
        let pools: std::collections::HashMap<String, PoolUse> = self
            .0
            .db
            .call(move |c| store::pools(c, &backend))
            .await
            .map_err(internal)?
            .into_iter()
            .collect();
        let st = self.0.lock();
        let agents = st
            .agents
            .iter()
            .map(|(id, s)| {
                let used = pools.get(id.as_str()).copied().unwrap_or_default();
                let disk = s.heartbeat.as_ref().map(|(hb, _)| super::disk_report(hb));
                let d = disk.unwrap_or_default();
                pb::AgentInfo {
                    agent_id: id.to_string(),
                    removed: s.removed,
                    connected: s.session.is_some(),
                    enrolled_unix_ms: s.enrolled_ms,
                    certificate_expires_unix_ms: s.cert_not_after_ms,
                    capacity: s.hello.as_ref().and_then(|h| h.capacity),
                    disk_reported: disk.is_some(),
                    disk_free_bytes: d.free_bytes,
                    disk_total_bytes: d.total_bytes,
                    disk_allocated_bytes: d.allocated_bytes,
                    disk_reserve_bytes: d.reserve_bytes,
                    memory_available_bytes: s
                        .heartbeat
                        .as_ref()
                        .map_or(0, |(hb, _)| hb.memory_available_bytes),
                    memory_reserve_bytes: s
                        .heartbeat
                        .as_ref()
                        .map_or(0, |(hb, _)| hb.memory_reserve_bytes),
                    reserved: Some(used.held.into()),
                    orbs: used.orbs,
                    running_orbs: used.running,
                    overflow: s.hello.as_ref().is_some_and(|h| h.overflow),
                    refused_epoch: s.refused.unwrap_or_default(),
                    heard: s.hello.is_some(),
                }
            })
            .collect();
        Ok(Response::new(pb::ListAgentsResponse {
            agents,
            restored_unix_ms: st.restored.unwrap_or_default(),
        }))
    }

    async fn take_over(
        &self,
        _: Request<pb::TakeOverRequest>,
    ) -> Result<Response<pb::TakeOverResponse>, Status> {
        let refused: Vec<(String, u64)> = self
            .0
            .lock()
            .agents
            .iter()
            .filter(|(_, s)| !s.removed)
            .filter_map(|(id, s)| Some((id.to_string(), s.refused?)))
            .filter(|(_, seen)| *seen < epoch::MAX)
            .collect();
        let Some(seen) = refused.iter().map(|(_, e)| *e).max() else {
            return Err(Status::failed_precondition(
                "no agent refuses this coordinator: nothing was changed",
            ));
        };
        self.0
            .db
            .call(move |c| Ok(epoch::take_over(c, seen).map_err(|e| format!("{e:#}"))))
            .await
            .map_err(internal)?
            .map_err(Status::failed_precondition)?;
        tracing::warn!(
            seen,
            "an operator has this coordinator go above every other one at its next start"
        );
        Ok(Response::new(pb::TakeOverResponse {
            agent_ids: refused.into_iter().map(|(id, _)| id).collect(),
        }))
    }

    async fn remove_agent(
        &self,
        request: Request<pb::RemoveAgentRequest>,
    ) -> Result<Response<pb::RemoveAgentResponse>, Status> {
        let r = request.into_inner();
        let id = AgentId::new(r.agent_id);
        match self.0.remove(&id, r.force).await.map_err(internal)? {
            Removal::Unknown => Err(Status::not_found(format!(
                "no agent or join token for {id}"
            ))),
            Removal::Refused(t) => Err(Status::failed_precondition(format!(
                "{id} was not removed: that is for good, it can never connect again, and these \
                 orbs would be lost with their disks:\n  {}\nMove or delete them first. If the \
                 agent is dead for good, `orbd agent remove {id} --force` removes it all the \
                 same: they stay recorded on it, and no job for them works any more",
                t.held.join("\n  ")
            ))),
            Removal::Removed(t) => Ok(Response::new(pb::RemoveAgentResponse {
                lost: t.held,
                moves: t.others,
            })),
        }
    }
}

// --- CLI (`orbd join-token`, `orbd agent list|remove`) ---------------------------

async fn client(
    socket: &std::path::Path,
) -> anyhow::Result<pb::admin_client::AdminClient<tonic::transport::Channel>> {
    use anyhow::Context;
    let channel = crate::amp::dispatch::connect(socket)
        .await
        .with_context(|| {
            format!(
                "connecting to {} (is the coordinator running?)",
                socket.display()
            )
        })?;
    Ok(pb::admin_client::AdminClient::new(channel))
}

fn status(s: Status) -> anyhow::Error {
    anyhow::anyhow!("{}", s.message())
}

/// `orbd agent take-over`: returns what to do next.
pub async fn cli_take_over(socket: &std::path::Path) -> anyhow::Result<String> {
    let r = client(socket)
        .await?
        .take_over(pb::TakeOverRequest {})
        .await
        .map_err(status)?
        .into_inner();
    Ok(format!(
        "restart the coordinator now: from then on {} accept{} it, and no coordinator that \
         started before",
        r.agent_ids.join(", "),
        if r.agent_ids.len() == 1 { "s" } else { "" }
    ))
}

/// Creates a join token; returns it as one line.
pub async fn cli_join_token(
    socket: &std::path::Path,
    agent_id: &str,
    ttl: Duration,
    url: Option<&str>,
) -> anyhow::Result<String> {
    let r = client(socket)
        .await?
        .create_join_token(pb::CreateJoinTokenRequest {
            agent_id: agent_id.to_owned(),
            ttl_secs: ttl.as_secs().max(1),
            url: url.unwrap_or_default().to_owned(),
        })
        .await
        .map_err(status)?;
    Ok(r.into_inner().token)
}

/// `orbd agent remove`: returns what became of the orbs the agent had to do with, one line
/// each.
pub async fn cli_remove(
    socket: &std::path::Path,
    agent_id: &str,
    force: bool,
) -> anyhow::Result<Vec<String>> {
    let r = client(socket)
        .await?
        .remove_agent(pb::RemoveAgentRequest {
            agent_id: agent_id.to_owned(),
            force,
        })
        .await
        .map_err(status)?
        .into_inner();
    Ok([r.lost, r.moves].concat())
}
