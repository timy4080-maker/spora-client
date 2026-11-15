//! Explicit local operator provisioning for synthetic profiles; no device authorization protocol.
use serde::{Deserialize, Serialize};
use spora_core::{
    relay::{Relay, RelayConfig},
    *,
};
use spora_synthetic::initial_state;
use std::{fs, path::Path};

#[derive(Clone, Serialize, Deserialize)]
pub struct QueueAccess {
    pub source: Source,
    pub write_token: String,
    pub admin_token: String,
}
pub fn make_queue(service_id: &str, endpoint: &str) -> Result<(QueueAccess, QueueCreate)> {
    let access = QueueAccess {
        source: Source {
            service_id: service_id.into(),
            endpoint: endpoint.into(),
            queue_id: new_id(),
            generation: new_id(),
            read_token: secret(),
        },
        write_token: secret(),
        admin_token: secret(),
    };
    let request = QueueCreate {
        queue_id: access.source.queue_id.clone(),
        generation: access.source.generation.clone(),
        read_token_hash: digest(&from_b64(&access.source.read_token)?),
        write_token_hash: digest(&from_b64(&access.write_token)?),
        admin_token_hash: digest(&from_b64(&access.admin_token)?),
    };
    Ok((access, request))
}
pub fn init_relay(directory: &Path) -> Result<RelayConfig> {
    if directory.exists() {
        return Err(Error::Conflict);
    }
    fs::create_dir_all(directory)?;
    let config = Relay::create(&directory.join("relay.db"))?;
    fs::write(
        directory.join("relay.json"),
        serde_json::to_vec_pretty(&config)?,
    )?;
    Ok(config)
}
pub fn queue_for(
    client: &mut Client,
    service_id: &str,
    endpoint: &str,
    provision: impl Fn(&QueueCreate) -> Result<()>,
) -> Result<QueueAccess> {
    let path = client.directory().join("queue.json");
    if path.exists() {
        let existing: QueueAccess = serde_json::from_slice(&fs::read(path)?)?;
        if existing.source.service_id != service_id || existing.source.endpoint != endpoint {
            return Err(Error::Conflict);
        }
        provision(&QueueCreate {
            queue_id: existing.source.queue_id.clone(),
            generation: existing.source.generation.clone(),
            read_token_hash: digest(&from_b64(&existing.source.read_token)?),
            write_token_hash: digest(&from_b64(&existing.write_token)?),
            admin_token_hash: digest(&from_b64(&existing.admin_token)?),
        })?;
        client.add_source(&existing.source)?;
        return Ok(existing);
    }
    let (access, request) = make_queue(service_id, endpoint)?;
    // Persist intent before provisioning. Retrying the same explicit provisioning is idempotent.
    fs::write(&path, serde_json::to_vec_pretty(&access)?)?;
    provision(&request)?;
    client.add_source(&access.source)?;
    Ok(access)
}
pub fn install_pair(
    sender: &mut Client,
    recipient: &mut Client,
    sender_queue: &QueueAccess,
    recipient_queue: &QueueAccess,
    conversation: &str,
    own_sync: bool,
) -> Result<()> {
    if own_sync != (sender.profile().owner_id == recipient.profile().owner_id) {
        return Err(Error::InvalidArgument(
            "own-sync requires the same owner; peers require different owners",
        ));
    }
    let session_id = new_id();
    let generation = new_id();
    let state = initial_state(&secret())?;
    let route = |destination: &Profile, queue: &QueueAccess| Route {
        route_id: new_id(),
        version: 1,
        destination_device: destination.device_id.clone(),
        device_generation: destination.device_generation.clone(),
        service_id: queue.source.service_id.clone(),
        endpoint: queue.source.endpoint.clone(),
        queue_id: queue.source.queue_id.clone(),
        generation: queue.source.generation.clone(),
        write_token: queue.write_token.clone(),
        operator_id: "synthetic-local-operator".into(),
        failure_domain: "single-local-machine".into(),
    };
    let forward = Session {
        session_id: session_id.clone(),
        session_generation: generation.clone(),
        local_device: sender.profile().device_id.clone(),
        peer_device: recipient.profile().device_id.clone(),
        peer_generation: recipient.profile().device_generation.clone(),
        contact_id: recipient.profile().owner_id.clone(),
        conversation_id: conversation.into(),
        own_sync,
        revision: 0,
        provider_id: TEST_SUITE.into(),
        state: state.clone(),
        routes: vec![route(recipient.profile(), recipient_queue)],
    };
    let reverse = Session {
        session_id,
        session_generation: generation,
        local_device: recipient.profile().device_id.clone(),
        peer_device: sender.profile().device_id.clone(),
        peer_generation: sender.profile().device_generation.clone(),
        contact_id: sender.profile().owner_id.clone(),
        conversation_id: conversation.into(),
        own_sync,
        revision: 0,
        provider_id: TEST_SUITE.into(),
        state,
        routes: vec![route(sender.profile(), sender_queue)],
    };
    sender.install_session(&forward)?;
    recipient.install_session(&reverse)?;
    Ok(())
}
