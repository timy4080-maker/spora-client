//! TEST ONLY: plaintext CBOR plus HMAC tags. This is NOT encryption, a ratchet,
//! Signal compatibility, forward secrecy or an at-rest security boundary.
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use spora_core::*;
use std::collections::BTreeMap;

#[derive(Clone, Serialize, Deserialize)]
struct State {
    key: String,
    sent: u64,
    received: BTreeMap<u64, String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cipher {
    suite: String,
    counter: u64,
    body: String,
    tag: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    suite: String,
    session_id: String,
    from: String,
    to: String,
    queue: String,
    generation: String,
    salt: String,
    payload: String,
    tag: String,
}

pub struct SyntheticProvider;
pub fn initial_state(shared_key: &str) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&State {
        key: shared_key.into(),
        sent: 0,
        received: BTreeMap::new(),
    })?)
}
fn state(session: &Session) -> Result<State> {
    if session.provider_id != TEST_SUITE {
        return Err(Error::UnsupportedSuite);
    }
    serde_json::from_slice(&session.state).map_err(|_| Error::Internal)
}
fn mac(key: &str, domain: &str, bytes: &[u8]) -> Result<String> {
    let key = from_b64(key)?;
    let mut h = Hmac::<Sha256>::new_from_slice(&key).map_err(|_| Error::Internal)?;
    h.update(domain.as_bytes());
    h.update(bytes);
    Ok(hex::encode(h.finalize().into_bytes()))
}
fn verify(key: &str, domain: &str, bytes: &[u8], tag: &str) -> Result<()> {
    let key = from_b64(key)?;
    let tag = hex::decode(tag).map_err(|_| Error::InvalidCiphertext)?;
    let mut h = Hmac::<Sha256>::new_from_slice(&key).map_err(|_| Error::Internal)?;
    h.update(domain.as_bytes());
    h.update(bytes);
    h.verify_slice(&tag).map_err(|_| Error::InvalidCiphertext)
}
fn envelope_body(e: &Envelope) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&(
        &e.suite,
        &e.session_id,
        &e.from,
        &e.to,
        &e.queue,
        &e.generation,
        &e.salt,
        &e.payload,
    ))?)
}

impl CryptoProvider for SyntheticProvider {
    fn id(&self) -> &'static str {
        TEST_SUITE
    }
    fn prepare_encrypt(&self, session: &Session, operation: &[u8]) -> Result<PreparedCrypto> {
        let mut s = state(session)?;
        s.sent = s.sent.checked_add(1).ok_or(Error::Internal)?;
        let body = to_b64(operation);
        let signed = serde_json::to_vec(&(s.sent, &body))?;
        let c = Cipher {
            suite: TEST_SUITE.into(),
            counter: s.sent,
            body,
            tag: mac(&s.key, "synthetic-cipher-v1", &signed)?,
        };
        Ok(PreparedCrypto {
            bytes: serde_json::to_vec(&c)?,
            state: serde_json::to_vec(&s)?,
        })
    }
    fn wrap(&self, session: &Session, route: &Route, ciphertext: &[u8]) -> Result<Vec<u8>> {
        if route.destination_device != session.peer_device
            || route.device_generation != session.peer_generation
        {
            return Err(Error::Binding);
        }
        let s = state(session)?;
        let mut e = Envelope {
            suite: TEST_SUITE.into(),
            session_id: session.session_id.clone(),
            from: session.local_device.clone(),
            to: session.peer_device.clone(),
            queue: route.queue_id.clone(),
            generation: route.generation.clone(),
            salt: new_id(),
            payload: to_b64(ciphertext),
            tag: String::new(),
        };
        e.tag = mac(&s.key, "synthetic-route-v1", &envelope_body(&e)?)?;
        Ok(serde_json::to_vec(&e)?)
    }
    fn session_hint(&self, envelope: &[u8]) -> Result<String> {
        let e: Envelope = serde_json::from_slice(envelope).map_err(|_| Error::InvalidCiphertext)?;
        if e.suite != TEST_SUITE {
            return Err(Error::UnsupportedSuite);
        }
        Ok(e.session_id)
    }
    fn unwrap(&self, session: &Session, source: &Source, envelope: &[u8]) -> Result<Vec<u8>> {
        let s = state(session)?;
        let e: Envelope = serde_json::from_slice(envelope).map_err(|_| Error::InvalidCiphertext)?;
        if e.suite != TEST_SUITE {
            return Err(Error::UnsupportedSuite);
        }
        if e.session_id != session.session_id
            || e.from != session.peer_device
            || e.to != session.local_device
            || e.queue != source.queue_id
            || e.generation != source.generation
        {
            return Err(Error::InvalidCiphertext);
        }
        verify(&s.key, "synthetic-route-v1", &envelope_body(&e)?, &e.tag)?;
        from_b64(&e.payload).map_err(|_| Error::InvalidCiphertext)
    }
    fn prepare_decrypt(&self, session: &Session, ciphertext: &[u8]) -> Result<PreparedCrypto> {
        let mut s = state(session)?;
        let c: Cipher = serde_json::from_slice(ciphertext).map_err(|_| Error::InvalidCiphertext)?;
        if c.suite != TEST_SUITE {
            return Err(Error::UnsupportedSuite);
        }
        verify(
            &s.key,
            "synthetic-cipher-v1",
            &serde_json::to_vec(&(c.counter, &c.body))?,
            &c.tag,
        )?;
        if c.counter == 0
            || s.received.contains_key(&c.counter)
            || s.received
                .first_key_value()
                .is_some_and(|(first, _)| s.received.len() >= 256 && c.counter < *first)
        {
            return Err(Error::InvalidCiphertext);
        }
        s.received.insert(c.counter, digest(ciphertext));
        while s.received.len() > 256 {
            s.received.pop_first();
        }
        let bytes = from_b64(&c.body).map_err(|_| Error::InvalidCiphertext)?;
        Ok(PreparedCrypto {
            bytes,
            state: serde_json::to_vec(&s)?,
        })
    }
}
