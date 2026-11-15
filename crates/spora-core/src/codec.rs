use crate::{Content, Error, Operation, Result, valid_id};
use minicbor::{Decoder, Encoder};

fn id_bytes(id: &str) -> Result<Vec<u8>> {
    if !valid_id(id) {
        return Err(Error::InvalidArgument("operation ID"));
    }
    hex::decode(id).map_err(|_| Error::InvalidArgument("operation ID"))
}

pub fn encode_operation(op: &Operation) -> Result<Vec<u8>> {
    if op.deliver_before_ms < 0
        || op.deliver_before_ms > 9_007_199_254_740_991
        || op.sender_seq == 0
    {
        return Err(Error::InvalidArgument("operation time/sequence"));
    }
    let mut e = Encoder::new(Vec::new());
    // Encoding to Vec cannot fail. The finite map is emitted in ascending key order.
    e.map(9)
        .unwrap()
        .u8(0)
        .unwrap()
        .u8(1)
        .unwrap()
        .u8(1)
        .unwrap()
        .u8(if matches!(op.content, Content::Text(_)) {
            1
        } else {
            2
        })
        .unwrap();
    for (key, id) in [
        (2, &op.message_id),
        (3, &op.conversation_id),
        (4, &op.sender_device),
        (5, &op.device_generation),
    ] {
        e.u8(key).unwrap().bytes(&id_bytes(id)?).unwrap();
    }
    e.u8(6)
        .unwrap()
        .u64(op.sender_seq)
        .unwrap()
        .u8(7)
        .unwrap()
        .u64(op.deliver_before_ms as u64)
        .unwrap()
        .u8(8)
        .unwrap();
    match &op.content {
        Content::Text(text) => {
            e.str(text).unwrap();
        }
        Content::Receipt {
            original_message_id,
            read,
        } => {
            e.map(2)
                .unwrap()
                .u8(0)
                .unwrap()
                .bytes(&id_bytes(original_message_id)?)
                .unwrap()
                .u8(1)
                .unwrap()
                .u8(if *read { 2 } else { 1 })
                .unwrap();
        }
    }
    Ok(e.into_writer())
}

pub fn decode_operation(bytes: &[u8]) -> Result<Operation> {
    fn parse(bytes: &[u8]) -> std::result::Result<Operation, minicbor::decode::Error> {
        let mut d = Decoder::new(bytes);
        let invalid = || minicbor::decode::Error::message("invalid ApplicationOperation");
        if d.map()? != Some(9) || d.u8()? != 0 || d.u8()? != 1 || d.u8()? != 1 {
            return Err(invalid());
        }
        let kind = d.u8()?;
        let mut ids = Vec::new();
        for key in 2..=5 {
            if d.u8()? != key {
                return Err(invalid());
            }
            let value = d.bytes()?;
            if value.len() != 16 {
                return Err(invalid());
            }
            ids.push(hex::encode(value));
        }
        if d.u8()? != 6 {
            return Err(invalid());
        }
        let sender_seq = d.u64()?;
        if d.u8()? != 7 {
            return Err(invalid());
        }
        let time = d.u64()?;
        if time > 9_007_199_254_740_991 || d.u8()? != 8 {
            return Err(invalid());
        }
        let content = match kind {
            1 => Content::Text(d.str()?.to_string()),
            2 => {
                if d.map()? != Some(2) || d.u8()? != 0 {
                    return Err(invalid());
                }
                let id = d.bytes()?;
                if id.len() != 16 {
                    return Err(invalid());
                }
                let original_message_id = hex::encode(id);
                if d.u8()? != 1 {
                    return Err(invalid());
                }
                let read = match d.u8()? {
                    1 => false,
                    2 => true,
                    _ => return Err(invalid()),
                };
                Content::Receipt {
                    original_message_id,
                    read,
                }
            }
            _ => return Err(invalid()),
        };
        if d.position() != bytes.len() {
            return Err(invalid());
        }
        Ok(Operation {
            message_id: ids[0].clone(),
            conversation_id: ids[1].clone(),
            sender_device: ids[2].clone(),
            device_generation: ids[3].clone(),
            sender_seq,
            deliver_before_ms: time as i64,
            content,
        })
    }
    let op = parse(bytes).map_err(|_| Error::InvalidArgument("invalid ApplicationOperation"))?;
    // Reject non-minimal integers, duplicate/unknown/out-of-order keys and trailing bytes.
    if encode_operation(&op)? != bytes {
        return Err(Error::InvalidArgument("noncanonical ApplicationOperation"));
    }
    Ok(op)
}
