#!/usr/bin/env python3
"""Validate Spora documentation fixtures; this is not a service implementation.

Dependencies: jsonschema, cryptography.
Run from any directory: python3 /path/to/Spora/tools/validate_contracts.py
"""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import re
import struct

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from jsonschema import Draft202012Validator, RefResolver


ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "docs" / "contracts" / "v0.1"
DOMAIN = b"SPORA-MESH-LINK-V1\x00"


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def read_json(path: Path):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, f"Duplicate JSON key: {key}")
            result[key] = value
        return result

    return json.loads(path.read_text(), object_pairs_hook=unique_object)


def canonical_b64(value: str) -> bytes:
    data = base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)
    require(base64.urlsafe_b64encode(data).decode().rstrip("=") == value, "Noncanonical base64url")
    require(1 <= len(data) <= 65536, "Envelope byte length")
    return data


def check_semantics(value):
    if isinstance(value, dict):
        for key in ("seq", "next_after"):
            if key in value:
                require(0 <= int(value[key]) <= 2**64 - 1, f"{key} uint64 overflow")
        if "seq" in value:
            require(int(value["seq"]) > 0, "Receipt seq starts at 1")
        if "accepted_at_ms" in value:
            require(value["accepted_at_ms"] < value["expires_at_ms"], "Inverted receipt time")
        if "envelope_b64url" in value:
            data = canonical_b64(value["envelope_b64url"])
            expected = value.get("envelope_sha256", value.get("receipt", {}).get("envelope_sha256"))
            if expected:
                require(hashlib.sha256(data).hexdigest() == expected, "Envelope digest mismatch")
        if all(key in value for key in ("read_token_hash", "write_token_hash", "admin_token_hash")):
            require(len({value[key] for key in ("read_token_hash", "write_token_hash", "admin_token_hash")}) == 3, "Queue credentials must differ")
        if "items" in value and "next_after" in value:
            seqs = [int(item["receipt"]["seq"]) for item in value["items"]]
            require(seqs == sorted(set(seqs)), "Page sequence order/duplicates")
            require(not seqs or int(value["next_after"]) >= seqs[-1], "Cursor precedes returned item")
            for item in value["items"]:
                receipt = item["receipt"]
                require(receipt["queue_id"] == value["queue_id"] and receipt["generation"] == value["generation"], "Page scope mismatch")
        for child in value.values():
            check_semantics(child)
    elif isinstance(value, list):
        for child in value:
            check_semantics(child)


def decode_frame(record):
    raw = bytes.fromhex(record["frame_hex"])
    require(60 <= len(raw) <= 165, "FRAME_INVALID")
    header = raw[:44]
    magic, version, kind, link, counter, transfer, index, count, total = struct.unpack(">2sBB8sQ16sHHI", header)
    require(magic == b"SP" and version == 1 and kind in (1, 2, 3, 4) and counter > 0, "FRAME_INVALID")
    nonce = bytes(4) + struct.pack(">Q", counter)
    aad = DOMAIN + header
    try:
        plaintext = ChaCha20Poly1305(bytes.fromhex(record["key_hex"])).decrypt(nonce, raw[44:], aad)
    except InvalidTag:
        raise ValueError("AUTHENTICATION_FAILED") from None
    require(46 <= total <= 4096 and count == (total + 104) // 105, "FRAME_INVALID")
    if kind == 1:
        require(0 <= index < count, "FRAME_INVALID")
        expected_size = 105 if index < count - 1 else total - 105 * (count - 1)
        require(len(plaintext) == expected_size, "FRAME_INVALID")
    else:
        require(index == 65535, "FRAME_INVALID")
        if kind == 2:
            require(len(plaintext) == (count + 7) // 8, "FRAME_INVALID")
            require(int.from_bytes(plaintext, "little") >> count == 0, "FRAME_INVALID")
        elif kind == 3:
            require(len(plaintext) == 48, "FRAME_INVALID")
            accepted, expiry = struct.unpack(">QQ", plaintext[32:])
            require(accepted < expiry <= 9007199254740991, "FRAME_INVALID")
        else:
            require(len(plaintext) == 2 and 1 <= int.from_bytes(plaintext, "big") <= 6, "FRAME_INVALID")
    decoded = {"frame_type": kind, "counter": str(counter), "link_id_hex": link.hex(), "transfer_id": transfer.hex(), "fragment_index": index, "fragment_count": count, "bundle_length": total}
    return plaintext, nonce, aad, decoded


def check_docs():
    paths = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]
    for path in paths:
        text = path.read_text()
        require(sum(line.startswith("```") for line in text.splitlines()) % 2 == 0, f"Unbalanced fences: {path}")
        require(all(line == line.rstrip() for line in text.splitlines()), f"Trailing whitespace: {path}")
        for link in re.findall(r"\]\(([^)]+)\)", text):
            if "://" in link or link.startswith("#"):
                continue
            target = path.parent / link.split("#", 1)[0]
            require(target.exists(), f"Missing local link: {path}: {link}")
        for acceptance_id in re.findall(r"\bAC-(\d{2})\b", text):
            require(1 <= int(acceptance_id) <= 19, f"Unknown AC-{acceptance_id}")
    return len(paths)


def check_refs(document):
    def walk(node):
        if isinstance(node, dict):
            if "$ref" in node:
                target = node["$ref"]
                require(target.startswith("#/"), "Only local OpenAPI refs expected")
                current = document
                for part in target[2:].split("/"):
                    current = current[part.replace("~1", "/").replace("~0", "~")]
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)
    walk(document)


def main():
    docs_count = check_docs()
    api = read_json(CONTRACTS / "openapi.json")
    fixtures = read_json(CONTRACTS / "fixtures.json")
    require(api["openapi"] == "3.1.0" and api["info"]["version"] == fixtures["contract_version"] == "0.1.1", "Version mismatch")
    check_refs(api)
    for schema in api["components"]["schemas"].values():
        Draft202012Validator.check_schema(schema)
    operation_ids = []
    for path, item in api["paths"].items():
        expected = set(re.findall(r"\{([^}]+)\}", path))
        for method, operation in item.items():
            if method not in ("get", "post", "put", "delete", "patch"):
                continue
            operation_ids.append(operation["operationId"])
            parameters = item.get("parameters", []) + operation.get("parameters", [])
            found = {p["name"] for p in parameters if p["in"] == "path" and p["required"]}
            require(found == expected, f"Path parameters mismatch: {path}")
    require(len(operation_ids) == len(set(operation_ids)), "Duplicate operationId")
    resolver = RefResolver.from_schema(api)
    for example in fixtures["http_examples"]:
        validator = Draft202012Validator({"$ref": "#/components/schemas/" + example["schema"]}, resolver=resolver)
        errors = list(validator.iter_errors(example["value"]))
        require((not errors) == example["valid"], f"Schema expectation mismatch: {example['name']}: {errors[:1]}")
        if example["valid"]:
            try:
                check_semantics(example["value"])
                valid = True
            except (ValueError, KeyError):
                valid = False
            require(valid == example["semantic_valid"], f"Semantic expectation mismatch: {example['name']}")
    radio = fixtures["radio"]
    require(bytes.fromhex(radio["domain_hex"]) == DOMAIN, "Radio domain mismatch")
    bundle = radio["bundle"]
    raw = bytes.fromhex(bundle["hex"])
    version, route, delivery, expiry, length = struct.unpack(">B16s16sQI", raw[:45])
    require(version == 1 and len(raw) == 45 + length, "Bundle size/version")
    require(route.hex() == bundle["route_handle"] and delivery.hex() == bundle["delivery_id"] and expiry == bundle["expires_at_ms"], "Bundle metadata mismatch")
    require(raw[45:].hex() == bundle["envelope_hex"] and hashlib.sha256(raw).hexdigest() == bundle["sha256"], "Bundle digest/payload mismatch")
    for record in radio["valid_frames"] + [radio["boundary"]["first_frame"], radio["boundary"]["last_frame"]]:
        plaintext, nonce, aad, decoded = decode_frame(record)
        require(plaintext.hex() == record["plaintext_hex"] and nonce.hex() == record["nonce_hex"] and aad.hex() == record["aad_hex"] and decoded == record["expected"], f"Golden frame mismatch: {record['name']}")
    stored = next(r for r in radio["valid_frames"] if r["name"] == "stored_single")
    stored_body = bytes.fromhex(stored["plaintext_hex"])
    require(stored_body[:32].hex() == bundle["sha256"] and int.from_bytes(stored_body[40:48], "big") == expiry, "STORED binding mismatch")
    for record in radio["invalid_frames"]:
        try:
            decode_frame(record)
        except ValueError as error:
            require(str(error) == record["expected_error"], f"Wrong frame error: {record['name']}: {error}")
        else:
            raise ValueError(f"Invalid frame accepted: {record['name']}")
    boundary = radio["boundary"]
    big_envelope = bytes(i % 256 for i in range(4051))
    big_bundle = struct.pack(">B16s16sQI", 1, route, delivery, expiry, len(big_envelope)) + big_envelope
    require(len(big_bundle) == boundary["bundle_length"] == 4096 and boundary["fragment_count"] == 40 and boundary["last_fragment_plaintext_bytes"] == 1, "Boundary sizes")
    require(hashlib.sha256(big_bundle).hexdigest() == boundary["bundle_sha256"], "Boundary digest")
    print(f"PASS: {docs_count} Markdown files; {len(api['components']['schemas'])} schemas; {len(operation_ids)} HTTP operations; {len(fixtures['http_examples'])} schema/semantic examples; 6 positive and {len(radio['invalid_frames'])} negative radio frames.")
    print("Scope: documentation consistency and byte vectors only; no running services, RF, DPI, or E2EE security audit.")


if __name__ == "__main__":
    main()
