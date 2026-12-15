"""
End-to-end tests for the chat server and protocol.

Tests cover:
1. HTTP registration and input validation.
2. WebSocket authentication (handshake, invalid credentials, missing headers).
3. Initial presence and profile synchronization.
4. First message initiation (live pending list updates and manual history pull).
5. The CRITICAL EDGE CASE:
   - User 1 messages User 2 (offline)
   - User 1 goes offline
   - User 2 messages User 1 (offline)
   - User 2 goes offline
   - Both User 1 and User 2 come online
   - History and presence sync cleanly in both directions.
6. Multi-session (multi-device) support for the same account.
7. WebSocket keepalive (Ping / Pong heartbeat).
8. Non-destructive blocking and unblocking.
9. Account deletion over WebSocket.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import json
import os
import subprocess
import time
import uuid
from pathlib import Path

import pytest
import requests
import websockets
import websockets.exceptions

from conftest import BASE, WS_URL

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SERVER_DIR = PROJECT_ROOT / "server"


# --------------------------------------------------------------------------- #
# Helpers                                                                     #
# --------------------------------------------------------------------------- #

def unique_user() -> str:
    return "user_" + uuid.uuid4().hex[:10]


def register(username: str, password: str = "password123") -> requests.Response:
    return requests.post(
        f"{BASE}/register",
        json={"username": username, "password": password},
        headers={"Connection": "close"},
        timeout=10,
    )


def open_ws(username: str, password: str = "password123", *, p2p_version: str | None = None,
            file_stream: bool = False):
    headers = {"Authorization": f"{username}:{password}"}
    if file_stream:
        headers["X-Tochat-File-Stream"] = "1"
    if p2p_version is not None:
        headers["X-Tochat-P2P-Version"] = p2p_version
    # Support both websockets 13.x (extra_headers) and 14+ (additional_headers)
    sig = inspect.signature(websockets.connect)
    if "extra_headers" in sig.parameters:
        return websockets.connect(WS_URL, extra_headers=headers)
    return websockets.connect(WS_URL, additional_headers=headers)


async def recv_type(ws, msg_type: str, timeout: float = 5.0) -> dict:
    deadline = time.time() + timeout
    seen = []
    while True:
        remaining = deadline - time.time()
        if remaining <= 0:
            raise asyncio.TimeoutError(f"did not see {msg_type!r}. Seen: {seen}")
        raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
        if isinstance(raw, bytes):
            continue
        msg = json.loads(raw)
        seen.append(msg.get("type"))
        if msg.get("type") == msg_type:
            return msg


async def expect_silence(ws, timeout: float = 0.5) -> None:
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(ws.recv(), timeout=timeout)


async def drain_handshake(ws) -> dict:
    """Consume initial connection messages and return auth_ok payload."""
    auth = await recv_type(ws, "auth_ok")
    await recv_type(ws, "status_update")
    await recv_type(ws, "peers")
    await recv_type(ws, "pending_chats")
    await recv_type(ws, "blocked")
    return auth


# --------------------------------------------------------------------------- #
# Tests                                                                       #
# --------------------------------------------------------------------------- #

def test_register_flow():
    u = unique_user()
    r1 = register(u, "secret")
    assert r1.status_code == 200
    assert r1.json() == {"status": "ok"}

    # Duplicate
    r2 = register(u, "secret")
    assert r2.status_code == 409

    # Empty
    r3 = register("", "")
    assert r3.status_code == 400

    # A ':' in the username could never authenticate (header is user:pass)
    assert register("bad:name", "secret").status_code == 400
    assert register("x" * 65, "secret").status_code == 400
    # ':' in the password is fine
    assert register(unique_user(), "pa:ss").status_code == 200


@pytest.mark.asyncio
async def test_ws_auth():
    u = unique_user()
    register(u, "correct")

    # Missing auth / wrong password / unknown user -> HTTP 401 on the upgrade
    rejected = tuple(getattr(websockets.exceptions, n) for n in ("InvalidStatus", "InvalidStatusCode") if hasattr(websockets.exceptions, n))
    for connect in (
        lambda: websockets.connect(WS_URL),
        lambda: open_ws(u, "wrong"),
        lambda: open_ws(unique_user(), "correct"),
    ):
        with pytest.raises(rejected) as ei:
            async with connect():
                pass
        e = ei.value
        status = getattr(e, "status_code", None) or e.response.status_code
        assert status == 401

    # Success
    async with open_ws(u, "correct") as ws:
        auth = await drain_handshake(ws)
        assert auth["username"] == u
        assert isinstance(auth["user_id"], int)
        assert "p2p_version" not in auth


@pytest.mark.asyncio
@pytest.mark.parametrize("offered_version", ["1", "2", "invalid"])
async def test_ws_p2p_version(offered_version):
    username = unique_user()
    assert register(username).status_code == 200

    async with open_ws(username, p2p_version=offered_version) as ws:
        auth = await drain_handshake(ws)
        if offered_version == "1":
            assert auth["p2p_version"] == 1
        else:
            assert "p2p_version" not in auth


@pytest.mark.asyncio
async def test_p2p_signals_follow_chat_permissions_and_target_the_offering_session():
    alice, bob = unique_user(), unique_user()
    assert register(alice).status_code == 200
    assert register(bob).status_code == 200

    async with (
        open_ws(alice, p2p_version="1") as alice_ws,
        open_ws(alice, p2p_version="1") as alice_second_ws,
        open_ws(bob, p2p_version="1") as bob_ws,
        open_ws(bob) as bob_legacy_ws,
    ):
        alice_id = (await drain_handshake(alice_ws))["user_id"]
        bob_id = (await drain_handshake(bob_ws))["user_id"]
        await drain_handshake(alice_second_ws)
        await drain_handshake(bob_legacy_ws)

        message = {"type": "send", "id": "m1", "ts": 1, "kind": "text", "payload": "hi"}
        offer = {
            "type": "p2p_signal",
            "to": bob_id,
            "from": bob_id,
            "signal": {"attempt_id": uuid.uuid4().hex, "candidates": ["192.168.1.10:5000"]},
        }
        await alice_ws.send(json.dumps({**message, "to": bob_id}))
        await alice_ws.send(json.dumps(offer))
        await alice_ws.send(json.dumps({"type": "list_pending"}))
        await recv_type(alice_ws, "pending_chats")
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(bob_ws, "p2p_signal", timeout=0.25)

        await bob_ws.send(json.dumps({**message, "id": "m2", "to": alice_id}))
        await recv_type(alice_ws, "message")
        await alice_ws.send(json.dumps({
            **offer,
            "signal": {**offer["signal"], "candidates": ["0.0.0.0:5000"]},
        }))
        await alice_ws.send(json.dumps({
            **offer,
            "signal": {**offer["signal"], "attempt_id": uuid.uuid4().hex},
            "padding": "x" * 1024,
        }))
        await alice_ws.send(json.dumps(offer))
        relayed = await recv_type(bob_ws, "p2p_signal")
        assert relayed["from"] == alice_id
        assert relayed["signal"] == offer["signal"]
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(bob_legacy_ws, "p2p_signal", timeout=0.25)

        answer = {
            "type": "p2p_signal",
            "to": alice_id,
            "signal": {
                "attempt_id": offer["signal"]["attempt_id"],
                "candidates": ["192.168.1.11:5001"],
                "reply_to": relayed["from_session"],
            },
        }
        await bob_ws.send(json.dumps(answer))
        relayed_answer = await recv_type(alice_ws, "p2p_signal")
        assert relayed_answer["from"] == bob_id
        assert relayed_answer["signal"] == answer["signal"]
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(alice_second_ws, "p2p_signal", timeout=0.25)

        secure_offer = {
            **offer,
            "signal": {**offer["signal"], "attempt_id": uuid.uuid4().hex, "secure": True},
        }
        await alice_ws.send(json.dumps(secure_offer))
        assert (await recv_type(bob_ws, "p2p_signal"))["signal"] == secure_offer["signal"]

        await bob_legacy_ws.send(json.dumps(answer))
        await bob_legacy_ws.send(json.dumps({"type": "list_pending"}))
        await recv_type(bob_legacy_ws, "pending_chats")
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(alice_ws, "p2p_signal", timeout=0.25)

        await bob_ws.send(json.dumps({"type": "block_user", "user_id": alice_id}))
        assert {"id": alice_id, "username": alice} in (await recv_type(bob_ws, "blocked"))["users"]
        await alice_ws.send(json.dumps(offer))
        await bob_ws.send(json.dumps(answer))
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(bob_ws, "p2p_signal", timeout=0.25)
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(alice_ws, "p2p_signal", timeout=0.25)


@pytest.mark.asyncio
async def test_first_message_is_pending_until_manually_pulled():
    u1, u2 = unique_user(), unique_user()
    register(u1, "pw")
    register(u2, "pw")

    async with open_ws(u1, "pw") as w1:
        auth1 = await drain_handshake(w1)
        id1 = auth1["user_id"]

        async with open_ws(u2, "pw") as w2, open_ws(u2, "pw") as w2_second:
            auth2 = await drain_handshake(w2)
            id2 = auth2["user_id"]
            await drain_handshake(w2_second)

            first = {
                "type": "send",
                "to": id2,
                "id": "msg_001",
                "ts": 1000,
                "kind": "text",
                "payload": "Hello from u1"
            }
            await w1.send(json.dumps(first))

            # Both recipient devices are notified before either polls.
            expected = [{"id": id1, "username": u1}]
            assert (await recv_type(w2, "pending_chats"))["users"] == expected
            assert (await recv_type(w2_second, "pending_chats"))["users"] == expected

            # A repeat send neither delivers text nor creates another request.
            await w1.send(json.dumps({**first, "id": "msg_still_pending"}))
            with pytest.raises(asyncio.TimeoutError):
                await recv_type(w2, "message", timeout=0.4)
            with pytest.raises(asyncio.TimeoutError):
                await recv_type(w2_second, "pending_chats", timeout=0.4)

            # Explicit list requests still return the same snapshot.
            await w2.send(json.dumps({"type": "list_pending"}))
            pending = await recv_type(w2, "pending_chats")
            assert pending["users"] == expected

            # User 2 manually pulls history from User 1
            await w2.send(json.dumps({
                "type": "pull_history",
                "from": id1,
                "since": 0
            }))

            # User 1 receives pull_history_request
            req = await recv_type(w1, "pull_history_request")
            assert req["from"] == id2

            # User 1 answers with the message from its store
            await w1.send(json.dumps({
                "type": "history_response",
                "to": id2,
                "messages": [
                    {
                        "id": "msg_001",
                        "from": id1,
                        "to": id2,
                        "ts": 1000,
                        "edit_ts": 1000,
                        "kind": "text",
                        "payload": "Hello from u1"
                    }
                ]
            }))

            # User 2 receives history_response
            resp = await recv_type(w2, "history_response")
            assert resp["from"] == id1
            assert len(resp["messages"]) == 1
            assert resp["messages"][0]["payload"] == "Hello from u1"
            assert (await recv_type(w2_second, "pending_chats"))["users"] == []

            # Direct connection is now established
            await w1.send(json.dumps({
                "type": "send",
                "to": id2,
                "id": "msg_002",
                "ts": 2000,
                "kind": "text",
                "payload": "Direct hello"
            }))
            direct_msg = await recv_type(w2, "message")
            assert direct_msg["from"] == id1
            assert direct_msg["payload"] == "Direct hello"


@pytest.mark.asyncio
async def test_very_edge_case_offline_bidirectional_sync():
    """
    REMEMBER VERY EDGE CASE IN MIND:
    user 1 online msg -> user 2 offline,
    then user 1 offline,
    then user 2 online msg -> user 1 offline,
    then both go online.
    message should sync properly!!! (and online/offline status immediately, too).
    """
    u1, u2 = unique_user(), unique_user()
    register(u1, "pw")
    register(u2, "pw")

    # Step 0: Establish relationship initially
    async with open_ws(u1, "pw") as w1:
        id1 = (await drain_handshake(w1))["user_id"]
        async with open_ws(u2, "pw") as w2:
            id2 = (await drain_handshake(w2))["user_id"]
            await w1.send(json.dumps({
                "type": "send", "to": id2, "id": "m0", "ts": 100, "kind": "text", "payload": "init"
            }))
            await asyncio.sleep(0.05)
            await w2.send(json.dumps({"type": "pull_history", "from": id1, "since": 0}))
            await recv_type(w1, "pull_history_request")
            await w1.send(json.dumps({
                "type": "history_response", "to": id2, "messages": [
                    {"id": "m0", "from": id1, "to": id2, "ts": 100, "edit_ts": 100, "kind": "text", "payload": "init"}
                ]
            }))
            await recv_type(w2, "history_response")

    # Step 1: User 1 is online, User 2 is offline. User 1 sends M1.
    async with open_ws(u1, "pw") as w1:
        await drain_handshake(w1)
        # User 1 sends M1 to User 2 (who is offline)
        await w1.send(json.dumps({
            "type": "send",
            "to": id2,
            "id": "m1_u1_to_u2",
            "ts": 1000,
            "kind": "text",
            "payload": "Message 1 from U1 while U2 was offline"
        }))
        await asyncio.sleep(0.1)

    # Step 2: User 1 goes offline (w1 context closed).

    # Step 3: User 2 comes online while User 1 is offline. User 2 sends M2.
    async with open_ws(u2, "pw") as w2:
        await drain_handshake(w2)
        # User 2 sends M2 to User 1 (who is offline)
        await w2.send(json.dumps({
            "type": "send",
            "to": id1,
            "id": "m2_u2_to_u1",
            "ts": 2000,
            "kind": "text",
            "payload": "Message 2 from U2 while U1 was offline"
        }))
        await asyncio.sleep(0.1)

    # Step 4: User 2 goes offline (w2 context closed).

    # Step 5: Both User 1 and User 2 come online!
    async with open_ws(u1, "pw") as w1:
        await drain_handshake(w1)

        async with open_ws(u2, "pw") as w2:
            await drain_handshake(w2)

            # Both must immediately receive peer_online for each other!
            onl_for_u1 = await recv_type(w1, "peer_online")
            assert onl_for_u1["user_id"] == id2
            assert onl_for_u1["status"] == "online"

            onl_for_u2 = await recv_type(w2, "peer_online")
            assert onl_for_u2["user_id"] == id1
            assert onl_for_u2["status"] == "online"

            # User 1 requests history from User 2
            await w1.send(json.dumps({"type": "pull_history", "from": id2, "since": 0}))
            # User 2 gets the pull request and responds with M2
            req_u2 = await recv_type(w2, "pull_history_request")
            assert req_u2["from"] == id1
            await w2.send(json.dumps({
                "type": "history_response",
                "to": id1,
                "messages": [
                    {
                        "id": "m2_u2_to_u1",
                        "from": id2,
                        "to": id1,
                        "ts": 2000,
                        "edit_ts": 2000,
                        "kind": "text",
                        "payload": "Message 2 from U2 while U1 was offline"
                    }
                ]
            }))
            # User 1 receives M2!
            resp_u1 = await recv_type(w1, "history_response")
            assert resp_u1["messages"][0]["id"] == "m2_u2_to_u1"

            # User 2 requests history from User 1
            await w2.send(json.dumps({"type": "pull_history", "from": id1, "since": 0}))
            # User 1 gets the pull request and responds with M1
            req_u1 = await recv_type(w1, "pull_history_request")
            assert req_u1["from"] == id2
            await w1.send(json.dumps({
                "type": "history_response",
                "to": id2,
                "messages": [
                    {
                        "id": "m1_u1_to_u2",
                        "from": id1,
                        "to": id2,
                        "ts": 1000,
                        "edit_ts": 1000,
                        "kind": "text",
                        "payload": "Message 1 from U1 while U2 was offline"
                    }
                ]
            }))
            # User 2 receives M1!
            resp_u2 = await recv_type(w2, "history_response")
            assert resp_u2["messages"][0]["id"] == "m1_u1_to_u2"


@pytest.mark.asyncio
async def test_heartbeat_ping_pong():
    u = unique_user()
    register(u, "pw")

    async with open_ws(u, "pw") as ws:
        await drain_handshake(ws)

        # Send Ping frame from client
        pong_waiter = await ws.ping(b"heartbeat_check")
        # Ensure pong arrives
        await asyncio.wait_for(pong_waiter, timeout=3.0)


@pytest.mark.asyncio
async def test_multi_session_same_user():
    u = unique_user()
    register(u, "pw")

    async with open_ws(u, "pw") as s1:
        await drain_handshake(s1)

        # Same user opens second session (e.g. desktop + laptop)
        async with open_ws(u, "pw") as s2:
            await drain_handshake(s2)

            # Note message to self sent from s1
            await s1.send(json.dumps({
                "type": "send_to_self",
                "id": "self_note_1",
                "ts": 1000,
                "edit_ts": 1000,
                "kind": "text",
                "payload": "Synced Note"
            }))

            # Session 2 must receive the note message!
            note = await recv_type(s2, "note_message")
            assert note["id"] == "self_note_1"
            assert note["payload"] == "Synced Note"


@pytest.mark.asyncio
async def test_block_unblock_behavior():
    u1, u2 = unique_user(), unique_user()
    register(u1, "pw")
    register(u2, "pw")

    async with open_ws(u1, "pw") as w1:
        id1 = (await drain_handshake(w1))["user_id"]
        async with open_ws(u2, "pw") as w2:
            id2 = (await drain_handshake(w2))["user_id"]

            # Establish chat
            await w1.send(json.dumps({"type": "send", "to": id2, "id": "m1", "ts": 1, "kind": "text", "payload": "hi"}))
            await asyncio.sleep(0.05)
            await w2.send(json.dumps({"type": "pull_history", "from": id1, "since": 0}))
            await recv_type(w1, "pull_history_request")
            await w1.send(json.dumps({
                "type": "history_response", "to": id2, "messages": [
                    {"id": "m1", "from": id1, "to": id2, "ts": 1, "edit_ts": 1, "kind": "text", "payload": "hi"}
                ]
            }))
            await recv_type(w2, "history_response")

            # User 1 blocks User 2
            await w1.send(json.dumps({"type": "block_user", "user_id": id2}))
            blocked = await recv_type(w1, "blocked")
            assert any(p["id"] == id2 for p in blocked["users"])

            # User 2 tries to send message to User 1 -> blocked
            await w2.send(json.dumps({"type": "send", "to": id1, "id": "m2", "ts": 2, "kind": "text", "payload": "blocked?"}))
            await expect_silence(w1, timeout=0.5)

            # User 1 tries to send message to User 2 -> also blocked
            await w1.send(json.dumps({"type": "send", "to": id2, "id": "m2b", "ts": 2, "kind": "text", "payload": "blocked_out?"}))
            await expect_silence(w2, timeout=0.5)

            # User 1 unblocks User 2
            await w1.send(json.dumps({"type": "unblock_user", "user_id": id2}))
            blocked_after = await recv_type(w1, "blocked")
            assert not any(p["id"] == id2 for p in blocked_after["users"])

            # User 2 can now send messages again
            await w2.send(json.dumps({"type": "send", "to": id1, "id": "m3", "ts": 3, "kind": "text", "payload": "unblocked!"}))
            msg = await recv_type(w1, "message")
            assert msg["payload"] == "unblocked!"


@pytest.mark.asyncio
async def test_delete_account_over_websocket():
    name = unique_user()
    register(name, "pw")

    async with open_ws(name, "pw") as ws:
        await drain_handshake(ws)
        await ws.send(json.dumps({"type": "delete_account", "password": "pw"}))
        close = await recv_type(ws, "close")
        assert close["reason"] == "account_deleted"

    # Re-registering with the same name now works because old account is deleted
    assert register(name, "new_pw").status_code == 200



@pytest.mark.asyncio
async def test_presence_online_offline_lifecycle():
    u1, u2 = unique_user(), unique_user()
    register(u1, 'pw')
    register(u2, 'pw')

    # Step 1: u1 and u2 connect and establish chat relationship
    async with open_ws(u1, 'pw') as w1:
        id1 = (await drain_handshake(w1))['user_id']
        async with open_ws(u2, 'pw') as w2:
            id2 = (await drain_handshake(w2))['user_id']

            await w1.send(json.dumps({'type': 'send', 'to': id2, 'id': 'm1', 'ts': 1, 'kind': 'text', 'payload': 'hi'}))
            await asyncio.sleep(0.05)
            await w2.send(json.dumps({'type': 'pull_history', 'from': id1, 'since': 0}))
            await recv_type(w1, 'pull_history_request')
            await w1.send(json.dumps({
                'type': 'history_response', 'to': id2, 'messages': [
                    {'id': 'm1', 'from': id1, 'to': id2, 'ts': 1, 'edit_ts': 1, 'kind': 'text', 'payload': 'hi'}
                ]
            }))
            await recv_type(w2, 'history_response')

    # Step 2: Now u2 stays connected. u1 connects with session 1 and session 2 (multi-device)
    async with open_ws(u2, 'pw') as w2:
        await drain_handshake(w2)

        # u1 connects device A
        async with open_ws(u1, 'pw') as w1_a:
            await drain_handshake(w1_a)
            # w2 sees u1 online
            online_evt = await recv_type(w2, 'peer_online')
            assert online_evt['user_id'] == id1

            # u1 connects device B (e.g. Android phone)
            async with open_ws(u1, 'pw') as w1_b:
                await drain_handshake(w1_b)

        # Now both devices of u1 are disconnected!
        # w2 MUST receive peer_offline for u1!
        offline_evt = await recv_type(w2, 'peer_offline')
        assert offline_evt['user_id'] == id1

        # u1 reconnects -> w2 MUST receive peer_online again!
        async with open_ws(u1, 'pw') as w1_reconnect:
            await drain_handshake(w1_reconnect)
            re_online_evt = await recv_type(w2, 'peer_online')
            assert re_online_evt['user_id'] == id1


async def establish(w1, w2, id1, id2):
    """u1 (initiator) -> u2 pulls -> u1 answers: chat becomes established."""
    await w1.send(json.dumps({"type": "send", "to": id2, "id": "e0", "ts": 1, "kind": "text", "payload": "hi"}))
    for _ in range(50):  # wait until the server has recorded the pending chat
        await w2.send(json.dumps({"type": "list_pending"}))
        pending = await recv_type(w2, "pending_chats")
        if any(p["id"] == id1 for p in pending["users"]):
            break
        await asyncio.sleep(0.05)
    await w2.send(json.dumps({"type": "pull_history", "from": id1, "since": 0}))
    await recv_type(w1, "pull_history_request")
    await w1.send(json.dumps({"type": "history_response", "to": id2, "messages": [
        {"id": "e0", "from": id1, "to": id2, "ts": 1, "edit_ts": 1, "kind": "text", "payload": "hi"}]}))
    await recv_type(w2, "history_response")


@pytest.mark.asyncio
async def test_stream_relay_delivers_over_sixteen_mib_in_bounded_blocks():
    alice, bob = unique_user(), unique_user()
    assert register(alice).status_code == 200
    assert register(bob).status_code == 200
    async with (
        open_ws(alice, file_stream=True) as a,
        open_ws(bob) as legacy,
        open_ws(bob, file_stream=True) as b,
    ):
        alice_auth = await drain_handshake(a)
        bob_auth = await drain_handshake(b)
        legacy_auth = await drain_handshake(legacy)
        assert alice_auth["file_stream"] is True
        assert bob_auth["file_stream"] is True
        assert legacy_auth["file_stream"] is False
        alice_id, bob_id = alice_auth["user_id"], bob_auth["user_id"]

        async def send(ws, to, packet, session=None):
            await ws.send(json.dumps(dict(type="file_stream", to=to, reply_to=session, packet=packet)))

        await send(a, bob_id, "before establishment")
        with pytest.raises(asyncio.TimeoutError):
            await recv_type(b, "file_stream", timeout=0.25)

        await establish(a, b, alice_id, bob_id)
        await send(a, bob_id, "start")
        offer = await recv_type(b, "file_stream")
        assert offer["from"] == alice_id and offer["packet"] == "start"
        await send(b, alice_id, "ready", offer["from_session"])
        response = await recv_type(a, "file_stream")
        assert response["from"] == bob_id and response["packet"] == "ready"

        block = bytes(range(256)) * 256
        sent = hashlib.sha256()
        received = hashlib.sha256()
        total = 16 * 1024 * 1024 + 29
        count = 0
        for offset in range(0, total, len(block)):
            data = block[:min(len(block), total - offset)]
            await send(a, bob_id, base64.b64encode(data).decode(), response["from_session"])
            wire = await recv_type(b, "file_stream")
            assert wire["from_session"] == offer["from_session"]
            decoded = base64.b64decode(wire["packet"], validate=True)
            sent.update(data)
            received.update(decoded)
            count += len(decoded)
        assert count == total and sent.hexdigest() == received.hexdigest()

        with pytest.raises(asyncio.TimeoutError):
            await recv_type(legacy, "file_stream", timeout=0.25)


@pytest.mark.asyncio
async def test_unsolicited_history_response_is_dropped():
    """A history_response must answer a pull; nobody can push messages or
    force-establish a chat without the other side asking for it."""
    u1, u2, u3 = unique_user(), unique_user(), unique_user()
    for u in (u1, u2, u3):
        register(u, "pw")

    async with open_ws(u1, "pw") as w1, open_ws(u2, "pw") as w2, open_ws(u3, "pw") as w3:
        id1 = (await drain_handshake(w1))["user_id"]
        id2 = (await drain_handshake(w2))["user_id"]
        id3 = (await drain_handshake(w3))["user_id"]
        spam = {"type": "history_response", "messages": [
            {"id": "x", "from": 0, "to": 0, "ts": 1, "edit_ts": 1, "kind": "text", "payload": "spam"}]}

        # No relationship at all
        await w1.send(json.dumps({**spam, "to": id3}))
        await expect_silence(w3, timeout=0.5)

        # Pending chat: initiator answers without having been asked
        await w1.send(json.dumps({"type": "send", "to": id2, "id": "m", "ts": 1, "kind": "text", "payload": "hi"}))
        assert (await recv_type(w2, "pending_chats"))["users"] == [{"id": id1, "username": u1}]
        await w1.send(json.dumps({**spam, "to": id2}))
        await expect_silence(w2, timeout=0.5)
        # ...and it must not have established the chat: u2 still has it pending
        await w2.send(json.dumps({"type": "list_pending"}))
        pending = await recv_type(w2, "pending_chats")
        assert any(p["id"] == id1 for p in pending["users"])

        # A real pull still works afterwards, and is answered exactly once
        await w2.send(json.dumps({"type": "pull_history", "from": id1, "since": 0}))
        await recv_type(w1, "pull_history_request")
        await w1.send(json.dumps({**spam, "to": id2}))
        await recv_type(w2, "history_response")
        await w1.send(json.dumps({**spam, "to": id2}))
        await expect_silence(w2, timeout=0.5)


@pytest.mark.asyncio
async def test_delete_account_notifies_peers():
    u1, u2 = unique_user(), unique_user()
    register(u1, "pw")
    register(u2, "pw")
    async with open_ws(u1, "pw") as w1, open_ws(u2, "pw") as w2:
        id1 = (await drain_handshake(w1))["user_id"]
        id2 = (await drain_handshake(w2))["user_id"]
        await establish(w1, w2, id1, id2)

        await w1.send(json.dumps({"type": "delete_account", "password": "pw"}))
        left = await recv_type(w2, "chat_left")
        assert left["peer"] == id1

    # The deleted account can no longer log in
    with pytest.raises(Exception):
        async with open_ws(u1, "pw"):
            pass


@pytest.mark.asyncio
async def test_delete_account_wrong_password_keeps_account():
    u = unique_user()
    register(u, "pw")
    async with open_ws(u, "pw") as ws:
        await drain_handshake(ws)
        await ws.send(json.dumps({"type": "delete_account", "password": "nope"}))
        err = await recv_type(ws, "error")
        assert "password" in err["msg"]
    async with open_ws(u, "pw") as ws:
        await drain_handshake(ws)


@pytest.mark.asyncio
async def test_leave_chat_notifies_both_sides_and_stops_delivery():
    u1, u2 = unique_user(), unique_user()
    register(u1, "pw")
    register(u2, "pw")
    async with open_ws(u1, "pw") as w1, open_ws(u2, "pw") as w2:
        id1 = (await drain_handshake(w1))["user_id"]
        id2 = (await drain_handshake(w2))["user_id"]
        await establish(w1, w2, id1, id2)

        await w1.send(json.dumps({"type": "leave_chat", "peer": id2}))
        assert (await recv_type(w1, "chat_left"))["peer"] == id2
        assert (await recv_type(w2, "chat_left"))["peer"] == id1

        # Chat is gone: a new message starts a fresh pending chat, no direct delivery
        await w1.send(json.dumps({"type": "send", "to": id2, "id": "after", "ts": 5, "kind": "text", "payload": "x"}))
        assert (await recv_type(w2, "pending_chats"))["users"] == [{"id": id1, "username": u1}]
        await expect_silence(w2, timeout=0.5)


@pytest.mark.asyncio
async def test_status_is_broadcast_and_restored_on_reconnect():
    u1, u2 = unique_user(), unique_user()
    register(u1, "pw")
    register(u2, "pw")
    async with open_ws(u1, "pw") as w1, open_ws(u2, "pw") as w2:
        id1 = (await drain_handshake(w1))["user_id"]
        id2 = (await drain_handshake(w2))["user_id"]
        await establish(w1, w2, id1, id2)

        await w1.send(json.dumps({"type": "set_status", "status": "busy"}))
        upd = await recv_type(w2, "status_update")
        assert upd["user_id"] == id1 and upd["status"] == "busy"

    async with open_ws(u2, "pw") as w2:
        await drain_handshake(w2)
        async with open_ws(u1, "pw") as w1:
            await drain_handshake(w1)
            ev = await recv_type(w2, "peer_online")
            assert ev["user_id"] == id1 and ev["status"] == "busy"


@pytest.mark.asyncio
async def test_malformed_and_self_targeted_messages_do_not_kill_session():
    u = unique_user()
    register(u, "pw")
    async with open_ws(u, "pw") as ws:
        uid = (await drain_handshake(ws))["user_id"]
        await ws.send("this is not json")
        await ws.send(json.dumps({"type": "no_such_type"}))
        await ws.send(json.dumps({"type": "send", "to": uid, "id": "s", "ts": 1, "kind": "text", "payload": "me"}))
        assert "yourself" in (await recv_type(ws, "error"))["msg"]
        await ws.send(json.dumps({"type": "send", "to": 999999999, "id": "s", "ts": 1, "kind": "text", "payload": "x"}))
        assert "does not exist" in (await recv_type(ws, "error"))["msg"]
        await ws.send(json.dumps({"type": "list_blocked"}))
        await recv_type(ws, "blocked")
