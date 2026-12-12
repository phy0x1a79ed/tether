//! The relay, exercised through a real listener.
//!
//! The unit tests in `session` and `rate` check the rules in isolation. These
//! check the thing an attacker and an owner actually touch: a socket, a status
//! code, and whether bytes came out the far end unchanged. Several of the
//! acceptance criteria for this tool are only meaningful at this level — that a
//! slot the relay never issued is refused *before any pairing happens*, and
//! that a refusal looks the same as a path that does not exist.

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tether_relay::config::{Config, Limits};
use tether_relay::{start, Running};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

const BEARER: &str = "a-test-bearer-nothing-guards";

fn config(limits: Limits) -> Config {
    Config {
        port: 0,
        issue_token: BEARER.into(),
        assets: None,
        max_sessions: 64,
        client_ip_header: "cf-connecting-ip".into(),
        room_state: None,
        public_url: None,
        build: "test".into(),
        limits,
    }
}

async fn relay(limits: Limits) -> Running {
    start(config(limits)).await.expect("the relay should bind")
}

/// A request on the plain leg, written by hand.
///
/// `Connection: close` so the body is everything up to EOF and there is no
/// length header to parse. A test client that can get framing wrong is a test
/// client that can fail for its own reasons.
async fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: relay.invalid\r\nConnection: close\r\nContent-Length: 0\r\n"
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("not an HTTP response: {text:?}"));
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

async fn authed(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    http(
        addr,
        method,
        path,
        &[("Authorization", &format!("Bearer {BEARER}"))],
    )
    .await
}

fn json(body: &str) -> serde_json::Value {
    serde_json::from_str(body).unwrap_or_else(|_| panic!("not json: {body:?}"))
}

/// Issue a slot and return its number and the operator's seat token.
async fn issue(addr: SocketAddr) -> (u64, String) {
    let (status, body) = authed(addr, "POST", "/issue").await;
    assert_eq!(status, 200, "{body}");
    let v = json(&body);
    (
        v["slot"].as_u64().unwrap(),
        v["token"].as_str().unwrap().to_string(),
    )
}

async fn claim(addr: SocketAddr, slot: u64) -> String {
    let (status, body) = http(
        addr,
        "POST",
        &format!("/claim/{slot}"),
        &[("cf-connecting-ip", "203.0.113.9")],
    )
    .await;
    assert_eq!(status, 200, "{body}");
    json(&body)["token"].as_str().unwrap().to_string()
}

/// End a slot the way the operator's daemon does when it is finished.
async fn release(addr: SocketAddr, slot: u64, seat: &str) -> (u16, String) {
    http(
        addr,
        "POST",
        &format!("/release/{slot}/{seat}"),
        &[("cf-connecting-ip", "203.0.113.9")],
    )
    .await
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn join(addr: SocketAddr, slot: u64, token: &str) -> Result<Socket, WsError> {
    let url = format!("ws://{addr}/join/{slot}/{token}");
    connect_async(url).await.map(|(socket, _)| socket)
}

fn status_of(e: &WsError) -> u16 {
    match e {
        WsError::Http(response) => response.status().as_u16(),
        other => panic!("expected an HTTP refusal, got {other}"),
    }
}

/// Read until something that is not a keepalive arrives.
async fn next_data(socket: &mut Socket, within: Duration) -> Option<Message> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, socket.next()).await {
            Err(_) => return None,
            Ok(None) => return Some(Message::Close(None)),
            Ok(Some(Err(_))) => return Some(Message::Close(None)),
            Ok(Some(Ok(Message::Ping(_)))) | Ok(Some(Ok(Message::Pong(_)))) => continue,
            Ok(Some(Ok(message))) => return Some(message),
        }
    }
}

/// The socket ended. A read that merely timed out is not an ending, so a test
/// that expects one cannot pass by waiting.
fn closed(message: Option<Message>) -> bool {
    matches!(message, Some(Message::Close(_)))
}

// ---------------------------------------------------------------------------
// Only an authenticated operator can bring a session into existence.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn creating_a_session_without_the_bearer_looks_like_a_route_that_is_not_there() {
    let r = relay(Limits::default()).await;

    let (status, _) = http(r.addr, "POST", "/issue", &[]).await;
    assert_eq!(status, 404);

    let (status, _) = http(
        r.addr,
        "POST",
        "/issue",
        &[("Authorization", "Bearer not-the-bearer")],
    )
    .await;
    assert_eq!(
        status, 404,
        "a wrong bearer must not be distinguishable from a missing route"
    );

    assert_eq!(r.relay.sessions.live(), 0);
    r.stop();
}

#[tokio::test]
async fn an_authenticated_operator_gets_a_slot_and_a_seat_token() {
    let r = relay(Limits::default()).await;
    let (slot, token) = issue(r.addr).await;
    assert!((1..=999).contains(&slot), "slot {slot} is out of range");
    assert_eq!(token.len(), 32);
    assert_eq!(r.relay.sessions.live(), 1);
    r.stop();
}

#[tokio::test]
async fn status_answers_the_operator_and_nobody_else() {
    let r = relay(Limits::default()).await;
    issue(r.addr).await;

    let (status, _) = http(r.addr, "GET", "/status", &[]).await;
    assert_eq!(status, 404);

    let (status, body) = authed(r.addr, "GET", "/status").await;
    assert_eq!(status, 200);
    let v = json(&body);
    assert_eq!(v["sessions"], 1);
    assert_eq!(v["build"], "test");
    assert_eq!(v["assets"], false);
    r.stop();
}

// ---------------------------------------------------------------------------
// The public half can redeem a slot and nothing else.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_slot_nobody_issued_cannot_be_claimed() {
    let r = relay(Limits::default()).await;
    let (status, _) = http(r.addr, "POST", "/claim/500", &[]).await;
    assert_eq!(status, 404);
    r.stop();
}

#[tokio::test]
async fn a_socket_naming_a_slot_the_relay_never_issued_is_refused_before_any_pairing() {
    let r = relay(Limits::default()).await;
    let err = join(r.addr, 500, &"0".repeat(32)).await.unwrap_err();
    assert_eq!(status_of(&err), 404);
    r.stop();
}

#[tokio::test]
async fn a_socket_with_a_token_for_no_chair_is_refused_the_same_way() {
    let r = relay(Limits::default()).await;
    let (slot, _) = issue(r.addr).await;

    let err = join(r.addr, slot, &"f".repeat(32)).await.unwrap_err();
    assert_eq!(
        status_of(&err),
        404,
        "a live slot with a stranger's token must answer like a dead one"
    );

    // A token that is not even the right shape gets the same answer.
    let err = join(r.addr, slot, "short").await.unwrap_err();
    assert_eq!(status_of(&err), 404);
    r.stop();
}

#[tokio::test]
async fn a_ticket_opens_one_socket_and_then_nothing() {
    let r = relay(Limits::default()).await;
    let (slot, _) = issue(r.addr).await;
    let ticket = claim(r.addr, slot).await;

    let socket = join(r.addr, slot, &ticket).await.expect("the first join");
    drop(socket);
    // Give the handler its turn to free the chair before the second attempt.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let err = join(r.addr, slot, &ticket).await.unwrap_err();
    assert_eq!(status_of(&err), 404);
    r.stop();
}

#[tokio::test]
async fn the_operators_chair_cannot_be_taken_twice() {
    let r = relay(Limits::default()).await;
    let (slot, token) = issue(r.addr).await;
    let _first = join(r.addr, slot, &token).await.expect("the first join");
    let err = join(r.addr, slot, &token).await.unwrap_err();
    assert_eq!(status_of(&err), 409);
    r.stop();
}

// ---------------------------------------------------------------------------
// What the relay is for.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn two_ends_that_meet_at_a_slot_exchange_bytes_unchanged() {
    let r = relay(Limits::default()).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.expect("the operator");
    let ticket = claim(r.addr, slot).await;
    let mut owner = join(r.addr, slot, &ticket).await.expect("the owner");

    // Sealed frames are arbitrary bytes: not text, not valid UTF-8, and full of
    // the values a careless relay would choke on.
    let from_operator: Vec<u8> = (0..=255u8).cycle().take(5000).collect();
    let from_owner: Vec<u8> = vec![0x00, 0xff, 0xfe, 0x80, 0x0a, 0x0d, 0x1b];

    operator
        .send(Message::Binary(from_operator.clone().into()))
        .await
        .unwrap();
    let got = next_data(&mut owner, Duration::from_secs(5)).await.unwrap();
    assert_eq!(got, Message::Binary(from_operator.clone().into()));

    owner
        .send(Message::Binary(from_owner.clone().into()))
        .await
        .unwrap();
    let got = next_data(&mut operator, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(got, Message::Binary(from_owner.into()));
    r.stop();
}

#[tokio::test]
async fn a_socket_that_speaks_before_its_peer_arrives_is_heard_afterwards() {
    let r = relay(Limits::default()).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.expect("the operator");

    // The operator's client sends its half of the handshake the instant the
    // socket opens, minutes before anybody redeems the invite. Those bytes have
    // nowhere to go yet and the relay holds them rather than dropping them.
    let first: Vec<u8> = vec![0x00, 0xff, 0x1b, 0x0a];
    operator
        .send(Message::Binary(first.clone().into()))
        .await
        .unwrap();

    let ticket = claim(r.addr, slot).await;
    let mut owner = join(r.addr, slot, &ticket).await.expect("the owner");
    let got = next_data(&mut owner, Duration::from_secs(5)).await.unwrap();
    assert_eq!(got, Message::Binary(first.into()));
    r.stop();
}

#[tokio::test]
async fn a_waiting_socket_answers_a_ping() {
    let r = relay(Limits::default()).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.expect("the operator");

    // The edge in front of this relay pings its upstream and closes a leg that
    // does not answer. An unread socket cannot answer, which cut every invite
    // short at around forty seconds against the five minutes a slot is good
    // for. Reading the socket while it waits is what makes the pong happen.
    operator
        .send(Message::Ping(b"are you there".as_slice().into()))
        .await
        .unwrap();

    let pong = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match operator.next().await {
                Some(Ok(Message::Pong(bytes))) => return Some(bytes),
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("a pong should have arrived well inside the deadline");
    assert_eq!(pong.as_deref(), Some(&b"are you there"[..]));
    r.stop();
}

#[tokio::test]
async fn when_one_end_goes_the_other_notices() {
    let r = relay(Limits::default()).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.unwrap();
    let ticket = claim(r.addr, slot).await;
    let mut owner = join(r.addr, slot, &ticket).await.unwrap();

    // Get a real frame across first, so both legs are past their first-frame
    // deadline and the close is unambiguously the cause of what follows.
    operator
        .send(Message::Binary(vec![1].into()))
        .await
        .unwrap();
    next_data(&mut owner, Duration::from_secs(5)).await.unwrap();

    operator.close(None).await.unwrap();
    assert!(
        closed(next_data(&mut owner, Duration::from_secs(5)).await),
        "the owner's socket should end when the operator cuts"
    );
    r.stop();
}

#[tokio::test]
async fn the_relay_keeps_a_quiet_session_open_with_its_own_keepalives() {
    let limits = Limits {
        keepalive: Duration::from_millis(50),
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.unwrap();

    // Nothing on the path between two machines will hold an idle socket open,
    // so the relay has to. This matters before pairing too: the operator's
    // socket waits there while the owner reads the code and runs the launcher.
    let ping = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match operator.next().await {
                Some(Ok(Message::Ping(_))) => return true,
                Some(Ok(_)) => continue,
                _ => return false,
            }
        }
    })
    .await
    .expect("a keepalive should have arrived");
    assert!(ping);
    r.stop();
}

// ---------------------------------------------------------------------------
// The limits.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_socket_that_pairs_and_then_says_nothing_is_dropped() {
    let limits = Limits {
        first_frame_timeout: Duration::from_millis(200),
        keepalive: Duration::from_millis(50),
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.unwrap();
    let ticket = claim(r.addr, slot).await;
    let mut owner = join(r.addr, slot, &ticket).await.unwrap();

    assert!(closed(next_data(&mut owner, Duration::from_secs(3)).await));
    assert!(closed(
        next_data(&mut operator, Duration::from_secs(3)).await
    ));
    r.stop();
}

#[tokio::test]
async fn a_socket_nobody_ever_joins_is_dropped_at_the_deadline() {
    let limits = Limits {
        unpaired_timeout: Duration::from_millis(200),
        keepalive: Duration::from_millis(50),
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (slot, token) = issue(r.addr).await;
    let mut operator = join(r.addr, slot, &token).await.unwrap();
    assert!(closed(
        next_data(&mut operator, Duration::from_secs(3)).await
    ));
    r.stop();
}

#[tokio::test]
async fn a_slot_is_destroyed_once_its_pairings_are_spent() {
    let limits = Limits {
        max_pairings: 2,
        first_frame_timeout: Duration::from_millis(150),
        keepalive: Duration::from_millis(50),
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (slot, token) = issue(r.addr).await;

    // Two attempts that go nowhere — the shape of two wrong phrases.
    for _ in 0..2 {
        let mut operator = join(r.addr, slot, &token).await.expect("the operator");
        let ticket = claim(r.addr, slot).await;
        let mut owner = join(r.addr, slot, &ticket).await.expect("the owner");
        assert!(closed(next_data(&mut owner, Duration::from_secs(3)).await));
        assert!(closed(
            next_data(&mut operator, Duration::from_secs(3)).await
        ));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(r.relay.sessions.live(), 0);
    let (status, _) = http(r.addr, "POST", &format!("/claim/{slot}"), &[]).await;
    assert_eq!(status, 404, "the slot should be gone, not merely busy");
    r.stop();
}

#[tokio::test]
async fn an_unredeemed_slot_expires_on_its_own() {
    let limits = Limits {
        issue_ttl: Duration::from_millis(150),
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (slot, _) = issue(r.addr).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (status, _) = http(r.addr, "POST", &format!("/claim/{slot}"), &[]).await;
    assert_eq!(status, 404);
    r.stop();
}

#[tokio::test]
async fn the_concurrent_session_cap_refuses_rather_than_queues() {
    let mut c = config(Limits::default());
    c.max_sessions = 2;
    let r = start(c).await.unwrap();
    issue(r.addr).await;
    issue(r.addr).await;
    let (status, _) = authed(r.addr, "POST", "/issue").await;
    assert_eq!(status, 503);
    r.stop();
}

#[tokio::test]
async fn the_per_address_budget_is_spent_on_the_plain_leg() {
    let limits = Limits {
        rate_burst: 2,
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (slot, _) = issue(r.addr).await;

    let path = format!("/claim/{slot}");
    for _ in 0..2 {
        let (status, _) = http(
            r.addr,
            "POST",
            &path,
            &[("cf-connecting-ip", "198.51.100.7")],
        )
        .await;
        assert_eq!(status, 200);
    }
    let (status, _) = http(
        r.addr,
        "POST",
        &path,
        &[("cf-connecting-ip", "198.51.100.7")],
    )
    .await;
    assert_eq!(status, 429);

    // Somebody else's budget is their own.
    let (status, _) = http(
        r.addr,
        "POST",
        &path,
        &[("cf-connecting-ip", "198.51.100.8")],
    )
    .await;
    assert_eq!(status, 200);
    r.stop();
}

// ---------------------------------------------------------------------------
// The downloads.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_launcher_and_the_client_come_from_the_asset_directory() {
    let dir = std::env::temp_dir().join(format!("tether-relay-assets-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    std::fs::write(dir.join("tether"), b"#!/usr/bin/env bash\n").unwrap();
    std::fs::write(dir.join("bin").join("tether-linux-x86_64"), b"\x7fELF").unwrap();

    let mut c = config(Limits::default());
    c.assets = Some(dir.clone());
    let r = start(c).await.unwrap();

    let (status, body) = http(r.addr, "GET", "/tether", &[]).await;
    assert_eq!(status, 200);
    assert!(body.starts_with("#!/usr/bin/env bash"));

    let (status, _) = http(r.addr, "GET", "/bin/tether-linux-x86_64", &[]).await;
    assert_eq!(status, 200);

    let (status, _) = http(r.addr, "GET", "/bin/nothing-here", &[]).await;
    assert_eq!(status, 404);

    r.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_host_with_no_assets_says_so_rather_than_failing() {
    let r = relay(Limits::default()).await;
    let (status, _) = http(r.addr, "GET", "/tether", &[]).await;
    assert_eq!(status, 404);
    let (status, body) = http(r.addr, "GET", "/health", &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body.trim(), "ok");
    r.stop();
}

/// The whole point of the release route, at the level a person experiences it.
///
/// Before this existed, a session that had ended left a slot that went on
/// minting tickets for another five minutes. The next person to run the same
/// code got one, took the owner's chair, and waited out their entire handshake
/// budget opposite a chair nobody was in — then were told the code might be
/// mistyped, which was the one thing it was not.
#[tokio::test]
async fn a_released_slot_turns_the_next_attempt_away_instead_of_seating_it() {
    let r = relay(Limits::default()).await;
    let (slot, seat) = issue(r.addr).await;

    let (status, body) = release(r.addr, slot, &seat).await;
    assert_eq!(status, 200, "{body}");

    let (status, _) = http(
        r.addr,
        "POST",
        &format!("/claim/{slot}"),
        &[("cf-connecting-ip", "203.0.113.9")],
    )
    .await;
    assert_eq!(status, 404, "a claim on a released slot must find nothing");
    r.stop();
}

/// The seat token is the whole authorisation, so a caller without it changes
/// nothing — and is told exactly what an unknown slot is told, because the
/// shape of a refusal must not map this surface.
#[tokio::test]
async fn releasing_without_the_seat_token_is_refused_like_anything_else() {
    let r = relay(Limits::default()).await;
    let (slot, seat) = issue(r.addr).await;

    let wrong = "0123456789abcdef0123456789abcdef";
    assert_ne!(wrong, seat);
    let (status, _) = release(r.addr, slot, wrong).await;
    assert_eq!(status, 404);

    let (status, _) = release(r.addr, 998, &seat).await;
    assert_eq!(status, 404, "an unknown slot answers the same way");

    // Untouched: the real operator can still use it.
    let ticket = claim(r.addr, slot).await;
    assert_eq!(ticket.len(), 32);
    r.stop();
}

// ---------------------------------------------------------------------------
// The polled chair: the same pairing, held through plain requests.
// ---------------------------------------------------------------------------

/// A request with a body, answered with bytes rather than text.
async fn http_bytes(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: relay.invalid\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("a header block");
    let head = String::from_utf8_lossy(&raw[..split]);
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, raw[split + 4..].to_vec())
}

async fn poll_open(addr: SocketAddr, slot: u64, token: &str) -> (u16, String) {
    http(addr, "POST", &format!("/poll/{slot}/{token}"), &[]).await
}

fn frames(list: &[&[u8]]) -> Vec<u8> {
    let mut body = Vec::new();
    for frame in list {
        body.extend_from_slice(&(frame.len() as u32).to_be_bytes());
        body.extend_from_slice(frame);
    }
    body
}

/// What a `recv` answered: the number of its first frame, and the frames.
fn unframe(body: &[u8]) -> (u64, Vec<Vec<u8>>) {
    let first = u64::from_be_bytes(body[..8].try_into().unwrap());
    let mut rest = &body[8..];
    let mut out = Vec::new();
    while !rest.is_empty() {
        let len = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
        out.push(rest[4..4 + len].to_vec());
        rest = &rest[4 + len..];
    }
    (first, out)
}

async fn recv(addr: SocketAddr, id: &str, ack: u64) -> (u16, Vec<u8>) {
    http_bytes(addr, "GET", &format!("/seat/{id}/recv?ack={ack}"), b"").await
}

async fn send(addr: SocketAddr, id: &str, seq: u64, list: &[&[u8]]) -> (u16, Vec<u8>) {
    http_bytes(
        addr,
        "POST",
        &format!("/seat/{id}/send?seq={seq}"),
        &frames(list),
    )
    .await
}

/// An operator on a socket and an owner polling, paired and past the first frame.
async fn polled_pair(r: &Running) -> (Socket, String) {
    let (slot, token) = issue(r.addr).await;
    let operator = join(r.addr, slot, &token).await.expect("the operator");
    let ticket = claim(r.addr, slot).await;
    let (status, body) = poll_open(r.addr, slot, &ticket).await;
    assert_eq!(status, 200, "{body}");
    (operator, json(&body)["id"].as_str().unwrap().to_string())
}

#[tokio::test]
async fn a_polled_owner_and_a_socket_operator_exchange_bytes_unchanged() {
    let r = relay(Limits::default()).await;
    let (mut operator, id) = polled_pair(&r).await;

    let from_operator: Vec<u8> = (0..=255u8).cycle().take(5000).collect();
    operator
        .send(Message::Binary(from_operator.clone().into()))
        .await
        .unwrap();
    operator
        .send(Message::Binary(vec![7].into()))
        .await
        .unwrap();

    let mut got = Vec::new();
    let mut ack = 0;
    while got.len() < 2 {
        let (status, body) = recv(r.addr, &id, ack).await;
        assert_eq!(status, 200);
        let (first, list) = unframe(&body);
        assert_eq!(first, ack);
        ack += list.len() as u64;
        got.extend(list);
    }
    assert_eq!(got, vec![from_operator, vec![7]]);

    let from_owner: &[u8] = &[0x00, 0xff, 0xfe, 0x80, 0x0a];
    let (status, body) = send(r.addr, &id, 0, &[from_owner, b"two"]).await;
    assert_eq!(status, 200);
    assert_eq!(json(&String::from_utf8_lossy(&body))["next"], 2);
    assert_eq!(
        next_data(&mut operator, Duration::from_secs(5)).await,
        Some(Message::Binary(from_owner.to_vec().into()))
    );
    assert_eq!(
        next_data(&mut operator, Duration::from_secs(5)).await,
        Some(Message::Binary(b"two".to_vec().into()))
    );
    r.stop();
}

#[tokio::test]
async fn a_request_the_client_never_saw_answered_can_be_made_again() {
    let r = relay(Limits::default()).await;
    let (mut operator, id) = polled_pair(&r).await;

    // A frame handed down stays until a later recv acknowledges it, so a
    // response a proxy cut off is answered again rather than lost.
    operator
        .send(Message::Binary(b"once".to_vec().into()))
        .await
        .unwrap();
    let (_, body) = recv(r.addr, &id, 0).await;
    assert_eq!(unframe(&body), (0, vec![b"once".to_vec()]));
    let (_, body) = recv(r.addr, &id, 0).await;
    assert_eq!(unframe(&body), (0, vec![b"once".to_vec()]));

    // And a send the client repeats is carried once.
    send(r.addr, &id, 0, &[b"a"]).await;
    let (_, body) = send(r.addr, &id, 0, &[b"a", b"b"]).await;
    assert_eq!(json(&String::from_utf8_lossy(&body))["next"], 2);
    // A send that skips ahead is refused from the gap onward.
    let (_, body) = send(r.addr, &id, 5, &[b"z"]).await;
    assert_eq!(json(&String::from_utf8_lossy(&body))["next"], 2);

    let mut seen = Vec::new();
    while let Some(Message::Binary(bytes)) =
        next_data(&mut operator, Duration::from_millis(500)).await
    {
        seen.push(bytes.to_vec());
    }
    assert_eq!(seen, vec![b"a".to_vec(), b"b".to_vec()]);
    r.stop();
}

#[tokio::test]
async fn a_polled_owner_hears_the_operator_leave() {
    let r = relay(Limits::default()).await;
    let (mut operator, id) = polled_pair(&r).await;
    operator
        .send(Message::Binary(vec![1].into()))
        .await
        .unwrap();
    let (_, body) = recv(r.addr, &id, 0).await;
    assert_eq!(unframe(&body).1.len(), 1);

    operator.close(None).await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (status, _) = recv(r.addr, &id, 1).await;
            if status != 200 {
                return status;
            }
        }
    })
    .await
    .expect("the recv should end once the operator has gone");
    assert_eq!(status, 404);
    r.stop();
}

#[tokio::test]
async fn closing_a_polled_chair_ends_the_session_for_the_other_end() {
    let r = relay(Limits::default()).await;
    let (mut operator, id) = polled_pair(&r).await;
    send(r.addr, &id, 0, &[b"hello"]).await;
    next_data(&mut operator, Duration::from_secs(5))
        .await
        .unwrap();

    let (status, _) = http(r.addr, "POST", &format!("/seat/{id}/close"), &[]).await;
    assert_eq!(status, 200);
    assert!(closed(
        next_data(&mut operator, Duration::from_secs(5)).await
    ));
    let (status, _) = recv(r.addr, &id, 0).await;
    assert_eq!(status, 404);
    r.stop();
}

#[tokio::test]
async fn a_polled_chair_whose_client_stops_asking_is_dropped() {
    let limits = Limits {
        idle_timeout: Duration::from_millis(300),
        keepalive: Duration::from_millis(50),
        ..Limits::default()
    };
    let r = relay(limits).await;
    let (mut operator, id) = polled_pair(&r).await;
    send(r.addr, &id, 0, &[b"hello"]).await;
    next_data(&mut operator, Duration::from_secs(5))
        .await
        .unwrap();

    // No further request: nothing stands in for the pong a socket would send.
    assert!(closed(
        next_data(&mut operator, Duration::from_secs(5)).await
    ));
    r.stop();
}

#[tokio::test]
async fn a_poll_naming_nothing_is_refused_like_everything_else() {
    let r = relay(Limits::default()).await;
    let (slot, _) = issue(r.addr).await;
    let (status, _) = poll_open(r.addr, slot, &"0".repeat(32)).await;
    assert_eq!(status, 404);
    let (status, _) = poll_open(r.addr, 999, &"0".repeat(32)).await;
    assert_eq!(status, 404);
    let nobody = "ab".repeat(16);
    assert_eq!(recv(r.addr, &nobody, 0).await.0, 404);
    assert_eq!(send(r.addr, &nobody, 0, &[b"x"]).await.0, 404);
    assert_eq!(recv(r.addr, "not-an-id", 0).await.0, 404);
    let (status, _) = http(r.addr, "POST", &format!("/seat/{nobody}/close"), &[]).await;
    assert_eq!(status, 404);
    r.stop();
}

// ---------------------------------------------------------------------------
// A held slot: the session an owner consented to, which survives a gap.
// ---------------------------------------------------------------------------

/// A request with a body and any headers, answered as text.
async fn http_body(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: relay.invalid\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

const OWNER: &str = "0123456789abcdef0123456789abcdef";

async fn hold(addr: SocketAddr, slot: u64, token: &str, owner: &str) -> u16 {
    http_body(
        addr,
        "POST",
        &format!("/hold/{slot}/{token}"),
        &[("cf-connecting-ip", "203.0.113.9")],
        &format!(r#"{{"owner":"{owner}"}}"#),
    )
    .await
    .0
}

async fn restore(addr: SocketAddr, slot: u64, token: &str, owner: &str) -> u16 {
    http_body(
        addr,
        "POST",
        "/issue",
        &[("Authorization", &format!("Bearer {BEARER}"))],
        &format!(r#"{{"slot":"{slot}","token":"{token}","owner":"{owner}"}}"#),
    )
    .await
    .0
}

/// A paired session whose operator has held the slot for `OWNER`.
async fn held_pair(r: &Running) -> (u64, String, Socket, Socket) {
    let (slot, token) = issue(r.addr).await;
    let operator = join(r.addr, slot, &token).await.expect("the operator");
    let ticket = claim(r.addr, slot).await;
    let owner = join(r.addr, slot, &ticket).await.expect("the owner");
    assert_eq!(hold(r.addr, slot, &token, OWNER).await, 200);
    (slot, token, operator, owner)
}

#[tokio::test]
async fn a_hold_without_the_seat_token_looks_like_nothing() {
    let r = relay(Limits::default()).await;
    let (slot, _token) = issue(r.addr).await;
    assert_eq!(hold(r.addr, slot, OWNER, OWNER).await, 404);
    r.stop();
}

#[tokio::test]
async fn both_ends_of_a_held_session_come_back_after_a_drop() {
    let r = relay(Limits::default()).await;
    let (slot, token, operator, owner) = held_pair(&r).await;
    drop(owner);
    drop(operator);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (status, _) = http(r.addr, "POST", &format!("/claim/{slot}"), &[]).await;
    assert_eq!(status, 404, "the phrase opens nothing now");

    let mut owner = join(r.addr, slot, OWNER).await.expect("the owner, back");
    let mut operator = join(r.addr, slot, &token)
        .await
        .expect("the operator, back");
    operator
        .send(Message::Binary(vec![1, 2, 3].into()))
        .await
        .unwrap();
    let got = next_data(&mut owner, Duration::from_secs(5)).await.unwrap();
    assert_eq!(got, Message::Binary(vec![1, 2, 3].into()));
    r.stop();
}

/// The owner's laptop slept with its socket open. The relay still thinks the
/// old socket is in the chair, and the owner must not have to wait for it to
/// find out.
#[tokio::test]
async fn a_returning_owner_takes_its_chair_from_the_socket_it_lost() {
    let r = relay(Limits::default()).await;
    let (slot, token, mut operator, mut stale) = held_pair(&r).await;

    let mut owner = join(r.addr, slot, OWNER)
        .await
        .expect("replaces the stale socket");
    assert!(closed(next_data(&mut stale, Duration::from_secs(5)).await));
    assert!(
        closed(next_data(&mut operator, Duration::from_secs(5)).await),
        "the cascade ends the operator's half, so it redials"
    );

    let mut operator = join(r.addr, slot, &token)
        .await
        .expect("the operator, back");
    owner.send(Message::Binary(vec![9].into())).await.unwrap();
    let got = next_data(&mut operator, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(got, Message::Binary(vec![9].into()));
    r.stop();
}

#[tokio::test]
async fn an_owner_redialling_a_released_session_is_told_it_ended() {
    let r = relay(Limits::default()).await;
    let (slot, token, _operator, _owner) = held_pair(&r).await;
    assert_eq!(release(r.addr, slot, &token).await.0, 200);
    let e = join(r.addr, slot, OWNER).await.err().expect("refused");
    assert_eq!(status_of(&e), 410);
    let e = join(r.addr, slot, &"f".repeat(32))
        .await
        .err()
        .expect("refused");
    assert_eq!(status_of(&e), 404, "and a stranger learns nothing");
    r.stop();
}

/// A restarted relay is an empty one. The operator puts its slot back, and
/// both ends find each other there.
#[tokio::test]
async fn an_operator_puts_a_held_slot_back_on_a_restarted_relay() {
    let r = relay(Limits::default()).await;
    let token = "a".repeat(32);
    assert_eq!(restore(r.addr, 12, &token, OWNER).await, 200);

    let mut owner = join(r.addr, 12, OWNER).await.expect("the owner");
    let mut operator = join(r.addr, 12, &token).await.expect("the operator");
    owner.send(Message::Binary(vec![7].into())).await.unwrap();
    let got = next_data(&mut operator, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(got, Message::Binary(vec![7].into()));
    r.stop();
}

#[tokio::test]
async fn a_restore_without_the_bearer_looks_like_nothing() {
    let r = relay(Limits::default()).await;
    let (status, _) = http_body(
        r.addr,
        "POST",
        "/issue",
        &[],
        &format!(r#"{{"slot":"3","token":"{OWNER}","owner":"{OWNER}"}}"#),
    )
    .await;
    assert_eq!(status, 404);
    r.stop();
}
