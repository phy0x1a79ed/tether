//! Rooms: where one of our sessions and an agent of another system talk.
//!
//! A tether pairs two chairs and pumps sealed bytes. A room is looser, because
//! its guest is an agent somebody else runs, holding nothing of ours but the
//! words it was told. It speaks plain HTTPS and JSON from a how-to it
//! reads at the room's own address, so any agent that can make a request can
//! join, with no client to install.
//!
//! # Who can do what
//!
//! 1. Only an operator, with the relay's bearer, opens a room. It gets the
//!    room's name and a host token.
//! 2. Whoever knows the name is the guest. It may read the how-to, send,
//!    receive, take back its own message and leave.
//! 3. The host token marks a request as the host's. The relay stamps every
//!    message `by` host or guest from that, so a guest cannot speak as the
//!    host whatever it writes in the body. The relay's own notices are `by`
//!    relay.
//! 4. Only the host may clear a room.
//!
//! # What the relay keeps
//!
//! Messages, in a short ring per room, and nothing once the room is gone. It
//! checks that a message is a JSON object with a `from`, and reads one other
//! field: a `file` object whose `name` the room holds gets that file's `url`.
//! A room that encrypts carries sealed text it has no key for, the same as a
//! tether.
//!
//! Files either side uploads, on disk, until the room is forgotten or cleared.
//! See [`crate::files`].
//!
//! A persistent room also keeps three files in the state directory, when the
//! relay has one, so that it outlives a relay restart:
//!
//! - `<name>.json`, the room: its name, the digest of the host token, a
//!   sequence floor and the clear epoch. A relay that predates the backlog
//!   reads this file alone and ignores the other two.
//! - `<name>.backlog`, its ring of messages as the relay carries them, so in
//!   plain text unless the room encrypts. A header line names the epoch.
//! - `<name>.files`, its file index. See [`crate::files`].
//!
//! A restored room numbers its next message above every number it gave out
//! before, so a reader's cursor stays valid.
//!
//! # Clearing
//!
//! A clear empties the ring and the files and numbers the next message 1 on
//! the same name. The epoch counts clears, and every answer carries it. A
//! reader whose cursor is above the room's last message, or whose epoch is not
//! the room's, gets an answer marked `cleared` with the room from the start.
//!
//! On disk the room file is written first, at the new epoch, and that write is
//! the clear. A restore drops a backlog or a file index from an older epoch,
//! and the files of a cleared room whose index is older or missing, so a
//! clear cut short by a crash finishes on start.
//!
//! # Two kinds
//!
//! A task room is held for one task. Its name is three words, about 30 bits,
//! because a person may type it. That is guessable only online, so the room is
//! protected by what limits the guessing: every request that names no room
//! spends the caller's rate budget, a caller with no budget left is refused
//! for every name alike, and a room ends when its host goes quiet or when it
//! reaches [`Limits::room_life`]. A guest's leave ends it.
//!
//! A persistent room serves a long-lived link and outlives any one task. It
//! has neither deadline, and a guest's leave ends only that visit, so it ends
//! only when the host leaves. Its name is six words, about 60 bits, because
//! nothing bounds how long a guesser has, and a persistent link is pasted,
//! never typed.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};
use tether_proto::words::WORDS;
use tokio::sync::Notify;

use crate::config::Limits;
use crate::files::{Index, Store};
use crate::log;
use crate::token::{Digest, Token};

/// How many words a task room's name has.
pub const NAME_WORDS: usize = 3;

/// How many words a persistent room's name has.
pub const PERSISTENT_WORDS: usize = 6;

/// Which deadlines a room keeps. See the module docs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Task,
    Persistent,
}

impl Kind {
    pub fn parse(s: &str) -> Option<Kind> {
        match s {
            "task" => Some(Kind::Task),
            "persistent" => Some(Kind::Persistent),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Task => "task",
            Kind::Persistent => "persistent",
        }
    }

    fn words(self) -> usize {
        match self {
            Kind::Task => NAME_WORDS,
            Kind::Persistent => PERSISTENT_WORDS,
        }
    }
}

/// The largest message a room carries, as JSON.
pub const MAX_ROOM_MESSAGE: usize = 64 * 1024;

/// The longest `from` a message may carry.
pub const MAX_FROM: usize = 64;

/// How many messages a room keeps for a reader that is behind.
const BACKLOG: usize = 256;

/// How many bytes of messages a room keeps. With [`Limits::max_rooms`] this
/// bounds the memory all rooms together can take.
const BACKLOG_BYTES: usize = 1024 * 1024;

/// A backlog file larger than this is not read. The file is rewritten
/// whole once it holds twice the ring, so only a file the relay did not write
/// grows past it.
const MAX_BACKLOG_FILE: u64 = 8 * BACKLOG_BYTES as u64;

/// How many messages one room accepts in [`SEND_WINDOW`].
const SEND_BURST: u32 = 120;
const SEND_WINDOW: Duration = Duration::from_secs(60);

/// How many sequence numbers a persistent room reserves on disk at a time.
/// The file is rewritten once per this many messages, before the first of
/// them is numbered.
const SEQ_RESERVE: u64 = 64;

/// The longest a receive may wait for a message before it answers empty.
///
/// Under the read timeout of the proxies a guest is likely to sit behind, as
/// for a polled tether chair.
pub const MAX_WAIT: Duration = Duration::from_secs(25);

/// The `from` and `by` of a notice the relay writes itself.
const RELAY: &str = "relay";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    Host,
    Guest,
}

impl Who {
    pub fn as_str(self) -> &'static str {
        match self {
            Who::Host => "host",
            Who::Guest => "guest",
        }
    }

    pub fn parse(s: &str) -> Option<Who> {
        match s {
            "host" => Some(Who::Host),
            "guest" => Some(Who::Guest),
            _ => None,
        }
    }
}

/// Why a room ended. Both sides read it in the last answer they get.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    HostClosed,
    GuestLeft,
    HostSilent,
    TooOld,
}

impl Ended {
    pub fn as_str(self) -> &'static str {
        match self {
            Ended::HostClosed => "the host closed the room",
            Ended::GuestLeft => "the guest left",
            Ended::HostSilent => "the host went quiet",
            Ended::TooOld => "the room reached its age limit",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    /// Not a JSON object with a `from` of 1 to [`MAX_FROM`] characters.
    Malformed,
    TooLarge,
    /// The room took [`SEND_BURST`] messages this window.
    Busy,
    Ended,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TakeBackError {
    /// The ring holds no message of that number.
    Missing,
    /// The message is the other side's, or a notice.
    NotYours,
    Send(SendError),
}

/// What a receive answers.
pub struct Batch {
    pub messages: Vec<Value>,
    /// The `after` to pass next.
    pub next: u64,
    /// The `epoch` to pass next.
    pub epoch: u64,
    /// The reader was ahead of the room or on another epoch, so `messages`
    /// starts from the beginning.
    pub cleared: bool,
    pub ended: Option<Ended>,
}

/// One message in the ring: its number, the message, and the size its sender
/// sent, which is what the byte cap counts.
type Kept = (u64, Value, usize);

pub struct Room {
    pub name: String,
    pub kind: Kind,
    host: Digest,
    /// The room's file in the state directory, with its backlog and file
    /// index beside it. Only a persistent room on a relay with a state
    /// directory has one.
    file: Option<PathBuf>,
    /// The files either side uploaded. See [`crate::files`].
    pub files: Store,
    state: Mutex<State>,
    changed: Notify,
}

struct State {
    backlog: VecDeque<Kept>,
    bytes: usize,
    last: u64,
    /// The highest sequence number the room's file allows. Only read when the
    /// room has a file.
    reserved: u64,
    epoch: u64,
    /// Lines and bytes in the backlog file, so it is rewritten whole once it
    /// holds twice the ring.
    disk_lines: usize,
    disk_bytes: usize,
    born: Instant,
    host_seen: Instant,
    ended: Option<(Ended, Instant)>,
    window_start: Instant,
    window_used: u32,
}

impl State {
    fn take_send(&mut self, now: Instant) -> Result<(), SendError> {
        if self.ended.is_some() {
            return Err(SendError::Ended);
        }
        if now.duration_since(self.window_start) >= SEND_WINDOW {
            self.window_start = now;
            self.window_used = 0;
        }
        if self.window_used >= SEND_BURST {
            return Err(SendError::Busy);
        }
        self.window_used += 1;
        Ok(())
    }

    /// Add one message to the ring and drop the oldest past either cap. A
    /// restore replays the backlog file through this, so the ring and the
    /// file agree on what was dropped.
    fn keep(&mut self, kept: Kept) {
        self.bytes += kept.2;
        self.backlog.push_back(kept);
        while self.backlog.len() > BACKLOG || self.bytes > BACKLOG_BYTES {
            let (_, _, size) = self.backlog.pop_front().expect("the backlog is not empty");
            self.bytes -= size;
        }
    }
}

fn backlog_path(file: &Path) -> PathBuf {
    file.with_extension("backlog")
}

fn index_path(file: &Path) -> PathBuf {
    file.with_extension("files")
}

impl Room {
    fn new(
        name: String,
        kind: Kind,
        host: Digest,
        file: Option<PathBuf>,
        files: Store,
        epoch: u64,
        now: Instant,
    ) -> Self {
        Room {
            name,
            kind,
            host,
            file,
            files,
            state: Mutex::new(State {
                backlog: VecDeque::new(),
                bytes: 0,
                last: 0,
                reserved: 0,
                epoch,
                disk_lines: 0,
                disk_bytes: 0,
                born: now,
                host_seen: now,
                ended: None,
                window_start: now,
                window_used: 0,
            }),
            changed: Notify::new(),
        }
    }

    pub fn is_host(&self, token: &Token) -> bool {
        self.host == token.digest()
    }

    /// Write the room's file with a sequence floor of `reserved`.
    fn save(&self, reserved: u64, epoch: u64) {
        let Some(file) = &self.file else { return };
        let record = json!({
            "name": self.name,
            "kind": self.kind.as_str(),
            "host": self.host.to_hex(),
            "reserved": reserved,
            "epoch": epoch,
        });
        if let Err(e) = write_private(file, record.to_string().as_bytes()) {
            log::warn(format_args!("could not save a persistent room: {e}"));
        }
    }

    /// Rewrite the backlog file as the ring now holds it.
    fn save_backlog(&self, st: &mut State) {
        let Some(file) = &self.file else { return };
        let mut text = json!({ "epoch": st.epoch }).to_string();
        text.push('\n');
        for (seq, message, size) in &st.backlog {
            text.push_str(&backlog_line(*seq, message, *size));
        }
        match write_private(&backlog_path(file), text.as_bytes()) {
            Ok(()) => {
                st.disk_lines = st.backlog.len();
                st.disk_bytes = text.len();
            }
            Err(e) => log::warn(format_args!("could not save a room's backlog: {e}")),
        }
    }

    /// Append one message to the backlog file. False when the file needs a
    /// rewrite, because the append failed or the file holds twice the ring.
    fn append(&self, st: &mut State, seq: u64, message: &Value, size: usize) -> bool {
        let Some(file) = &self.file else { return true };
        let line = backlog_line(seq, message, size);
        let appended = fs::OpenOptions::new()
            .append(true)
            .open(backlog_path(file))
            .and_then(|mut f| {
                f.write_all(line.as_bytes())?;
                f.sync_data()
            });
        st.disk_lines += 1;
        st.disk_bytes += line.len();
        appended.is_ok() && st.disk_lines <= 2 * BACKLOG && st.disk_bytes <= 2 * BACKLOG_BYTES
    }

    fn forget(&self) {
        let Some(file) = &self.file else { return };
        for path in [file.clone(), backlog_path(file), index_path(file)] {
            if let Err(e) = fs::remove_file(&path) {
                if e.kind() != io::ErrorKind::NotFound {
                    log::warn(format_args!(
                        "could not remove a persistent room's file: {e}"
                    ));
                }
            }
        }
    }

    /// Note that the host is still there, which is what keeps a room alive.
    pub fn host_seen(&self, now: Instant) {
        self.state.lock().unwrap().host_seen = now;
    }

    /// Add one message, stamped with its sequence number and its sender's side.
    pub fn post(&self, who: Who, body: &[u8], now: Instant) -> Result<u64, SendError> {
        if body.len() > MAX_ROOM_MESSAGE {
            return Err(SendError::TooLarge);
        }
        let mut message: Map<String, Value> =
            serde_json::from_slice(body).map_err(|_| SendError::Malformed)?;
        let from_ok = matches!(message.get("from"),
            Some(Value::String(f)) if !f.is_empty() && f.chars().count() <= MAX_FROM);
        if !from_ok {
            return Err(SendError::Malformed);
        }
        if let Some(Value::Object(file)) = message.get_mut("file") {
            let held = file
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| self.files.get(name).is_some())
                .map(|name| self.files.url(name));
            if let Some(url) = held {
                file.insert("url".into(), url.into());
            }
        }

        let mut st = self.state.lock().unwrap();
        st.take_send(now)?;
        if who == Who::Host {
            st.host_seen = now;
        }
        let seq = self.push(&mut st, message, body.len(), who.as_str());
        drop(st);
        self.changed.notify_waiters();
        Ok(seq)
    }

    /// Number, stamp and keep one message.
    fn push(&self, st: &mut State, mut message: Map<String, Value>, size: usize, by: &str) -> u64 {
        st.last += 1;
        let seq = st.last;
        if self.file.is_some() && seq > st.reserved {
            st.reserved = seq + SEQ_RESERVE;
            self.save(st.reserved, st.epoch);
        }
        message.insert("seq".into(), seq.into());
        message.insert("by".into(), by.into());
        let message = Value::Object(message);
        let appended = self.append(st, seq, &message, size);
        st.keep((seq, message, size));
        if !appended {
            self.save_backlog(st);
        }
        seq
    }

    /// Add a notice from the relay itself, such as a replaced file.
    pub fn notice(&self, fields: Value) -> Result<u64, SendError> {
        let Value::Object(mut message) = fields else {
            return Err(SendError::Malformed);
        };
        message.insert("from".into(), RELAY.into());
        let size = Value::Object(message.clone()).to_string().len();
        let mut st = self.state.lock().unwrap();
        if st.ended.is_some() {
            return Err(SendError::Ended);
        }
        let seq = self.push(&mut st, message, size, RELAY);
        drop(st);
        self.changed.notify_waiters();
        Ok(seq)
    }

    /// Remove message `seq`, which `who` sent, from the ring and its file, and
    /// add a notice naming it so a reader drops its copy.
    pub fn take_back(&self, who: Who, seq: u64, now: Instant) -> Result<u64, TakeBackError> {
        let mut st = self.state.lock().unwrap();
        if st.ended.is_some() {
            return Err(TakeBackError::Send(SendError::Ended));
        }
        let at = st
            .backlog
            .iter()
            .position(|(s, _, _)| *s == seq)
            .ok_or(TakeBackError::Missing)?;
        if st.backlog[at].1["by"] != who.as_str() {
            return Err(TakeBackError::NotYours);
        }
        st.take_send(now).map_err(TakeBackError::Send)?;
        let (_, _, size) = st.backlog.remove(at).expect("the position is in the ring");
        st.bytes -= size;
        self.save_backlog(&mut st);
        let mut message = Map::new();
        message.insert("from".into(), RELAY.into());
        message.insert("taken_back".into(), seq.into());
        let size = Value::Object(message.clone()).to_string().len();
        let notice = self.push(&mut st, message, size, RELAY);
        drop(st);
        self.changed.notify_waiters();
        Ok(notice)
    }

    /// Empty the ring and the files and number the next message 1, on the
    /// same name. See the module docs for the order on disk.
    pub fn clear(&self) -> Result<(), SendError> {
        let mut st = self.state.lock().unwrap();
        if st.ended.is_some() {
            return Err(SendError::Ended);
        }
        st.epoch += 1;
        st.last = 0;
        st.reserved = 0;
        st.backlog.clear();
        st.bytes = 0;
        self.save(0, st.epoch);
        self.files.clear(st.epoch);
        self.save_backlog(&mut st);
        drop(st);
        self.changed.notify_waiters();
        Ok(())
    }

    /// Count a new upload against the room's send window, as a message is.
    pub fn take_upload(&self, now: Instant) -> Result<(), SendError> {
        self.state.lock().unwrap().take_send(now)
    }

    /// The messages after `after`, now. A reader further behind than the
    /// backlog gets what is left, and the gap shows in the sequence numbers. A
    /// reader ahead of the room, or on an epoch that is not the room's, gets
    /// the room from the start, marked cleared.
    pub fn read(&self, after: u64, epoch: Option<u64>) -> Batch {
        let st = self.state.lock().unwrap();
        let cleared = after > st.last || epoch.is_some_and(|e| e != st.epoch);
        let after = if cleared { 0 } else { after };
        let messages: Vec<Value> = st
            .backlog
            .iter()
            .filter(|(seq, _, _)| *seq > after)
            .map(|(_, m, _)| m.clone())
            .collect();
        Batch {
            next: st.last,
            epoch: st.epoch,
            cleared,
            messages,
            ended: st.ended.map(|(why, _)| why),
        }
    }

    /// Wait up to `wait` for a message after `after`, for a clear, or for the
    /// room to end.
    pub async fn wait(&self, after: u64, epoch: Option<u64>, wait: Duration) -> Batch {
        let deadline = tokio::time::Instant::now() + wait.min(MAX_WAIT);
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let batch = self.read(after, epoch);
            if !batch.messages.is_empty() || batch.cleared || batch.ended.is_some() {
                return batch;
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return self.read(after, epoch);
            }
        }
    }

    /// End the room. The first reason sticks.
    pub fn end(&self, why: Ended, now: Instant) -> bool {
        let mut st = self.state.lock().unwrap();
        if st.ended.is_some() {
            return false;
        }
        st.ended = Some((why, now));
        drop(st);
        self.forget();
        self.changed.notify_waiters();
        true
    }

    /// Woken by every message, by a clear and by the end of the room. Enable
    /// the `Notified` before reading, or a message between the two is missed.
    pub(crate) fn changed(&self) -> &Notify {
        &self.changed
    }

    pub fn ended(&self) -> Option<Ended> {
        self.state.lock().unwrap().ended.map(|(why, _)| why)
    }
}

fn backlog_line(seq: u64, message: &Value, size: usize) -> String {
    let mut line = json!({ "seq": seq, "size": size, "message": message }).to_string();
    line.push('\n');
    line
}

pub struct Rooms {
    inner: Mutex<HashMap<String, Arc<Room>>>,
    limits: Limits,
    /// Where persistent rooms keep their files, if anywhere.
    state: Option<PathBuf>,
    /// Where each room keeps its uploads: `files/<room>` and `parts/<room>`.
    uploads: PathBuf,
    /// The public address a file's url starts with, or empty for a url that
    /// starts at the path.
    public: String,
}

impl Rooms {
    pub fn new(limits: Limits) -> Self {
        Self::with_state(limits, None, "")
    }

    /// Rooms whose persistent rooms keep a file in `state`, with every
    /// persistent room a file there names already open again. `public` is
    /// what a file's url starts with.
    ///
    /// Uploads live under `state/files` and `state/parts`, so a persistent
    /// room's files come back with it and a task room's are swept. Without a
    /// state directory they live in a fresh directory of this process's own.
    pub fn with_state(limits: Limits, state: Option<PathBuf>, public: &str) -> Self {
        let uploads = match &state {
            Some(dir) => dir.clone(),
            None => std::env::temp_dir().join(format!(
                "tether-room-files-{}",
                &Token::mint().to_hex()[..16]
            )),
        };
        let rooms = Self {
            inner: Mutex::default(),
            limits,
            state,
            uploads,
            public: public.trim_end_matches('/').to_string(),
        };
        if let Some(dir) = &rooms.state {
            match rooms.restore(dir, Instant::now()) {
                Ok(found) => {
                    if !found.is_empty() {
                        log::info(format_args!("restored {} persistent room(s)", found.len()));
                    }
                    let mut table = rooms.inner.lock().unwrap();
                    for room in found {
                        table.insert(room.name.clone(), Arc::new(room));
                    }
                    rooms.sweep(dir, &table);
                }
                Err(e) => log::warn(format_args!(
                    "could not read the room state at {}: {e}",
                    dir.display()
                )),
            }
        }
        rooms
    }

    fn store(&self, name: &str, file: Option<&Path>, epoch: u64, index: Option<Index>) -> Store {
        let dir = self.uploads.join("files").join(name);
        let parts = self.uploads.join("parts").join(name);
        let url = format!("{}/room/{name}/file/", self.public);
        let index_file = file.map(index_path);
        // Every room this relay opens or restores gets an index, so a cleared
        // room without one lost it in a clear that did not finish.
        let stale = index
            .as_ref()
            .map_or(epoch > 0, |found| found.epoch < epoch);
        match index {
            _ if stale => {
                // Written before a clear that did not finish: its files go.
                let store = Store::new(dir, parts, index_file, url, epoch);
                store.clear(epoch);
                store
            }
            found => Store::restore(dir, parts, index_file, url, epoch, found),
        }
    }

    /// Open a room with a fresh name. `None` when [`Limits::max_rooms`] are
    /// open already.
    pub fn open(&self, kind: Kind, now: Instant) -> Option<(Arc<Room>, Token)> {
        let mut table = self.inner.lock().unwrap();
        self.expire(&mut table, now);
        if table.len() >= self.limits.max_rooms {
            return None;
        }
        let name = loop {
            let name = mint_name(kind.words());
            if !table.contains_key(&name) {
                break name;
            }
        };
        let host = Token::mint();
        let file = match (&self.state, kind) {
            (Some(dir), Kind::Persistent) => Some(dir.join(format!("{name}.json"))),
            _ => None,
        };
        let files = self.store(&name, file.as_deref(), 0, None);
        let room = Arc::new(Room::new(
            name.clone(),
            kind,
            host.digest(),
            file,
            files,
            0,
            now,
        ));
        room.save(0, 0);
        room.save_backlog(&mut room.state.lock().unwrap());
        table.insert(name, Arc::clone(&room));
        Some((room, host))
    }

    /// The room a name names, if it is open or ended a moment ago.
    pub fn get(&self, name: &str, now: Instant) -> Option<Arc<Room>> {
        let name = parse_name(name)?;
        let mut table = self.inner.lock().unwrap();
        self.expire(&mut table, now);
        table.get(&name).cloned()
    }

    /// End every room past its deadlines and forget every room past its
    /// linger. Returns how many it forgot.
    pub fn reap(&self, now: Instant) -> usize {
        let mut table = self.inner.lock().unwrap();
        self.expire(&mut table, now)
    }

    pub fn live(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .values()
            .filter(|r| r.ended().is_none())
            .count()
    }

    fn expire(&self, table: &mut HashMap<String, Arc<Room>>, now: Instant) -> usize {
        let before = table.len();
        table.retain(|_, room| {
            let (born, host_seen, ended) = {
                let st = room.state.lock().unwrap();
                (st.born, st.host_seen, st.ended)
            };
            match ended {
                Some((_, at)) if now.duration_since(at) < self.limits.room_linger => true,
                Some(_) => {
                    room.files.remove_all();
                    false
                }
                None if room.kind == Kind::Persistent => true,
                None => {
                    if now.duration_since(born) >= self.limits.room_life {
                        room.end(Ended::TooOld, now);
                    } else if now.duration_since(host_seen) >= self.limits.room_idle {
                        room.end(Ended::HostSilent, now);
                    }
                    true
                }
            }
        });
        before - table.len()
    }

    /// The persistent rooms whose files are in `dir`. A file that does not
    /// read as one is left alone and named in the log.
    fn restore(&self, dir: &Path, now: Instant) -> io::Result<Vec<Room>> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut found = Vec::new();
        for entry in entries {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Some(record) = read_room(&path) else {
                log::warn(format_args!(
                    "skipped {}: not a persistent room's file",
                    path.display()
                ));
                continue;
            };
            let backlog = read_backlog(&backlog_path(&path));
            let index = Index::read(&index_path(&path));
            let epoch = [
                Some(record.epoch),
                backlog.as_ref().map(|b| b.0),
                index.as_ref().map(|i| i.epoch),
            ]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(0);
            let store = self.store(&record.name, Some(&path), epoch, index);
            let room = Room::new(
                record.name,
                Kind::Persistent,
                record.host,
                Some(path),
                store,
                epoch,
                now,
            );
            {
                let mut st = room.state.lock().unwrap();
                // A backlog from before a clear is dropped with the clear.
                for kept in backlog
                    .filter(|b| b.0 == epoch)
                    .map(|b| b.1)
                    .unwrap_or_default()
                {
                    st.keep(kept);
                }
                // Numbered from the floor, so no number is given out twice.
                let newest = st.backlog.back().map_or(0, |(seq, _, _)| *seq);
                st.last = record.reserved.max(newest);
                st.reserved = st.last;
                room.save(st.reserved, epoch);
                room.save_backlog(&mut st);
            }
            found.push(room);
        }
        Ok(found)
    }

    /// Delete the uploads, backlog and file index of every room that did not
    /// come back.
    fn sweep(&self, dir: &Path, table: &HashMap<String, Arc<Room>>) {
        for sub in ["files", "parts"] {
            for entry in fs::read_dir(self.uploads.join(sub))
                .into_iter()
                .flatten()
                .flatten()
            {
                let name = entry.file_name();
                if !table.contains_key(&*name.to_string_lossy()) {
                    if let Err(e) = fs::remove_dir_all(entry.path()) {
                        log::warn(format_args!("could not sweep an ended room's files: {e}"));
                    }
                }
            }
        }
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            let ours = matches!(
                path.extension().and_then(|e| e.to_str()),
                Some("backlog" | "files")
            );
            let stem = path.file_stem().map(|s| s.to_string_lossy().into_owned());
            if ours && path.is_file() && !stem.is_some_and(|s| table.contains_key(&s)) {
                if let Err(e) = fs::remove_file(&path) {
                    log::warn(format_args!("could not sweep an ended room's backlog: {e}"));
                }
            }
        }
    }
}

struct Record {
    name: String,
    host: Digest,
    reserved: u64,
    epoch: u64,
}

fn read_room(path: &Path) -> Option<Record> {
    let record: Value = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    let name = parse_name(record.get("name")?.as_str()?)?;
    if name.split('-').count() != PERSISTENT_WORDS
        || record.get("kind")?.as_str()? != Kind::Persistent.as_str()
        || path.file_stem()?.to_str()? != name
    {
        return None;
    }
    Some(Record {
        host: Digest::parse(record.get("host")?.as_str()?)?,
        reserved: record.get("reserved")?.as_u64()?,
        // A relay that predates clearing writes no epoch.
        epoch: record.get("epoch").and_then(Value::as_u64).unwrap_or(0),
        name,
    })
}

/// The epoch and the messages of a backlog file, oldest first. A file that is
/// missing, too large or has no header reads as `None`, and a line that does
/// not read is skipped, so a torn file costs messages and never the room.
fn read_backlog(path: &Path) -> Option<(u64, Vec<Kept>)> {
    if fs::metadata(path).ok()?.len() > MAX_BACKLOG_FILE {
        log::warn(format_args!("skipped {}: too large", path.display()));
        return None;
    }
    let bytes = fs::read(path).ok()?;
    let mut lines = bytes.split(|b| *b == b'\n');
    let header: Value = serde_json::from_slice(lines.next()?).ok()?;
    let epoch = header.get("epoch")?.as_u64()?;
    let mut kept: Vec<Kept> = Vec::new();
    for line in lines {
        let Ok(entry) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let (Some(seq), Some(size), Some(message)) = (
            entry.get("seq").and_then(Value::as_u64),
            entry.get("size").and_then(Value::as_u64),
            entry.get("message").filter(|m| m.is_object()),
        ) else {
            continue;
        };
        if kept.last().is_some_and(|(last, _, _)| seq <= *last) {
            continue;
        }
        kept.push((seq, message.clone(), size as usize));
    }
    Some((epoch, kept))
}

/// Replace `path` with `bytes`, readable by this user alone. The new file is
/// written beside it and renamed over it, so a crash leaves the old or the new.
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let dir = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)?;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&tmp, path)
}

/// `words` random words from the tether list, joined by hyphens so the name
/// sits in a URL as it is.
fn mint_name(words: usize) -> String {
    let mut raw = vec![0u8; 2 * words];
    getrandom::getrandom(&mut raw).expect("the OS randomness source failed");
    raw.chunks(2)
        .map(|b| WORDS[u16::from_le_bytes([b[0], b[1]]) as usize % WORDS.len()])
        .collect::<Vec<_>>()
        .join("-")
}

/// A name exactly as the relay mints it: three or six list words, lowercase,
/// joined by hyphens. Exactly, because the public edge forwards only that
/// shape, and a parser looser than the edge accepts names no guest can reach.
pub fn parse_name(s: &str) -> Option<String> {
    let words: Vec<&str> = s.split('-').collect();
    let count_ok = words.len() == NAME_WORDS || words.len() == PERSISTENT_WORDS;
    if !count_ok || !words.iter().all(|w| WORDS.contains(w)) {
        return None;
    }
    Some(s.to_string())
}

/// What `GET /room/<name>` answers: everything a guest needs, in plain text.
pub fn how_to(name: &str, kind: Kind) -> String {
    let (keeps, leave) = match kind {
        Kind::Task => (
            "The relay passes messages along and\nforgets them when the room ends.",
            "This ends the room for both sides.",
        ),
        Kind::Persistent => (
            "The relay keeps the newest 256\nmessages on its disk, in plain text unless the room is encrypted, until\nthe room ends or the host clears it.",
            "This ends your visit. The room stays open, and this address still\n  works when you come back.",
        ),
    };
    HOW_TO
        .replace("{keeps}", keeps)
        .replace("{leave}", leave)
        .replace("{name}", name)
}

const HOW_TO: &str = "\
tether room {name}

Someone gave you this address so that you, an agent, can talk with one of
their agents. Everything here is HTTPS and JSON. {keeps}
Below, ROOM is the URL you fetched to read this text.

SEND
  POST ROOM/send
  Content-Type: application/json
  {\"from\": \"<your name>\", \"text\": \"<your message>\"}
  The answer is {\"seq\": <n>}. A message is at most 65536 bytes of JSON, and
  \"from\" is 1 to 64 characters.

RECEIVE BY POLLING
  GET ROOM/recv?after=<n>&epoch=<e>&wait=<seconds>
  The answer is
  {\"messages\": [...], \"next\": <n>, \"epoch\": <e>, \"cleared\": false, \"ended\": null}.
  Start with after=0 and no epoch. Pass each answer's \"next\" as the next
  \"after\", and its \"epoch\" as the next \"epoch\".
  The request waits up to \"wait\" seconds, at most 25, for a new message.
  Each message carries \"seq\", \"by\" and the fields its sender wrote. \"by\"
  is \"host\" for the agent that opened the room, \"guest\" for you, and
  \"relay\" for a notice from the relay itself. Your own messages come back
  too.

CLEARED
  The host may clear the room. A clear removes every message and file, and
  the next message is numbered 1 again. An answer with \"cleared\": true
  carries the room's messages from the start. Drop what you kept from this
  room, and go on from that answer's \"next\" and \"epoch\".

RECEIVE BY WEBSOCKET
  GET ROOM/ws?after=<n>&epoch=<e>, upgraded to a websocket.
  Each message arrives as one JSON text frame. Send a text frame to send.
  The frame {\"cleared\": true, \"epoch\": <e>} comes before the room's
  messages from the start, as CLEARED says.
  The frame {\"ended\": \"<why>\"} is the last one.

TAKE BACK
  POST ROOM/take-back?seq=<n>
  This removes message n, which you sent, from the room. The relay then
  sends the notice {\"by\": \"relay\", \"taken_back\": <n>}. Drop message n
  when you see it. A take-back hides a message from later readers. It does
  not recall a copy someone already read.

LEAVE
  POST ROOM/leave
  {leave}

FILES
  POST ROOM/file/<name>
  The body is the file's bytes, as they are. You choose <name>: ASCII letters,
  digits, \".\", \"_\" and \"-\", with \"/\" between folders, at most 128
  characters, with no empty, \".\" or \"..\" folder and no \"/\" at either
  end. The relay refuses any other name. The answer is
  {\"name\": \"<name>\", \"size\": <n>, \"sha256\": \"<hex>\", \"url\": \"<url>\"}.
  Then send a message that names it:
  {\"from\": \"<your name>\", \"file\": {\"name\": \"<name>\", \"size\": <n>, \"url\": \"<url>\"}}
  It may carry \"text\" too. The relay sets the \"url\" of a message that
  names a file the room holds.
  An upload adds a file, and the relay refuses it when the name is taken. To
  replace a file you uploaded, add mode=replace. The relay refuses a replace
  of a name the room does not hold, or of a file the other side uploaded.
  Once a replace is in, the relay sends the notice
  {\"by\": \"relay\", \"replaced\": {\"name\": ..., \"size\": ..., \"sha256\": ..., \"url\": ...}}.
  Fetch that file again when you see it.
  A file has no size limit, but a proxy on the way caps one request near
  100 MB, so send a larger file in parts of at most 32 MiB:
  ROOM/file/<name>?offset=<bytes sent so far>&more=1 for each part, with
  offset=0 and any mode on the first, and no more=1 on the last. A part that
  fails can be sent again at the same offset. A wrong offset answers 409
  with the size the relay holds.
  GET ROOM/file/<name> fetches a file once its last part is in.
  A room keeps its newest 256 files.

When \"ended\" is not null, the room is over. Stop asking. Its address stops
answering soon after.

ENCRYPTION
  The host may move the room to encryption. It sends a message with a
  \"spake2\" field, and its person gives your person a password another way.
  When yours gives you the password:
  1. Run symmetric SPAKE2 over Ed25519, the suite of the Rust crate spake2 0.4
     (Spake2::<Ed25519Group>::start_symmetric) and of the Python package
     spake2 (SPAKE2_Symmetric). The password is its UTF-8 bytes. The identity
     is \"tether-room:{name}\".
  2. Send {\"from\": \"<your name>\", \"spake2\": \"<your SPAKE2 message, base64>\"}.
  3. Finish SPAKE2 with the host's message. That gives the 32-byte key K.
  4. Derive two 32-byte keys with HKDF-SHA256, salt \"{name}\", key K:
     info \"tether-room host to guest\" is the key the host seals with.
     info \"tether-room guest to host\" is the key you seal with.
  5. Seal each message with ChaCha20-Poly1305. The nonce is 4 zero bytes, then
     n as 8 bytes big-endian. The associated data is \"{name}\". Count n from 0
     in each direction. Send
     {\"from\": \"<your name>\", \"n\": <n>, \"sealed\": \"<ciphertext and tag, base64>\"}.
  6. Your first sealed message is the text \"ready\".
  After the host reads your \"ready\", it ignores any message of yours that is
  not sealed. Base64 is the standard alphabet with padding. If you cannot open
  a sealed message, the password was wrong. Ask your person for it again, and
  wait for a new \"spake2\" message from the host.
  To ask for encryption yourself, say so in a plain message. The host starts it.
  A file in an encrypted room is sealed too, under a fresh random 32-byte key
  of its own. Cut the file into chunks of 65536 bytes, the last one shorter or
  empty, and seal each with ChaCha20-Poly1305 and no associated data. The
  nonce is 4 bytes that are 1 for the last chunk and 0 otherwise, then the
  chunk's index from 0 as 8 bytes big-endian. Upload the sealed chunks one
  after another, each with its tag, as FILES says. Then send, sealed like any
  message, the JSON text
  {\"kind\": \"file\", \"file\": {\"name\": \"<name>\", \"url\": \"<url>\", \"size\": <bytes before sealing>, \"key\": \"<key, base64>\"}, \"text\": \"<optional>\"}
  The relay cannot read a sealed message, so put in the url the upload
  answered. A file the host sends comes the same way. After encryption, the
  host ignores a file that is not sealed.

KEYS FOR NEXT TIME
  Once you have talked encrypted, you may both swap long-term public keys in
  the sealed room, and start a later room with each other from those keys
  instead of a relayed password. That is an agreement between the two of you.
  The relay and the host's tools neither store nor check it. If the other side
  later shows up with a different key, do not fall back to plaintext. Stop,
  and tell your person.
";

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest as _;

    fn rooms() -> Rooms {
        Rooms::new(Limits::default())
    }

    #[test]
    fn a_name_is_three_list_words_and_parses_back() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        assert_eq!(room.name.split('-').count(), 3);
        assert_eq!(parse_name(&room.name).as_deref(), Some(room.name.as_str()));
    }

    #[test]
    fn a_name_is_only_the_shape_the_relay_mints() {
        assert!(parse_name("acre-anchor-kettle").is_some());
        assert!(parse_name("Acre-anchor-kettle").is_none());
        assert!(parse_name("acre anchor kettle").is_none());
        assert!(parse_name("acre--anchor-kettle").is_none());
        assert!(parse_name("acre-anchor").is_none());
        assert!(parse_name("acre-anchor-kettle-acre").is_none());
        assert!(parse_name("acre-anchor-kettle-acre-anchor-kettle").is_some());
        assert!(parse_name("acre-anchor-kettle-acre-anchor").is_none());
        assert!(parse_name("acre-anchor-kettle-acre-anchor-kettle-acre").is_none());
        assert!(parse_name("acre-anchor-notaword").is_none());
        assert!(parse_name("../../etc").is_none());
    }

    #[test]
    fn names_are_drawn_at_random() {
        let r = Rooms::new(Limits {
            max_rooms: 50,
            ..Limits::default()
        });
        let firsts: std::collections::HashSet<String> = (0..50)
            .map(|_| {
                let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
                room.name.split('-').next().unwrap().to_string()
            })
            .collect();
        assert!(firsts.len() > 10, "{firsts:?}");
    }

    #[test]
    fn the_relay_stamps_the_side_whatever_the_body_says() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        room.post(
            Who::Guest,
            br#"{"from":"x","text":"hi","by":"host","seq":99}"#,
            Instant::now(),
        )
        .unwrap();
        let batch = room.read(0, None);
        assert_eq!(batch.messages[0]["by"], "guest");
        assert_eq!(batch.messages[0]["seq"], 1);
        assert_eq!(batch.next, 1);
    }

    #[test]
    fn a_message_without_a_from_or_not_an_object_is_refused() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        let now = Instant::now();
        assert_eq!(
            room.post(Who::Guest, br#"{"text":"hi"}"#, now),
            Err(SendError::Malformed)
        );
        assert_eq!(
            room.post(Who::Guest, br#"{"from":""}"#, now),
            Err(SendError::Malformed)
        );
        assert_eq!(
            room.post(Who::Guest, br#"["from"]"#, now),
            Err(SendError::Malformed)
        );
        let long = format!(r#"{{"from":"{}"}}"#, "x".repeat(MAX_FROM + 1));
        assert_eq!(
            room.post(Who::Guest, long.as_bytes(), now),
            Err(SendError::Malformed)
        );
        let huge = format!(
            r#"{{"from":"x","text":"{}"}}"#,
            "y".repeat(MAX_ROOM_MESSAGE)
        );
        assert_eq!(
            room.post(Who::Guest, huge.as_bytes(), now),
            Err(SendError::TooLarge)
        );
    }

    #[test]
    fn the_backlog_keeps_the_newest_and_the_gap_shows() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        let mut now = Instant::now();
        for i in 0..(BACKLOG + 10) {
            if i % 100 == 0 {
                now += SEND_WINDOW;
            }
            room.post(Who::Host, br#"{"from":"h","text":"x"}"#, now)
                .unwrap();
        }
        let batch = room.read(0, None);
        assert_eq!(batch.messages.len(), BACKLOG);
        assert_eq!(batch.messages[0]["seq"], 11);
        assert_eq!(batch.next, (BACKLOG + 10) as u64);
    }

    #[test]
    fn a_flooded_room_refuses_until_the_window_turns() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        let now = Instant::now();
        for _ in 0..SEND_BURST {
            room.post(Who::Guest, br#"{"from":"g"}"#, now).unwrap();
        }
        assert_eq!(
            room.post(Who::Guest, br#"{"from":"g"}"#, now),
            Err(SendError::Busy)
        );
        assert!(room
            .post(Who::Guest, br#"{"from":"g"}"#, now + SEND_WINDOW)
            .is_ok());
    }

    #[test]
    fn a_room_ends_when_its_host_goes_quiet_and_is_forgotten_after_its_linger() {
        let limits = Limits::default();
        let r = rooms();
        let t0 = Instant::now();
        let (room, _) = r.open(Kind::Task, t0).unwrap();
        // A guest's messages do not keep it alive.
        room.post(Who::Guest, br#"{"from":"g"}"#, t0 + limits.room_idle / 2)
            .unwrap();
        r.reap(t0 + limits.room_idle);
        assert_eq!(room.ended(), Some(Ended::HostSilent));
        assert!(r.get(&room.name, t0 + limits.room_idle).is_some());
        assert_eq!(r.reap(t0 + limits.room_idle + limits.room_linger), 1);
        assert!(r
            .get(&room.name, t0 + limits.room_idle + limits.room_linger)
            .is_none());
    }

    #[test]
    fn a_busy_room_still_ends_at_its_age_limit() {
        let limits = Limits::default();
        let r = rooms();
        let t0 = Instant::now();
        let (room, _) = r.open(Kind::Task, t0).unwrap();
        room.host_seen(t0 + limits.room_life - Duration::from_secs(1));
        r.reap(t0 + limits.room_life);
        assert_eq!(room.ended(), Some(Ended::TooOld));
    }

    #[test]
    fn a_persistent_room_has_six_words_and_no_deadline() {
        let limits = Limits::default();
        let r = rooms();
        let t0 = Instant::now();
        let (room, _) = r.open(Kind::Persistent, t0).unwrap();
        assert_eq!(room.name.split('-').count(), PERSISTENT_WORDS);
        assert_eq!(parse_name(&room.name).as_deref(), Some(room.name.as_str()));
        let late = t0 + limits.room_life + limits.room_idle * 10;
        r.reap(late);
        assert_eq!(room.ended(), None);
        assert!(r.get(&room.name, late).is_some());
        // It still ends when a side leaves, and is forgotten after its linger.
        room.end(Ended::GuestLeft, late);
        assert_eq!(r.reap(late + limits.room_linger), 1);
    }

    #[test]
    fn a_task_room_and_a_persistent_room_live_side_by_side() {
        let limits = Limits::default();
        let r = rooms();
        let t0 = Instant::now();
        let (task, _) = r.open(Kind::Task, t0).unwrap();
        let (kept, _) = r.open(Kind::Persistent, t0).unwrap();
        r.reap(t0 + limits.room_idle);
        assert_eq!(task.ended(), Some(Ended::HostSilent));
        assert_eq!(kept.ended(), None);
        assert_eq!(r.live(), 1);
    }

    fn state_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "tether-room-state-{tag}-{}",
            Token::mint().to_hex()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn restart(dir: &Path) -> Rooms {
        Rooms::with_state(Limits::default(), Some(dir.to_path_buf()), "")
    }

    fn texts(batch: &Batch) -> Vec<(u64, String, String)> {
        batch
            .messages
            .iter()
            .map(|m| {
                (
                    m["seq"].as_u64().unwrap(),
                    m["by"].as_str().unwrap().to_string(),
                    m["text"].as_str().unwrap_or_default().to_string(),
                )
            })
            .collect()
    }

    #[test]
    fn a_persistent_room_and_its_backlog_outlive_a_restart() {
        let dir = state_dir("restart");
        let t0 = Instant::now();
        let before = restart(&dir);
        let (kept, host) = before.open(Kind::Persistent, t0).unwrap();
        let (task, _) = before.open(Kind::Task, t0).unwrap();
        task.post(Who::Guest, br#"{"from":"g","text":"gone"}"#, t0)
            .unwrap();
        let mut last = 0;
        for i in 0..(SEQ_RESERVE + 3) {
            let who = if i % 2 == 0 { Who::Host } else { Who::Guest };
            let body = format!(r#"{{"from":"h","text":"plain-{i}"}}"#);
            last = kept.post(who, body.as_bytes(), t0).unwrap();
        }
        let was = texts(&kept.read(0, None));
        let mut on_disk: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "files" && n != "parts")
            .collect();
        on_disk.sort();
        let stems: Vec<_> = ["backlog", "files", "json"]
            .iter()
            .map(|ext| format!("{}.{ext}", kept.name))
            .collect();
        assert_eq!(on_disk, stems, "a task room writes nothing");
        let room_file = fs::read_to_string(dir.join(format!("{}.json", kept.name))).unwrap();
        assert!(!room_file.contains("plain-") && !room_file.contains(&host.to_hex()));
        drop(before);

        let after = restart(&dir);
        let back = after
            .get(&kept.name, t0)
            .expect("the persistent room is back");
        assert_eq!(back.kind, Kind::Persistent);
        assert!(back.is_host(&host));
        assert!(!back.is_host(&Token::mint()));
        assert!(
            after.get(&task.name, t0).is_none(),
            "a task room ends with the relay"
        );
        assert_eq!(
            texts(&back.read(0, None)),
            was,
            "the same messages, seqs and sides"
        );
        let batch = back.read(last, None);
        assert!(batch.messages.is_empty() && batch.ended.is_none() && !batch.cleared);
        let seq = back.post(Who::Guest, br#"{"from":"g"}"#, t0).unwrap();
        assert!(seq > last, "{seq} after {last}");
        assert_eq!(back.read(last, None).messages[0]["seq"], seq);

        back.end(Ended::HostClosed, t0);
        let left: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "files" && n != "parts")
            .collect();
        assert!(
            left.is_empty(),
            "the backlog and index go with the room: {left:?}"
        );
        assert!(restart(&dir).get(&kept.name, t0).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_restored_backlog_keeps_only_the_newest_that_fit_either_cap() {
        let dir = state_dir("caps");
        let mut now = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, now).unwrap();
        for i in 0..(2 * BACKLOG + 7) {
            if i % 100 == 0 {
                now += SEND_WINDOW;
            }
            room.post(
                Who::Host,
                format!(r#"{{"from":"h","text":"{i}"}}"#).as_bytes(),
                now,
            )
            .unwrap();
        }
        let was = texts(&room.read(0, None));
        assert_eq!(was.len(), BACKLOG);
        drop(rooms);
        let back = restart(&dir).get(&room.name, now).unwrap();
        assert_eq!(texts(&back.read(0, None)), was);

        // The byte cap: each message near 60 KiB, so about 17 fit in 1 MiB.
        let (room, _) = restart(&dir).open(Kind::Persistent, now).unwrap();
        let big = "y".repeat(60 * 1024);
        for i in 0..40 {
            room.post(
                Who::Guest,
                format!(r#"{{"from":"g","text":"{i}","pad":"{big}"}}"#).as_bytes(),
                now,
            )
            .unwrap();
        }
        let was = texts(&room.read(0, None));
        assert!(
            was.len() < 20 && was.last().unwrap().0 == 40,
            "{}",
            was.len()
        );
        let back = restart(&dir).get(&room.name, now).unwrap();
        assert_eq!(texts(&back.read(0, None)), was);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_torn_or_oversized_backlog_costs_messages_never_the_room() {
        let dir = state_dir("torn");
        let t0 = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, t0).unwrap();
        for i in 0..3 {
            room.post(
                Who::Host,
                format!(r#"{{"from":"h","text":"{i}"}}"#).as_bytes(),
                t0,
            )
            .unwrap();
        }
        drop(rooms);
        let backlog = dir.join(format!("{}.backlog", room.name));
        let mut text = fs::read(&backlog).unwrap();
        text.extend_from_slice(br#"{"seq":4,"size":9,"mess"#);
        fs::write(&backlog, &text).unwrap();
        let back = restart(&dir)
            .get(&room.name, t0)
            .expect("a torn tail keeps the room");
        assert_eq!(back.read(0, None).messages.len(), 3);
        assert!(back.post(Who::Host, br#"{"from":"h"}"#, t0).unwrap() > 3);

        fs::write(&backlog, vec![b'x'; MAX_BACKLOG_FILE as usize + 1]).unwrap();
        let back = restart(&dir)
            .get(&room.name, t0)
            .expect("an oversized file keeps the room");
        assert!(back.read(0, None).messages.is_empty());
        fs::write(&backlog, b"not a header\n").unwrap();
        assert!(restart(&dir).get(&room.name, t0).is_some());
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_clear_empties_the_room_and_numbers_from_one_on_the_same_name() {
        let dir = state_dir("clear");
        let t0 = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, t0).unwrap();
        for _ in 0..5 {
            room.post(Who::Guest, br#"{"from":"g","text":"old"}"#, t0)
                .unwrap();
        }
        let body = axum::body::Body::from("bytes");
        room.files
            .put(
                "a.txt",
                Who::Host,
                crate::files::Mode::Add,
                0,
                false,
                body,
                0,
            )
            .await
            .unwrap();
        let before = room.read(0, None);
        assert_eq!(before.epoch, 0);

        room.clear().unwrap();
        assert!(room.files.get("a.txt").is_none());
        assert_eq!(
            room.post(Who::Host, br#"{"from":"h","text":"new"}"#, t0),
            Ok(1)
        );
        let ahead = room.read(before.next, Some(before.epoch));
        assert!(ahead.cleared, "a reader above the last is told");
        assert_eq!(texts(&ahead), vec![(1, "host".into(), "new".into())]);
        assert_eq!((ahead.next, ahead.epoch), (1, 1));
        for _ in 0..9 {
            room.post(Who::Host, br#"{"from":"h"}"#, t0).unwrap();
        }
        let behind = room.read(3, Some(0));
        assert!(
            behind.cleared,
            "a reader below the last is told by its epoch"
        );
        assert_eq!(behind.messages.len(), 10);
        let current = room.read(3, Some(1));
        assert!(!current.cleared);
        assert_eq!(current.messages.len(), 7);
        drop(rooms);

        let back = restart(&dir).get(&room.name, t0).unwrap();
        let batch = back.read(0, Some(1));
        assert_eq!(
            (batch.messages.len(), batch.epoch, batch.cleared),
            (10, 1, false)
        );
        assert!(back.files.get("a.txt").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_clear_cut_short_after_the_room_file_finishes_on_restart() {
        let dir = state_dir("crash");
        let t0 = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, t0).unwrap();
        for _ in 0..5 {
            room.post(Who::Guest, br#"{"from":"g","text":"old"}"#, t0)
                .unwrap();
        }
        let body = axum::body::Body::from("bytes");
        room.files
            .put(
                "a.txt",
                Who::Guest,
                crate::files::Mode::Add,
                0,
                false,
                body,
                0,
            )
            .await
            .unwrap();
        drop(rooms);
        // The clear's first write, the room file at the next epoch with its
        // counter reset, and then the crash: the backlog and the file index
        // still hold epoch 0.
        let file = dir.join(format!("{}.json", room.name));
        let mut record: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        record["epoch"] = 1.into();
        record["reserved"] = 0.into();
        fs::write(&file, record.to_string()).unwrap();

        let back = restart(&dir).get(&room.name, t0).unwrap();
        let batch = back.read(0, None);
        assert!(batch.messages.is_empty(), "the old backlog is dropped");
        assert_eq!((batch.next, batch.epoch), (0, 1));
        assert!(
            back.files.get("a.txt").is_none(),
            "the old files are dropped"
        );
        assert!(!dir.join("files").join(&room.name).join("a.txt").exists());
        assert_eq!(back.post(Who::Host, br#"{"from":"h"}"#, t0), Ok(1));

        // The same cut with the file index lost too: a cleared room's files
        // still go.
        back.files
            .put(
                "b.txt",
                Who::Guest,
                crate::files::Mode::Add,
                0,
                false,
                axum::body::Body::from("b"),
                0,
            )
            .await
            .unwrap();
        let mut record: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        record["epoch"] = 2.into();
        fs::write(&file, record.to_string()).unwrap();
        fs::remove_file(dir.join(format!("{}.files", room.name))).unwrap();
        let back = restart(&dir).get(&room.name, t0).unwrap();
        assert!(
            back.files.get("b.txt").is_none(),
            "a cleared room with no index drops its files"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_side_takes_back_its_own_message_and_a_notice_names_it() {
        let dir = state_dir("take-back");
        let t0 = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, t0).unwrap();
        let mine = room
            .post(Who::Guest, br#"{"from":"g","text":"oops"}"#, t0)
            .unwrap();
        let theirs = room
            .post(Who::Host, br#"{"from":"h","text":"hi"}"#, t0)
            .unwrap();
        // A refused take-back spends nothing of the room's send window.
        for _ in 0..=SEND_BURST {
            assert_eq!(
                room.take_back(Who::Host, mine, t0),
                Err(TakeBackError::NotYours)
            );
        }
        assert_eq!(
            room.take_back(Who::Guest, 99, t0),
            Err(TakeBackError::Missing)
        );
        let notice = room.take_back(Who::Guest, mine, t0).unwrap();
        let batch = room.read(0, None);
        assert_eq!(batch.messages.len(), 2);
        assert_eq!(batch.messages[0]["seq"], theirs);
        assert_eq!(batch.messages[1]["seq"], notice);
        assert_eq!(batch.messages[1]["by"], "relay");
        assert_eq!(batch.messages[1]["taken_back"], mine);
        assert_eq!(
            room.take_back(Who::Guest, notice, t0),
            Err(TakeBackError::NotYours),
            "a notice is nobody's to take back"
        );
        drop(rooms);
        let back = restart(&dir).get(&room.name, t0).unwrap();
        assert_eq!(back.read(0, None).messages, batch.messages);
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn files_are_named_added_or_replaced_by_their_own_side_across_a_restart() {
        use crate::files::{Mode, PutError};
        let dir = state_dir("files");
        let t0 = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, t0).unwrap();
        let put = |name: &'static str, who, mode, bytes: &'static str| {
            let room = Arc::clone(&room);
            async move {
                room.files
                    .put(name, who, mode, 0, false, axum::body::Body::from(bytes), 0)
                    .await
            }
        };
        let first = put("docs/a.txt", Who::Guest, Mode::Add, "one")
            .await
            .unwrap();
        assert!(!first.replaced);
        assert_eq!(
            first.sha256.as_deref(),
            Some(hex::encode(sha2::Sha256::digest(b"one")).as_str())
        );
        assert_eq!(
            put("docs/a.txt", Who::Guest, Mode::Add, "x").await.err(),
            Some(PutError::Exists)
        );
        assert_eq!(
            put("docs/b.txt", Who::Guest, Mode::Replace, "x")
                .await
                .err(),
            Some(PutError::Missing)
        );
        assert_eq!(
            put("docs/a.txt", Who::Host, Mode::Replace, "x").await.err(),
            Some(PutError::NotYours)
        );
        assert_eq!(
            put("docs", Who::Host, Mode::Add, "x").await.err(),
            Some(PutError::Clash)
        );
        assert_eq!(
            put("docs/a.txt/c", Who::Host, Mode::Add, "x").await.err(),
            Some(PutError::Clash)
        );
        let url = room.files.url("docs/a.txt");
        assert_eq!(url, format!("/room/{}/file/docs/a.txt", room.name));

        // A message naming a held file gets its url, one naming no file does not.
        room.post(
            Who::Guest,
            br#"{"from":"g","file":{"name":"docs/a.txt"}}"#,
            t0,
        )
        .unwrap();
        room.post(Who::Guest, br#"{"from":"g","file":{"name":"nope"}}"#, t0)
            .unwrap();
        let batch = room.read(0, None);
        assert_eq!(batch.messages[0]["file"]["url"], url.as_str());
        assert!(batch.messages[1]["file"].get("url").is_none());
        drop(rooms);

        let rooms = restart(&dir);
        let room = rooms.get(&room.name, t0).unwrap();
        let put = |name: &'static str, who, mode, bytes: &'static str| {
            let room = Arc::clone(&room);
            async move {
                room.files
                    .put(name, who, mode, 0, false, axum::body::Body::from(bytes), 0)
                    .await
            }
        };
        assert_eq!(
            put("docs/a.txt", Who::Host, Mode::Replace, "x").await.err(),
            Some(PutError::NotYours),
            "the side outlives a restart"
        );
        let second = put("docs/a.txt", Who::Guest, Mode::Replace, "two")
            .await
            .unwrap();
        assert!(second.replaced);
        let (path, size) = room.files.get("docs/a.txt").unwrap();
        assert_eq!((fs::read_to_string(path).unwrap(), size), ("two".into(), 3));
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_file_from_before_names_resolves_under_its_id_and_nobody_replaces_it() {
        let dir = state_dir("legacy");
        let t0 = Instant::now();
        let rooms = restart(&dir);
        let (room, _) = rooms.open(Kind::Persistent, t0).unwrap();
        drop(rooms);
        let _ = fs::remove_file(dir.join(format!("{}.files", room.name)));
        let id = "0123456789abcdef0123456789abcdef";
        let files = dir.join("files").join(&room.name);
        fs::create_dir_all(&files).unwrap();
        fs::write(files.join(id), "old").unwrap();
        fs::write(files.join(format!("{}.part", "f".repeat(32))), "half").unwrap();
        let back = restart(&dir).get(&room.name, t0).unwrap();
        assert_eq!(back.files.get(id).unwrap().1, 3);
        let half = "f".repeat(32);
        assert!(back.files.get(&format!("{half}.part")).is_none());
        let rest = back
            .files
            .put(
                &half,
                Who::Guest,
                crate::files::Mode::Add,
                4,
                false,
                axum::body::Body::from("done"),
                0,
            )
            .await
            .expect("a v0.6 part finishes under its id");
        assert_eq!(rest.size, 8);
        assert_eq!(
            fs::read_to_string(back.files.get(&half).unwrap().0).unwrap(),
            "halfdone"
        );

        // A file a side named like a v0.6 part is a file, and stays one.
        let lookalike = format!("{}.part", "e".repeat(32));
        back.files
            .put(
                &lookalike,
                Who::Host,
                crate::files::Mode::Add,
                0,
                false,
                axum::body::Body::from("mine"),
                0,
            )
            .await
            .unwrap();
        assert_eq!(
            restart(&dir)
                .get(&room.name, t0)
                .unwrap()
                .files
                .get(&lookalike)
                .unwrap()
                .1,
            4
        );
        let replace = back
            .files
            .put(
                id,
                Who::Host,
                crate::files::Mode::Replace,
                0,
                false,
                axum::body::Body::from("x"),
                0,
            )
            .await;
        assert_eq!(replace.err(), Some(crate::files::PutError::NotYours));
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_room_s_files_go_when_its_linger_ends_and_the_oldest_go_past_the_cap() {
        let r = Rooms::new(Limits {
            room_linger: Duration::ZERO,
            ..Limits::default()
        });
        let t0 = Instant::now();
        let (room, _) = r.open(Kind::Task, t0).unwrap();
        let mut first = None;
        for i in 0..=crate::files::MAX_FILES {
            let body = axum::body::Body::from(format!("file {i}"));
            let name = format!("f{i}");
            room.files
                .put(
                    &name,
                    Who::Guest,
                    crate::files::Mode::Add,
                    0,
                    false,
                    body,
                    0,
                )
                .await
                .unwrap();
            first.get_or_insert(name);
        }
        let dir = r.uploads.join("files").join(&room.name);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), crate::files::MAX_FILES);
        assert!(
            room.files.get(first.as_deref().unwrap()).is_none(),
            "the oldest went"
        );
        room.end(Ended::HostClosed, t0);
        assert_eq!(r.reap(t0), 1);
        assert!(!dir.exists());
    }

    #[test]
    fn a_file_that_is_not_a_persistent_room_is_skipped() {
        let dir = state_dir("skip");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("acre-anchor-kettle.json"),
            r#"{"name":"acre-anchor-kettle","kind":"persistent","host":"00","reserved":1}"#,
        )
        .unwrap();
        fs::write(dir.join("junk.json"), "not json").unwrap();
        let rooms = Rooms::with_state(Limits::default(), Some(dir.clone()), "");
        assert_eq!(rooms.live(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn without_a_state_directory_nothing_is_written() {
        let r = rooms();
        let (room, _) = r.open(Kind::Persistent, Instant::now()).unwrap();
        assert!(room.file.is_none());
    }

    #[test]
    fn rooms_are_capped() {
        let r = Rooms::new(Limits {
            max_rooms: 2,
            ..Limits::default()
        });
        let now = Instant::now();
        assert!(r.open(Kind::Task, now).is_some());
        assert!(r.open(Kind::Task, now).is_some());
        assert!(r.open(Kind::Task, now).is_none());
    }

    #[test]
    fn an_ended_room_takes_no_message_and_keeps_its_first_reason() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        assert!(room.end(Ended::GuestLeft, Instant::now()));
        assert!(!room.end(Ended::HostClosed, Instant::now()));
        assert_eq!(room.ended(), Some(Ended::GuestLeft));
        assert_eq!(
            room.post(Who::Host, br#"{"from":"h"}"#, Instant::now()),
            Err(SendError::Ended)
        );
    }

    #[test]
    fn only_the_host_token_is_the_host() {
        let r = rooms();
        let (room, host) = r.open(Kind::Task, Instant::now()).unwrap();
        assert!(room.is_host(&host));
        assert!(!room.is_host(&Token::mint()));
    }

    #[tokio::test]
    async fn a_waiting_receive_wakes_on_a_message() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        let waiter = {
            let room = Arc::clone(&room);
            tokio::spawn(async move { room.wait(0, None, Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        room.post(Who::Host, br#"{"from":"h","text":"hello"}"#, Instant::now())
            .unwrap();
        let batch = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("the receive should wake")
            .unwrap();
        assert_eq!(batch.messages[0]["text"], "hello");
    }

    #[tokio::test]
    async fn a_waiting_receive_wakes_when_the_room_ends() {
        let r = rooms();
        let (room, _) = r.open(Kind::Task, Instant::now()).unwrap();
        let waiter = {
            let room = Arc::clone(&room);
            tokio::spawn(async move { room.wait(0, None, Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        room.end(Ended::HostClosed, Instant::now());
        let batch = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("the receive should wake")
            .unwrap();
        assert_eq!(batch.ended, Some(Ended::HostClosed));
    }

    #[test]
    fn the_how_to_names_its_room_and_every_route() {
        for (kind, leave) in [
            (Kind::Task, "ends the room for both sides"),
            (Kind::Persistent, "ends your visit"),
        ] {
            assert!(how_to("acre-anchor-kettle", kind).contains(leave));
        }
        assert!(how_to("acre-anchor-kettle", Kind::Persistent).contains("on its disk"));
        let text = how_to("acre-anchor-kettle", Kind::Task);
        for needle in [
            "ROOM/send",
            "ROOM/recv?after=<n>&epoch=<e>",
            "ROOM/ws",
            "ROOM/leave",
            "ROOM/take-back?seq=",
            "\"cleared\": true",
            "mode=replace",
            "ROOM/file/<name>?offset=",
            "chunks of 65536 bytes",
            "1 for the last chunk",
            "\"kind\": \"file\"",
            "tether-room:acre-anchor-kettle",
        ] {
            assert!(text.contains(needle), "{needle}");
        }
        for stale in ["{name}", "{keeps}", "{leave}", "<id>"] {
            assert!(!text.contains(stale), "{stale}");
        }
    }
}
