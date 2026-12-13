use std::sync::Weak;

use futures::channel::{mpsc, oneshot};
use futures::StreamExt;
use hashbrown::HashMap;
use hashlink::LinkedHashSet;
use ignore_result::Ignore;
use tracing::error;

use super::depot::Depot;
use super::event::WatcherEvent;
use super::request::{Operation, Request, SessionOperation};
use super::types::{EventType, SessionState, WatchMode, WatchedEvent};
use crate::proto::{ErrorCode, OpCode, SetWatchesRequest};
use crate::util::{Ref, ShrinkSparse, ToRef};

const SET_WATCHES_MAX_BYTES: usize = 128 * 1024;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub struct WatcherId(u64);

impl WatcherId {
    pub fn new(id: u64) -> Self {
        WatcherId(id)
    }
}

#[derive(Debug)]
pub enum WatchReceiver {
    None,
    Oneshot(OneshotReceiver),
    Persistent(PersistentReceiver),
}

impl WatchReceiver {
    pub fn is_none(&self) -> bool {
        matches!(self, WatchReceiver::None)
    }
}

#[derive(Debug)]
struct Unwatcher {
    id: WatcherId,
    unwatch: Weak<mpsc::UnboundedSender<Request>>,
}

impl Unwatcher {
    fn new(id: WatcherId, unwatch: Weak<mpsc::UnboundedSender<Request>>) -> Self {
        Self { id, unwatch }
    }

    fn into_parts(self) -> (WatcherId, Weak<mpsc::UnboundedSender<Request>>) {
        unsafe {
            let id = self.id;
            let unwatch = std::ptr::read(&self.unwatch);
            std::mem::forget(self);
            (id, unwatch)
        }
    }

    fn discard(self) {
        self.into_parts();
    }
}

impl Drop for Unwatcher {
    fn drop(&mut self) {
        if let Some(unwatch) = self.unwatch.upgrade() {
            unwatch.unbounded_send(Request::RemoveWatcher { id: self.id }).ignore();
        }
    }
}

#[derive(Debug)]
pub struct OneshotReceiver {
    unwatcher: Unwatcher,
    receiver: Option<oneshot::Receiver<WatchedEvent>>,
}

impl OneshotReceiver {
    pub fn new(
        id: WatcherId,
        receiver: oneshot::Receiver<WatchedEvent>,
        unwatch: Weak<mpsc::UnboundedSender<Request>>,
    ) -> Self {
        OneshotReceiver { unwatcher: Unwatcher::new(id, unwatch), receiver: Some(receiver) }
    }

    pub async fn recv(mut self) -> WatchedEvent {
        let receiver = self.receiver.take().unwrap();
        // The sender is dropped without an event only if the session task is gone.
        let event = receiver.await.unwrap_or_else(|_| WatchedEvent::new_session(SessionState::Closed));
        self.unwatcher.discard();
        event
    }
}

#[derive(Debug)]
pub struct PersistentReceiver {
    // `_unwatcher` is only read through `Drop`, which unregisters the watch.
    _unwatcher: Unwatcher,
    receiver: mpsc::UnboundedReceiver<WatchedEvent>,
    terminated: bool,
}

impl PersistentReceiver {
    pub fn new(
        id: WatcherId,
        receiver: mpsc::UnboundedReceiver<WatchedEvent>,
        unwatch: Weak<mpsc::UnboundedSender<Request>>,
    ) -> Self {
        PersistentReceiver { _unwatcher: Unwatcher::new(id, unwatch), receiver, terminated: false }
    }

    pub async fn recv(&mut self) -> WatchedEvent {
        if self.terminated {
            return std::future::pending().await;
        }
        // The sender is dropped without a terminal event only if the session task is gone.
        let event = self.receiver.next().await.unwrap_or_else(|| WatchedEvent::new_session(SessionState::Closed));
        self.terminated = event.session_state.is_terminated();
        event
    }
}

enum WatchSender {
    Oneshot(oneshot::Sender<WatchedEvent>),
    Persistent(mpsc::UnboundedSender<WatchedEvent>),
}

impl WatchSender {
    fn into_oneshot(self) -> oneshot::Sender<WatchedEvent> {
        if let WatchSender::Oneshot(sender) = self {
            sender
        } else {
            unreachable!("not oneshot sender")
        }
    }

    fn get_persistent(&self) -> &mpsc::UnboundedSender<WatchedEvent> {
        if let WatchSender::Persistent(sender) = self {
            sender
        } else {
            unreachable!("not persistent sender")
        }
    }
}

struct Watch {
    // Keyed by id so that removing one of many watchers on a path is O(1).
    watchers: HashMap<WatcherId, Watcher>,
}

impl Watch {
    fn new() -> Self {
        Watch { watchers: HashMap::new() }
    }

    fn is_empty(&self) -> bool {
        self.watchers.is_empty()
    }

    fn should_cache(&self) -> bool {
        self.watchers.capacity() <= 0x10
    }

    fn iter(&self) -> hashbrown::hash_map::Values<'_, WatcherId, Watcher> {
        self.watchers.values()
    }

    fn has_mode(&self, mode: WatchMode) -> bool {
        self.watchers.values().any(|watch| watch.kind.into_remove_mode() == mode)
    }

    fn remove_watcher(&mut self, id: WatcherId) -> Option<Watcher> {
        self.watchers.remove(&id)
    }

    fn send(&mut self, event: &WatcherEvent, watching_paths: &mut HashMap<WatcherId, &'static str>) {
        let fired = self.watchers.extract_if(|_, watcher| {
            if !watcher.interest(event) {
                return false;
            }
            match &watcher.sender {
                WatchSender::Oneshot(_) => true,
                WatchSender::Persistent(sender) => {
                    sender.unbounded_send(event.to_value()).ignore();
                    false
                },
            }
        });
        for (id, watcher) in fired {
            watching_paths.remove(&id);
            let sender = watcher.sender.into_oneshot();
            sender.send(event.to_value()).ignore();
        }
    }

    fn add(&mut self, watcher: Watcher) {
        self.watchers.insert(watcher.id, watcher);
    }
}

pub struct WatchManager {
    next_watcher_id: u64,
    watches: HashMap<String, Watch>,
    watching_paths: HashMap<WatcherId, &'static str>,

    // Usually, oneshot watches are repeated on same paths.
    cached_paths: LinkedHashSet<String>,
    cached_watches: Vec<Watch>,

    requester: Weak<mpsc::UnboundedSender<Request>>,
}

/// Maximum number of paths kept in `cached_paths` for reuse.
const CACHED_PATHS_MAX: usize = 1000;

/// Maximum number of emptied watches kept in `cached_watches` for reuse.
const CACHED_WATCHES_MAX: usize = 1000;

impl WatchManager {
    pub fn new(requester: Weak<mpsc::UnboundedSender<Request>>) -> Self {
        WatchManager {
            cached_paths: LinkedHashSet::with_capacity(CACHED_PATHS_MAX),
            cached_watches: Vec::with_capacity(100),

            next_watcher_id: 1,
            watches: HashMap::with_capacity(20),
            watching_paths: HashMap::with_capacity(20),

            requester,
        }
    }

    fn new_watcher_id(&mut self) -> WatcherId {
        let id = self.next_watcher_id;
        self.next_watcher_id = id + 1;
        WatcherId::new(id)
    }

    fn add_watch(&mut self, path: &str, watcher: Watcher) {
        let watcher_id = watcher.id;
        if let Some((path, watch)) = self.watches.get_key_value_mut(path) {
            let watch_path = unsafe { std::mem::transmute::<&str, &'_ str>(path) };
            self.watching_paths.insert(watcher_id, watch_path);
            watch.add(watcher);
            return;
        }
        let path = self.cached_paths.take(path).unwrap_or_else(|| String::from(path));
        let watch_path = unsafe { std::mem::transmute::<&str, &'_ str>(path.as_str()) };
        self.watching_paths.insert(watcher_id, watch_path);
        let mut watch = self.cached_watches.pop().unwrap_or_else(Watch::new);
        watch.add(watcher);
        self.watches.insert(path, watch);
    }

    fn add_oneshot_watch(&mut self, path: &str, kind: WatcherKind) -> OneshotReceiver {
        let id = self.new_watcher_id();
        let (sender, receiver) = oneshot::channel();
        let watcher = Watcher { id, kind, sender: WatchSender::Oneshot(sender) };
        self.add_watch(path, watcher);
        OneshotReceiver::new(id, receiver, self.requester.clone())
    }

    fn add_persistent_watch(&mut self, path: &str, kind: WatcherKind) -> PersistentReceiver {
        let id = self.new_watcher_id();
        let (sender, receiver) = mpsc::unbounded();
        let watcher = Watcher { id, kind, sender: WatchSender::Persistent(sender) };
        self.add_watch(path, watcher);
        PersistentReceiver::new(id, receiver, self.requester.clone())
    }

    fn add_data_watch(&mut self, path: &str) -> OneshotReceiver {
        self.add_oneshot_watch(path, WatcherKind::Data)
    }

    fn add_exist_watch(&mut self, path: &str) -> OneshotReceiver {
        self.add_oneshot_watch(path, WatcherKind::Exist)
    }

    fn add_child_watch(&mut self, path: &str) -> OneshotReceiver {
        self.add_oneshot_watch(path, WatcherKind::Child)
    }

    pub fn create_watcher(
        &mut self,
        path: &str,
        watch_mode: WatchMode,
        op_code: OpCode,
        rc: ErrorCode,
    ) -> WatchReceiver {
        if rc != ErrorCode::Ok {
            if rc == ErrorCode::NoNode && op_code == OpCode::Exists {
                return WatchReceiver::Oneshot(self.add_exist_watch(path));
            }
            return WatchReceiver::None;
        }
        if op_code == OpCode::GetData || op_code == OpCode::Exists {
            return WatchReceiver::Oneshot(self.add_data_watch(path));
        } else if op_code == OpCode::GetChildren || op_code == OpCode::GetChildren2 {
            return WatchReceiver::Oneshot(self.add_child_watch(path));
        }
        if watch_mode == WatchMode::PersistentNode {
            return WatchReceiver::Persistent(self.add_persistent_watch(path, WatcherKind::PersistentNode));
        }
        assert!(watch_mode == WatchMode::PersistentRecursive);
        WatchReceiver::Persistent(self.add_persistent_watch(path, WatcherKind::PersistentRecursive))
    }

    fn remove_watches(&mut self, path: &str) {
        let (path, watch) = self.watches.remove_entry(path).unwrap();
        while self.cached_paths.len() >= CACHED_PATHS_MAX {
            self.cached_paths.pop_front();
        }
        self.cached_paths.insert(path);
        if watch.should_cache() && self.cached_watches.len() < CACHED_WATCHES_MAX {
            self.cached_watches.push(watch);
        }
        self.watches.shrink_sparse();
        self.watching_paths.shrink_sparse();
    }

    pub fn dispatch_session_state(&mut self, state: SessionState) {
        let _event = WatchedEvent::new_session(state);
        let event = _event.to_ref();
        self.watches.values_mut().for_each(|watch| {
            watch.send(&event, &mut self.watching_paths);
        });
        if event.session_state.is_terminated() {
            self.watches.clear();
        }
    }

    pub fn dispatch_server_event(&mut self, event: WatcherEvent, depot: &mut Depot) {
        use EventType::*;
        match event.event_type {
            NodeCreated | NodeDeleted | NodeDataChanged | NodeChildrenChanged => self.dispatch_path_event(event, depot),
            _ => error!("unexpected server watch event {:?}", event),
        }
    }

    fn dispatch_path_event(&mut self, event: WatcherEvent, depot: &mut Depot) {
        let mut path = event.path;
        let mut has_watch = false;
        if let Some(watch) = self.watches.get_mut(path) {
            watch.send(&event, &mut self.watching_paths);
            if watch.is_empty() {
                self.remove_watches(path);
            }
            has_watch = true;
        }
        let is_children_event = event.event_type == EventType::NodeChildrenChanged;
        while !is_children_event && path.len() > 1 {
            let i = path.rfind('/').unwrap_or(0).max(1);
            path = unsafe { path.get_unchecked(..i) };
            if let Some(watch) = self.watches.get_mut(path) {
                for watcher in watch.iter().filter(|watcher| watcher.kind == WatcherKind::PersistentRecursive) {
                    watcher.sender.get_persistent().unbounded_send(event.to_value()).ignore();
                    has_watch = true;
                }
            }
        }
        if !has_watch {
            // Probably a dangling persistent watcher.
            depot.push_remove_watch(event.path, WatchMode::Any);
        }
    }

    fn try_remove_watcher(&mut self, watcher_id: WatcherId, depot: &Depot) -> Option<(&str, WatchMode)> {
        let path = self.watching_paths.remove(&watcher_id)?;
        let watch = self.watches.get_mut(path)?;
        let watcher = watch.remove_watcher(watcher_id)?;
        let mut mode = watcher.kind.into_remove_mode();
        if watch.is_empty() {
            self.remove_watches(path);
            if mode != WatchMode::Any && !depot.has_watching_requests(path) {
                mode = WatchMode::Any;
            }
        } else if mode == WatchMode::Any || watch.has_mode(mode) {
            return None;
        }
        Some((path, mode))
    }

    pub fn remove_watcher(&mut self, watcher_id: WatcherId, depot: &mut Depot) {
        if let Some((path, mode)) = self.try_remove_watcher(watcher_id, depot) {
            depot.push_remove_watch(path, mode);
        }
    }

    fn send_and_clear_watches(&self, last_zxid: i64, paths: &mut [Vec<&str>; 5], i: usize, depot: &mut Depot) {
        let (n, op_code) = if i <= 2 { (3, OpCode::SetWatches) } else { (5, OpCode::SetWatches2) };
        let request = SetWatchesRequest { relative_zxid: last_zxid, paths: &paths[..n] };
        let operation = SessionOperation::new(op_code, &request);
        depot.push_operation(Operation::Session(operation));
        paths[..=i].iter_mut().for_each(|v| v.clear());
    }

    pub fn resend_watches(&self, last_zxid: i64, depot: &mut Depot) {
        if self.watches.is_empty() {
            return;
        }
        let mut paths = [vec![], vec![], vec![], vec![], vec![]];
        let mut index = 0;
        let mut bytes = 0;
        for (path, watch) in self.watches.iter() {
            let mut contains = [false; 5];
            for watcher in watch.iter() {
                let i = watcher.kind.set_watches_index();
                if !contains[i] {
                    contains[i] = true;
                    paths[i].push(path.as_str());
                    index = index.max(i);
                    bytes += path.len();
                    if bytes > SET_WATCHES_MAX_BYTES {
                        self.send_and_clear_watches(last_zxid, &mut paths, index, depot);
                        index = 0;
                        bytes = 0;
                    }
                }
            }
        }
        if bytes != 0 {
            self.send_and_clear_watches(last_zxid, &mut paths, index, depot);
        }
    }
}

struct Watcher {
    id: WatcherId,
    kind: WatcherKind,
    sender: WatchSender,
}

impl Watcher {
    fn interest(&self, event: &WatcherEvent) -> bool {
        use EventType::*;
        match event.event_type {
            NodeCreated | NodeDataChanged => self.kind != WatcherKind::Child,
            NodeChildrenChanged => self.kind == WatcherKind::Child || self.kind == WatcherKind::PersistentNode,
            NodeDeleted => true,
            Session => event.session_state.is_terminated() || self.kind.is_persistent(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WatcherKind {
    Data,
    Exist,
    Child,
    PersistentNode,
    PersistentRecursive,
}

impl From<WatcherKind> for WatchMode {
    fn from(kind: WatcherKind) -> Self {
        match kind {
            WatcherKind::Data | WatcherKind::Exist => WatchMode::Data,
            WatcherKind::Child => WatchMode::Child,
            WatcherKind::PersistentNode => WatchMode::PersistentNode,
            WatcherKind::PersistentRecursive => WatchMode::PersistentRecursive,
        }
    }
}

impl WatcherKind {
    fn is_persistent(self) -> bool {
        use WatcherKind::*;
        matches!(self, PersistentNode | PersistentRecursive)
    }

    fn set_watches_index(self) -> usize {
        use WatcherKind::*;
        match self {
            Data => 0,
            Exist => 1,
            Child => 2,
            PersistentNode => 3,
            PersistentRecursive => 4,
        }
    }

    fn into_remove_mode(self) -> WatchMode {
        use WatcherKind::*;
        match self {
            Data | Exist => WatchMode::Data,
            Child => WatchMode::Child,
            PersistentNode | PersistentRecursive => WatchMode::Any,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Weak};
    use std::time::{Duration, Instant};

    use futures::channel::mpsc;
    use futures::FutureExt;
    use test_case::test_case;

    use super::*;
    use crate::util::SPARSE_MIN_CAPACITY;

    /// `cached_paths` stays bounded by `CACHED_PATHS_MAX` under sustained
    /// churn on unique paths.
    #[test]
    fn cached_paths_is_bounded_under_unique_path_churn() {
        let (sender, _receiver) = mpsc::unbounded::<Request>();
        let sender = Arc::new(sender);
        let mut wm = WatchManager::new(Arc::downgrade(&sender));

        // Churn well past the cap on unique paths. Mirrors a long-lived
        // client that watches a steady stream of new znodes (e.g. a lock
        // service whose per-lock paths are UUID-keyed).
        for i in 0..(CACHED_PATHS_MAX * 60) {
            let path = format!("/test/{i}");
            let _watcher = wm.add_oneshot_watch(&path, WatcherKind::Data);
            wm.remove_watches(&path);
        }

        assert!(
            wm.cached_paths.len() <= CACHED_PATHS_MAX,
            "cached_paths.len()={} exceeded cap {}",
            wm.cached_paths.len(),
            CACHED_PATHS_MAX,
        );
    }

    /// Removing a burst of watchers gives back the memory the burst took.
    #[test]
    fn watch_memory_is_released_after_watchers_are_removed() {
        let mut wm = WatchManager::new(Weak::new());
        let depot = Depot::new();
        let receivers: Vec<_> =
            (0..10 * CACHED_WATCHES_MAX).map(|i| wm.add_data_watch(&format!("/test/{i}"))).collect();
        for receiver in receivers.iter() {
            wm.try_remove_watcher(receiver.unwatcher.id, &depot);
        }

        assert!(wm.watches.is_empty());
        assert!(wm.cached_watches.len() <= CACHED_WATCHES_MAX, "cached_watches.len()={}", wm.cached_watches.len());
        assert!(wm.watches.capacity() <= SPARSE_MIN_CAPACITY, "watches.capacity()={}", wm.watches.capacity());
        assert!(wm.watching_paths.capacity() <= SPARSE_MIN_CAPACITY);
    }

    fn remove_dropped_watchers(
        manager: &mut WatchManager,
        requests: &mut mpsc::UnboundedReceiver<Request>,
        depot: &mut Depot,
    ) {
        while let Some(Some(Request::RemoveWatcher { id })) = requests.next().now_or_never() {
            manager.remove_watcher(id, depot);
        }
    }

    #[test_case(OpCode::GetData, WatchMode::Data; "oneshot")]
    #[test_case(OpCode::AddWatch, WatchMode::PersistentRecursive; "persistent")]
    fn test_remove_many_watchers_on_same_path(op_code: OpCode, mode: WatchMode) {
        let (sender, mut requests) = mpsc::unbounded();
        let sender = Arc::new(sender);
        let mut manager = WatchManager::new(Arc::downgrade(&sender));
        let mut depot = Depot::new();
        let mut receivers: Vec<_> =
            (0..100_000).map(|_| manager.create_watcher("/a", mode, op_code, ErrorCode::Ok)).collect();
        receivers.reverse();
        drop(receivers);

        let start = Instant::now();
        remove_dropped_watchers(&mut manager, &mut requests, &mut depot);
        let elapsed = start.elapsed();

        assert!(manager.watches.is_empty());
        assert_eq!(depot.writing_codes(), vec![OpCode::RemoveWatches]);
        // Linear search per removal takes tens of seconds here.
        assert!(elapsed < Duration::from_secs(2), "removal took {elapsed:?}");
    }

    #[test]
    fn test_remaining_watchers_fire_after_removal_on_same_path() {
        let (sender, mut requests) = mpsc::unbounded();
        let sender = Arc::new(sender);
        let mut manager = WatchManager::new(Arc::downgrade(&sender));
        let mut depot = Depot::new();
        let watches = [
            (OpCode::GetData, ErrorCode::Ok, WatchMode::Data),
            (OpCode::Exists, ErrorCode::NoNode, WatchMode::Data),
            (OpCode::GetChildren, ErrorCode::Ok, WatchMode::Child),
            (OpCode::AddWatch, ErrorCode::Ok, WatchMode::PersistentNode),
            (OpCode::AddWatch, ErrorCode::Ok, WatchMode::PersistentRecursive),
        ];
        let mut oneshots = vec![];
        let mut persistents = vec![];
        let mut dropped = vec![];
        for i in 0..10 {
            for (op_code, rc, mode) in watches {
                let receiver = manager.create_watcher("/a", mode, op_code, rc);
                match receiver {
                    _ if i % 2 == 1 => dropped.push(receiver),
                    WatchReceiver::Oneshot(receiver) => oneshots.push(receiver),
                    WatchReceiver::Persistent(receiver) => persistents.push(receiver),
                    WatchReceiver::None => unreachable!(),
                }
            }
        }
        dropped.reverse();
        drop(dropped);
        remove_dropped_watchers(&mut manager, &mut requests, &mut depot);
        assert_eq!(depot.writing_codes(), vec![]);

        let deleted = WatchedEvent::new(EventType::NodeDeleted, "/a").with_zxid(1);
        manager.dispatch_server_event(deleted.to_ref(), &mut depot);
        let changed = WatchedEvent::new(EventType::NodeDataChanged, "/a").with_zxid(2);
        manager.dispatch_server_event(changed.to_ref(), &mut depot);
        assert_eq!(depot.writing_codes(), vec![]);

        assert_eq!(oneshots.len(), 15);
        for receiver in oneshots {
            assert_eq!(receiver.recv().now_or_never(), Some(deleted.clone()));
        }
        assert_eq!(persistents.len(), 10);
        for receiver in persistents.iter_mut() {
            assert_eq!(receiver.recv().now_or_never(), Some(deleted.clone()));
            assert_eq!(receiver.recv().now_or_never(), Some(changed.clone()));
            assert_eq!(receiver.recv().now_or_never(), None);
        }

        drop(persistents);
        remove_dropped_watchers(&mut manager, &mut requests, &mut depot);
        assert!(manager.watches.is_empty());
        assert_eq!(depot.writing_codes(), vec![OpCode::RemoveWatches]);
    }

    #[test_case(&[(OpCode::GetData, WatchMode::Data)], OpCode::SetWatches; "data")]
    #[test_case(&[(OpCode::Exists, WatchMode::Data)], OpCode::SetWatches; "exist")]
    #[test_case(&[(OpCode::GetChildren, WatchMode::Child)], OpCode::SetWatches; "child")]
    #[test_case(&[(OpCode::AddWatch, WatchMode::PersistentNode)], OpCode::SetWatches2; "persistent")]
    #[test_case(&[(OpCode::AddWatch, WatchMode::PersistentRecursive)], OpCode::SetWatches2; "persistent recursive")]
    #[test_case(&[(OpCode::GetData, WatchMode::Data), (OpCode::AddWatch, WatchMode::PersistentRecursive)], OpCode::SetWatches2; "mixed")]
    fn test_resend_watches(watches: &[(OpCode, WatchMode)], expected: OpCode) {
        let mut manager = WatchManager::new(Weak::new());
        let _receivers: Vec<_> = watches
            .iter()
            .enumerate()
            .map(|(i, (op_code, mode))| manager.create_watcher(&format!("/{i}"), *mode, *op_code, ErrorCode::Ok))
            .collect();
        let mut depot = Depot::new();
        manager.resend_watches(0, &mut depot);
        assert_eq!(depot.writing_codes(), vec![expected]);
    }

    #[asyncs::test]
    async fn test_oneshot_receiver_sender_dropped() {
        let mut manager = WatchManager::new(Weak::new());
        let receiver = manager.add_data_watch("/a");
        drop(manager);
        assert_eq!(receiver.recv().await, WatchedEvent::new_session(SessionState::Closed));
    }

    #[test_case(None, SessionState::Closed; "sender dropped")]
    #[test_case(Some(SessionState::Expired), SessionState::Expired; "expired")]
    #[test_case(Some(SessionState::AuthFailed), SessionState::AuthFailed; "auth failed")]
    #[asyncs::test]
    async fn test_persistent_receiver_after_terminal(dispatched: Option<SessionState>, expected: SessionState) {
        let mut manager = WatchManager::new(Weak::new());
        let mut receiver = manager.add_persistent_watch("/a", WatcherKind::PersistentRecursive);
        if let Some(state) = dispatched {
            manager.dispatch_session_state(state);
        }
        drop(manager);
        assert_eq!(receiver.recv().await, WatchedEvent::new_session(expected));
        assert!(receiver.recv().now_or_never().is_none());
    }
}
