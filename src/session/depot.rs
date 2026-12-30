use std::collections::VecDeque;
use std::io::IoSlice;

use futures_lite::io::AsyncWriteExt;
use hashbrown::{Equivalent, HashMap};
use strum::IntoEnumIterator;
use tracing::debug;

use super::request::{MarshalledRequest, OpStat, Operation, SessionOperation};
use super::types::WatchMode;
use super::xid::Xid;
use crate::error::Error;
use crate::proto::{OpCode, PredefinedXid, RemoveWatchesRequest};
use crate::util::ShrinkSparse;

/// Borrowed form of `(String, WatchMode)` keys to look up watch paths without allocation.
#[derive(Hash)]
struct WatchKey<'a>(&'a str, WatchMode);

impl Equivalent<(String, WatchMode)> for WatchKey<'_> {
    fn equivalent(&self, key: &(String, WatchMode)) -> bool {
        self.0 == key.0 && self.1 == key.1
    }
}

#[derive(Default)]
pub struct Depot {
    xid: Xid,

    // If ongoing authes are interruptted due to disconnection, they will be retried after
    // session reestablishment as auth failure will terminate session and should not be dropped
    // silently in case of disconnection.
    pending_authes: Vec<SessionOperation>,

    writing_slices: Vec<IoSlice<'static>>,
    writing_operations: VecDeque<Operation>,
    written_operations: HashMap<i32, SessionOperation>,
    // SetWatches requests share one xid, so their replies are matched in order.
    written_set_watches: VecDeque<SessionOperation>,

    sasl: bool,
    pending_operations: VecDeque<SessionOperation>,

    watching_paths: HashMap<(String, WatchMode), usize>,
    // RemoveWatches parked while add-watch requests for the same path are in flight.
    unwatching_paths: HashMap<(String, WatchMode), MarshalledRequest>,
}

impl Depot {
    pub fn new() -> Self {
        let writing_capacity = 128usize;
        Depot {
            xid: Default::default(),
            sasl: false,
            pending_authes: Vec::with_capacity(5),
            writing_slices: Vec::with_capacity(writing_capacity),
            writing_operations: VecDeque::with_capacity(writing_capacity),
            written_operations: HashMap::with_capacity(128),
            written_set_watches: VecDeque::new(),
            pending_operations: VecDeque::with_capacity(32),
            watching_paths: HashMap::with_capacity(32),
            unwatching_paths: HashMap::with_capacity(32),
        }
    }

    /// Reset state and clear buffered operations from previous run except `pending_authes`.
    pub fn reset(&mut self) {
        // We don't reset xid, so we get continuous xid (ignoring the overflow) even in case of
        // reconnection. This is helpful in diagnosis.
        self.sasl = false;
        self.writing_slices.clear();
        self.writing_operations.clear();
        self.written_operations.clear();
        self.written_set_watches.clear();
        self.pending_operations.clear();
        self.watching_paths.clear();
        self.unwatching_paths.clear();
    }

    /// Error out ongoing operations except authes.
    pub fn error(&mut self, err: &Error) {
        self.written_operations.drain().for_each(|(_, operation)| {
            if operation.request.get_code() == OpCode::Auth {
                self.pending_authes.push(operation);
                return;
            }
            operation.responser.send(Err(err.clone()));
        });
        for operation in self.written_set_watches.drain(..) {
            operation.responser.send(Err(err.clone()));
        }
        self.writing_operations.drain(..).for_each(|operation| {
            if let Operation::Session(operation) = operation {
                if operation.request.get_code() == OpCode::Auth {
                    self.pending_authes.push(operation);
                    return;
                }
                operation.responser.send(Err(err.clone()));
            }
        });
        self.pending_operations.drain(..).for_each(|operation| {
            operation.responser.send(Err(err.clone()));
        });
        self.unwatching_paths.clear();
        self.writing_slices.clear();
        self.watching_paths.clear();
    }

    /// Terminate all ongoing operations including authes.
    pub fn terminate(&mut self, err: Error) {
        self.error(&err);
        for SessionOperation { responser, .. } in self.pending_authes.drain(..) {
            responser.send(Err(err.clone()));
        }
    }

    /// Check whether there is any ongoing operations.
    pub fn is_empty(&self) -> bool {
        self.writing_operations.is_empty()
            && self.written_operations.is_empty()
            && self.written_set_watches.is_empty()
            && self.pending_operations.is_empty()
    }

    pub fn pop_request(&mut self, xid: i32) -> Result<SessionOperation, Error> {
        let operation = if xid == PredefinedXid::SetWatches as i32 {
            self.written_set_watches.pop_front()
        } else {
            self.written_operations.remove(&xid)
        };
        match operation {
            None => Err(Error::UnexpectedError(format!("recv response with xid {xid} but no pending request"))),
            Some(operation) => {
                if self.written_operations.is_empty() {
                    self.shrink();
                }
                Ok(operation)
            },
        }
    }

    /// Gives back capacity left over from a burst once no request is in flight.
    fn shrink(&mut self) {
        self.writing_slices.shrink_sparse();
        self.writing_operations.shrink_sparse();
        self.written_operations.shrink_sparse();
        self.pending_operations.shrink_sparse();
        self.watching_paths.shrink_sparse();
        self.unwatching_paths.shrink_sparse();
    }

    fn write_session(&mut self, mut operation: SessionOperation) {
        if operation.request.get_xid() == 0 {
            operation.request.set_xid(self.xid.next());
        }
        self.push_operation(Operation::Session(operation));
    }

    fn push_request(&mut self, operation: SessionOperation) {
        if self.sasl {
            self.pending_operations.push_back(operation);
            return;
        }
        self.write_session(operation);
    }

    pub fn pop_ping(&mut self) -> Result<(), Error> {
        self.pop_request(PredefinedXid::Ping.into()).map(|_| ())
    }

    pub fn push_operation(&mut self, operation: Operation) {
        let buf = unsafe { std::mem::transmute::<&[u8], &'_ [u8]>(operation.get_data()) };
        self.writing_operations.push_back(operation);
        self.writing_slices.push(IoSlice::new(buf));
    }

    #[allow(dead_code)]
    pub fn push_sasl(&mut self, token: &[u8]) {
        let operation = SessionOperation::new(OpCode::Sasl, &Some(token));
        self.write_session(operation);
        self.sasl = true;
    }

    #[allow(dead_code)]
    pub fn complete_sasl(&mut self) {
        self.sasl = false;
        while let Some(operation) = self.pending_operations.pop_front() {
            self.write_session(operation);
        }
    }

    #[cfg(test)]
    pub fn writing_codes(&self) -> Vec<OpCode> {
        self.writing_operations
            .iter()
            .filter_map(|operation| match operation {
                Operation::Session(operation) => Some(operation.request.get_code()),
                Operation::Connect(_) => None,
            })
            .collect()
    }

    pub fn has_pending_writes(&self) -> bool {
        !self.writing_slices.is_empty()
    }

    /// Parks an auth to send after session reestablishment, same as interrupted ones.
    pub fn push_pending_auth(&mut self, operation: SessionOperation) {
        self.pending_authes.push(operation);
    }

    pub fn start(&mut self) {
        let mut pending_authes = std::mem::take(&mut self.pending_authes);
        for operation in pending_authes.drain(..) {
            self.push_session(operation);
        }
        self.pending_authes = pending_authes;
    }

    fn cancel_unwatch(&mut self, path: &str, mode: WatchMode) {
        self.unwatching_paths.remove(&WatchKey(path, mode));
        self.unwatching_paths.remove(&WatchKey(path, WatchMode::Any));
    }

    pub fn fail_watch(&mut self, path: &str, mode: WatchMode) {
        let count = self.watching_paths.get_mut(&WatchKey(path, mode)).unwrap();
        *count -= 1;
        if *count == 0 {
            self.watching_paths.remove(&WatchKey(path, mode));
            if let Some(request) = self.unwatching_paths.remove(&WatchKey(path, mode)) {
                self.push_request(SessionOperation::new_marshalled(request));
            }
            if self.has_watching_requests(path) {
                return;
            }
            if let Some(request) = self.unwatching_paths.remove(&WatchKey(path, WatchMode::Any)) {
                self.push_request(SessionOperation::new_marshalled(request));
            }
        }
    }

    pub fn succeed_watch(&mut self, path: &str, mode: WatchMode) {
        let count = self.watching_paths.get_mut(&WatchKey(path, mode)).unwrap();
        *count -= 1;
        if *count == 0 {
            self.watching_paths.remove(&WatchKey(path, mode));
        }
        self.cancel_unwatch(path, mode);
    }

    pub fn push_session(&mut self, operation: SessionOperation) {
        let info = operation.request.get_operation_info();
        debug!("sending request: {:?}", info);
        if let (op_code, OpStat::Watch { path, mode }) = info {
            if op_code == OpCode::RemoveWatches {
                if self.watching_paths.contains_key(&WatchKey(path, mode))
                    || (mode == WatchMode::Any && self.has_watching_requests(path))
                {
                    self.unwatching_paths.insert((path.to_owned(), mode), operation.request);
                    return;
                }
            } else if let Some(count) = self.watching_paths.get_mut(&WatchKey(path, mode)) {
                *count += 1;
            } else {
                self.watching_paths.insert((path.to_owned(), mode), 1);
            }
        }
        self.push_request(operation);
    }

    pub fn push_remove_watch(&mut self, path: &str, mode: WatchMode) {
        let record = RemoveWatchesRequest { path, mode: mode.into() };
        let operation = SessionOperation::new_marshalled(MarshalledRequest::new(OpCode::RemoveWatches, &record));
        self.push_session(operation);
    }

    pub fn has_watching_requests(&self, path: &str) -> bool {
        WatchMode::iter()
            .filter(|mode| *mode != WatchMode::Any)
            .any(|mode| self.watching_paths.contains_key(&WatchKey(path, mode)))
    }

    pub async fn write_to(&mut self, write: &mut (impl AsyncWriteExt + Unpin)) -> Result<(), Error> {
        if !self.has_pending_writes() {
            write.flush().await.map_err(Error::other)?;
            return std::future::pending().await;
        }
        let mut written_bytes = write.write_vectored(self.writing_slices.as_slice()).await.map_err(Error::other)?;
        let written_slices = self
            .writing_slices
            .iter()
            .position(|slice| {
                if written_bytes >= slice.len() {
                    written_bytes -= slice.len();
                    return false;
                }
                true
            })
            .unwrap_or(self.writing_slices.len());
        if written_slices != 0 {
            self.writing_slices.drain(..written_slices);
            self.writing_operations
                .drain(..written_slices)
                .filter_map(|operation| {
                    if let Operation::Session(operation) = operation {
                        return Some(operation);
                    }
                    None
                })
                .for_each(|operation| {
                    let xid = operation.request.get_xid();
                    if xid == PredefinedXid::SetWatches as i32 {
                        self.written_set_watches.push_back(operation);
                    } else {
                        self.written_operations.insert(xid, operation);
                    }
                });
        }
        if written_bytes != 0 {
            let (_, rest) = self.writing_slices[0].split_at(written_bytes);
            let rest = unsafe { std::mem::transmute::<&[u8], &'_ [u8]>(rest) };
            self.writing_slices[0] = IoSlice::new(rest);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use test_case::test_case;

    use super::*;
    use crate::chroot::{Chroot, ChrootPath};
    use crate::proto::{AddWatchMode, PersistentWatchRequest};
    use crate::util::SPARSE_MIN_CAPACITY;

    fn add_watch(path: &str) -> SessionOperation {
        let path = ChrootPath::new(Chroot::default(), path, false).unwrap();
        let request = PersistentWatchRequest { path, mode: AddWatchMode::Persistent.into() };
        SessionOperation::new(OpCode::AddWatch, &request)
    }

    fn take_requests(depot: &mut Depot) -> Vec<MarshalledRequest> {
        depot.writing_slices.clear();
        depot
            .writing_operations
            .drain(..)
            .map(|operation| match operation {
                Operation::Session(operation) => operation.request,
                Operation::Connect(_) => unreachable!(),
            })
            .collect()
    }

    fn watch_info(request: &MarshalledRequest) -> (OpCode, &str, WatchMode) {
        match request.get_operation_info() {
            (op_code, OpStat::Watch { path, mode }) => (op_code, path, mode),
            info => panic!("expect watch request, got {info:?}"),
        }
    }

    #[test_case(true; "watch succeeded")]
    #[test_case(false; "watch failed")]
    fn test_unwatch_parked_twice(succeed: bool) {
        let mut depot = Depot::new();
        depot.push_session(add_watch("/a"));
        // Say two events of a dropped persistent watcher arrive before the AddWatch reply.
        depot.push_remove_watch("/a", WatchMode::Any);
        depot.push_remove_watch("/a", WatchMode::Any);
        let requests = take_requests(&mut depot);
        assert_eq!(requests.iter().map(watch_info).collect::<Vec<_>>(), [(
            OpCode::AddWatch,
            "/a",
            WatchMode::PersistentNode
        )]);

        let (_, path, mode) = watch_info(&requests[0]);
        if succeed {
            depot.succeed_watch(path, mode);
        } else {
            depot.fail_watch(path, mode);
        }
        let requests = take_requests(&mut depot);
        let expected = if succeed { vec![] } else { vec![(OpCode::RemoveWatches, "/a", WatchMode::Any)] };
        assert_eq!(requests.iter().map(watch_info).collect::<Vec<_>>(), expected);
        assert!(depot.unwatching_paths.is_empty());
    }

    #[test]
    fn test_watch_replies_out_of_order() {
        let mut depot = Depot::new();
        depot.push_session(add_watch("/a"));
        depot.push_session(add_watch("/a"));
        for mut request in take_requests(&mut depot).into_iter().rev() {
            let (_, path, mode) = watch_info(&request);
            depot.succeed_watch(path, mode);
            // Session reuses request buffer for reply body.
            request.0.fill(0);
        }
        assert!(depot.watching_paths.is_empty());
    }

    #[test]
    fn test_error_fails_operations_queued_behind_sasl() {
        let mut depot = Depot::new();
        depot.push_sasl(b"token");
        let (operation, receiver) = SessionOperation::new(OpCode::Sync, &"/a").with_responser();
        depot.push_session(operation);

        depot.error(&Error::ConnectionLoss);
        depot.reset();

        assert_eq!(receiver.now_or_never().unwrap().unwrap_err(), Error::ConnectionLoss);
    }

    /// Queues sized by a burst of requests give the memory back once the burst completes.
    #[test]
    fn collections_shrink_after_burst_completes() {
        let mut depot = Depot::new();
        for _ in 0..10 * SPARSE_MIN_CAPACITY {
            depot.push_session(SessionOperation::new_without_body(OpCode::WhoAmI));
        }
        let mut written = Vec::new();
        while depot.has_pending_writes() {
            futures::executor::block_on(depot.write_to(&mut written)).unwrap();
        }
        let xids: Vec<i32> = depot.written_operations.keys().copied().collect();
        for xid in xids {
            depot.pop_request(xid).unwrap();
        }

        assert!(depot.writing_slices.capacity() <= SPARSE_MIN_CAPACITY);
        assert!(depot.writing_operations.capacity() <= SPARSE_MIN_CAPACITY);
        assert!(depot.written_operations.capacity() <= SPARSE_MIN_CAPACITY);
    }
}
