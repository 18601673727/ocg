use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError, Weak};

#[derive(Default)]
pub(crate) struct Notifications(KeyedNotifications<()>);

struct Channel<T> {
    sender: flume::Sender<T>,
    receiver: flume::Receiver<T>,
}

pub(crate) struct Subscription<T = ()>(Arc<Channel<T>>);

impl Notifications {
    pub(crate) fn subscribe(&self) -> Subscription {
        self.0.subscribe(())
    }

    pub(crate) fn publish(&self) {
        self.0.publish_all();
    }
}

#[derive(Default)]
pub(crate) struct KeyedNotifications<K, T = ()> {
    listeners: Mutex<Vec<(K, Weak<Channel<T>>)>>,
}

impl<K, T: Default> KeyedNotifications<K, T> {
    pub(crate) fn subscribe(&self, key: K) -> Subscription<T> {
        let (sender, receiver) = flume::bounded(1);
        let channel = Arc::new(Channel { sender, receiver });
        let mut listeners = self
            .listeners
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        listeners.retain(|(_, listener)| listener.strong_count() > 0);
        listeners.push((key, Arc::downgrade(&channel)));
        Subscription(channel)
    }

    pub(crate) fn publish_all(&self) {
        self.publish_with(|_| Some(T::default()));
    }

    pub(crate) fn publish_with(&self, change: impl Fn(&K) -> Option<T>) {
        self.listeners
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(listener_key, listener)| {
                let Some(update) = change(listener_key) else {
                    return listener.strong_count() > 0;
                };
                let Some(channel) = listener.upgrade() else {
                    return false;
                };
                if let Err(flume::TrySendError::Full(_)) = channel.sender.try_send(update) {
                    // Publishers are serialized. A coalesced wake must cover every pending change.
                    let _ = channel.receiver.try_recv();
                    let _ = channel.sender.try_send(T::default());
                }
                true
            });
    }
}

impl<T> Subscription<T> {
    pub(crate) async fn changed(&self) -> Result<T, flume::RecvError> {
        self.0.receiver.recv_async().await
    }

    pub(crate) fn clear(&self) {
        while self.0.receiver.try_recv().is_ok() {}
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct JournalCursor {
    pub(crate) generation: uuid::Uuid,
    pub(crate) sequence: u64,
}

struct JournalState<T> {
    generation: uuid::Uuid,
    sequence: u64,
    entries: VecDeque<(u64, T)>,
}

pub(crate) struct Journal<T> {
    state: Mutex<JournalState<T>>,
    changes: Notifications,
}

impl<T: Copy> Default for Journal<T> {
    fn default() -> Self {
        Self {
            state: Mutex::new(JournalState {
                generation: uuid::Uuid::now_v7(),
                sequence: 0,
                entries: VecDeque::new(),
            }),
            changes: Notifications::default(),
        }
    }
}

impl<T: Copy> Journal<T> {
    const CAPACITY: usize = 4096;

    pub(crate) fn subscribe(&self) -> Subscription {
        self.changes.subscribe()
    }

    pub(crate) fn cursor(&self) -> JournalCursor {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        JournalCursor {
            generation: state.generation,
            sequence: state.sequence,
        }
    }

    pub(crate) fn reset(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.generation = uuid::Uuid::now_v7();
        state.sequence = 0;
        state.entries.clear();
        drop(state);
        self.changes.publish();
    }

    pub(crate) fn publish(&self, entry: T) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(sequence) = state.sequence.checked_add(1) else {
            drop(state);
            self.reset();
            self.publish(entry);
            return;
        };
        state.sequence = sequence;
        state.entries.push_back((sequence, entry));
        if state.entries.len() > Self::CAPACITY {
            state.entries.pop_front();
        }
        drop(state);
        self.changes.publish();
    }

    pub(crate) fn after(&self, cursor: JournalCursor) -> Result<Vec<(JournalCursor, T)>, ()> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if cursor.generation != state.generation
            || cursor.sequence > state.sequence
            || state
                .entries
                .front()
                .is_some_and(|(sequence, _)| cursor.sequence < sequence.saturating_sub(1))
        {
            return Err(());
        }
        Ok(state
            .entries
            .iter()
            .filter(|(sequence, _)| *sequence > cursor.sequence)
            .take(32)
            .map(|(sequence, entry)| {
                (
                    JournalCursor {
                        generation: state.generation,
                        sequence: *sequence,
                    },
                    *entry,
                )
            })
            .collect())
    }
}
