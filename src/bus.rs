use core::cell::RefCell;

use embassy_sync::{
    blocking_mutex::{raw::CriticalSectionRawMutex, Mutex},
    signal::Signal,
};

use crate::event::Event;
use crate::queue::{EventQueue, QueueStats};

/// Queue capacity used by [`TopicBus`].
pub const DEFAULT_QUEUE_CAPACITY: usize = 32;

struct SubscriberSlot<E: Event, const N: usize> {
    state: Mutex<CriticalSectionRawMutex, RefCell<SlotState<E, N>>>,

    wake: Signal<CriticalSectionRawMutex, ()>,
}

struct SlotState<E: Event, const N: usize> {
    active: bool,
    topic: Option<E::Topic>,
    queue: EventQueue<E, N>,
}

impl<E: Event, const N: usize> SubscriberSlot<E, N> {
    fn new() -> Self {
        Self {
            state: Mutex::new(RefCell::new(SlotState {
                active: false,
                topic: None,
                queue: EventQueue::new(),
            })),
            wake: Signal::new(),
        }
    }
}

/// Outcome of publishing one event to all matching topic subscribers.
///
/// `delivered` counts matching subscribers. `dropped` counts queued events
/// evicted from those subscribers' queues by the drop-oldest policy.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishReport {
    pub delivered: usize,
    pub dropped: usize,
}

/// A bounded, topic-routed event bus.
///
/// Each subscriber has an independent queue. Publishing copies an event into
/// every active subscriber registered for the event's topic. When a queue is
/// full, its oldest event is discarded.
pub struct Bus<E: Event, const SUBS: usize, const Q: usize> {
    slots: [SubscriberSlot<E, Q>; SUBS],
}

impl<E: Event, const SUBS: usize, const Q: usize> Bus<E, SUBS, Q> {
    /// Create a bus with `SUBS` subscriber slots and queue capacity `Q`.
    pub fn new() -> Self {
        assert!(Q > 0);

        Self {
            slots: core::array::from_fn(|_| SubscriberSlot::new()),
        }
    }

    /// Subscribe to a topic, or return `None` when all slots are occupied.
    pub fn subscribe(&self, topic: E::Topic) -> Option<Subscriber<'_, E, Q>> {
        for slot in &self.slots {
            let registered = slot.state.lock(|state| {
                let mut state = state.borrow_mut();

                if state.active {
                    return false;
                }

                state.active = true;
                state.topic = Some(topic);
                state.queue.clear();

                true
            });

            if registered {
                return Some(Subscriber { slot });
            }
        }

        None
    }

    /// Copy an event into every active subscriber queue for its topic.
    pub fn publish(&self, event: E) -> PublishReport {
        let topic = event.topic();

        let mut report = PublishReport::default();

        for slot in &self.slots {
            let result = slot.state.lock(|state| {
                let mut state = state.borrow_mut();

                if !state.active || state.topic != Some(topic) {
                    return None;
                }

                Some(state.queue.push(event))
            });

            if let Some(dropped) = result {
                report.delivered += 1;

                if dropped {
                    report.dropped += 1;
                }

                slot.wake.signal(());
            }
        }

        report
    }
}

impl<E: Event, const SUBS: usize, const Q: usize> Default for Bus<E, SUBS, Q> {
    fn default() -> Self {
        Self::new()
    }
}

/// Topic bus with a fixed queue capacity of 32 events per subscriber.
pub type TopicBus<E, const SUBS: usize> = Bus<E, SUBS, DEFAULT_QUEUE_CAPACITY>;

pub struct Subscriber<'a, E: Event, const Q: usize> {
    slot: &'a SubscriberSlot<E, Q>,
}

impl<E: Event, const Q: usize> Subscriber<'_, E, Q> {
    /// Wait for and return the oldest queued event.
    pub async fn recv(&mut self) -> E {
        loop {
            let event = self.slot.state.lock(|state| state.borrow_mut().queue.pop());

            if let Some(event) = event {
                return event;
            }

            self.slot.wake.wait().await;
        }
    }

    pub fn stats(&self) -> QueueStats {
        self.slot.state.lock(|state| state.borrow().queue.stats())
    }

    pub fn len(&self) -> usize {
        self.slot.state.lock(|state| state.borrow().queue.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<E: Event, const Q: usize> Drop for Subscriber<'_, E, Q> {
    fn drop(&mut self) {
        self.slot.state.lock(|state| {
            let mut state = state.borrow_mut();

            state.active = false;
            state.topic = None;
            state.queue.clear();
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{Bus, TopicBus, DEFAULT_QUEUE_CAPACITY};
    use crate::event::{Event, EventTopic};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Topic {
        Sensor,
        Control,
    }

    impl EventTopic for Topic {}

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct TestEvent {
        topic: Topic,
    }

    impl Event for TestEvent {
        type Topic = Topic;

        fn topic(&self) -> Self::Topic {
            self.topic
        }
    }

    #[test]
    fn publishes_only_to_subscribers_of_the_matching_topic() {
        let bus = Bus::<TestEvent, 2, 4>::new();
        let sensor = bus.subscribe(Topic::Sensor).unwrap();
        let control = bus.subscribe(Topic::Control).unwrap();

        let report = bus.publish(TestEvent {
            topic: Topic::Sensor,
        });

        assert_eq!(report.delivered, 1);
        assert_eq!(report.dropped, 0);
        assert_eq!(sensor.len(), 1);
        assert!(control.is_empty());
    }

    #[test]
    fn full_subscriber_queue_drops_oldest_and_reports_it() {
        let bus = TopicBus::<TestEvent, 1>::new();
        let subscriber = bus.subscribe(Topic::Sensor).unwrap();

        let mut last_report = None;
        for _ in 0..=DEFAULT_QUEUE_CAPACITY {
            last_report = Some(bus.publish(TestEvent {
                topic: Topic::Sensor,
            }));
        }

        assert_eq!(subscriber.len(), DEFAULT_QUEUE_CAPACITY);
        assert_eq!(subscriber.stats().dropped, 1);
        assert_eq!(last_report.unwrap().dropped, 1);

        let report = bus.publish(TestEvent {
            topic: Topic::Control,
        });
        assert_eq!(report.delivered, 0);
        assert_eq!(report.dropped, 0);
    }
}
