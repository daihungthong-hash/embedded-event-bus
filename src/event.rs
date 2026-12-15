/// Topic identifier.
pub trait EventTopic: Copy + PartialEq {}

/// Event trait.
pub trait Event: Copy {
    type Topic: EventTopic;

    fn topic(&self) -> Self::Topic;
}
