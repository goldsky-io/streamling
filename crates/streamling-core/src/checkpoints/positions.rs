//! Where a source stood at each checkpoint marker it sent.

use crate::checkpoints::checkpoint_management::{
    CheckpointMessage, enrich_batch_metadata_with_checkpoints,
};
use crossbeam::channel::Receiver;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The positions one source partition recorded: at each marker, before it sent
/// the marker. The live position runs ahead of the sinks by every row still
/// queued downstream, so an epoch's own position is the one to save.
#[derive(Debug)]
pub struct SourcePositions<V>(Arc<Mutex<Recorded<V>>>);

#[derive(Debug)]
struct Recorded<V> {
    markers: BTreeMap<u64, V>,
    /// The epochs up to this one have no position, or none any more.
    closed: u64,
    end: Option<V>,
}

impl<V> Clone for SourcePositions<V> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<V> Default for SourcePositions<V> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Recorded {
            markers: BTreeMap::new(),
            closed: 0,
            end: None,
        })))
    }
}

impl<V: Clone> Recorded<V> {
    fn at(&self, epoch: u64) -> Option<V> {
        self.markers.get(&epoch).or(self.end.as_ref()).cloned()
    }
}

impl<V: Clone> SourcePositions<V> {
    /// Records `position` for every marker among `messages`. Call it before
    /// they are sent. A marker sent twice keeps its first position.
    pub fn record(&self, messages: &[CheckpointMessage], position: &V) {
        let mut recorded = self.0.lock();
        for message in messages {
            if let CheckpointMessage::Marker { epoch, .. } = message {
                recorded
                    .markers
                    .entry(epoch.0)
                    .or_insert_with(|| position.clone());
            }
        }
    }

    /// The messages that wait in `receiver` for a source which starts now, for it
    /// to send before its first row. Their markers get no position, also not that
    /// of the end: they may be ones that the phase before this one in a hybrid
    /// source sent, with a position of its own.
    pub fn before_the_first_row(
        &self,
        receiver: &Receiver<CheckpointMessage>,
        schema: &SchemaRef,
    ) -> Option<RecordBatch> {
        let mut messages: Vec<_> = receiver.try_iter().collect();
        for message in &messages {
            if let CheckpointMessage::Marker { epoch, .. } = message {
                let closed = &mut self.0.lock().closed;
                *closed = epoch.0.max(*closed);
            }
        }
        checkpoint_batch(&mut messages, schema)
    }

    /// The last epoch without a position, or whose position is saved.
    pub fn closed(&self) -> u64 {
        self.0.lock().closed
    }

    /// The source sent its last row: `position` holds at every marker it did
    /// not record. Call it before the stream ends.
    pub fn finish(&self, position: V) {
        self.0.lock().end = Some(position);
    }

    /// The position at `epoch`. `None` if the source neither sent its marker nor
    /// finished.
    pub fn at(&self, epoch: u64) -> Option<V> {
        self.0.lock().at(epoch)
    }

    /// [`Self::at`] for a finalized epoch. Commits are cumulative, so this
    /// forgets the markers up to it, and is `None` for them from then on: the
    /// source may finish between two calls for one epoch.
    pub fn finalized(&self, epoch: u64) -> Option<V> {
        let mut recorded = self.0.lock();
        if epoch <= recorded.closed {
            return None;
        }
        recorded.closed = epoch;
        let position = recorded.at(epoch);
        recorded.markers.retain(|marker, _| *marker > epoch);
        position
    }
}

/// Moves `messages` to an empty batch, for when no batch with rows follows that
/// they could ride. `None` without messages.
pub fn checkpoint_batch(
    messages: &mut Vec<CheckpointMessage>,
    schema: &SchemaRef,
) -> Option<RecordBatch> {
    if messages.is_empty() {
        return None;
    }
    let mut metadata = schema.metadata().clone();
    enrich_batch_metadata_with_checkpoints(&mut metadata, messages);
    messages.clear();
    let schema = Schema::new_with_metadata(schema.fields().clone(), metadata);
    Some(RecordBatch::new_empty(Arc::new(schema)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoints::checkpoint_management::{CheckpointEpoch, extract_checkpoint_messages};

    fn marker(epoch: u64) -> CheckpointMessage {
        CheckpointMessage::Marker {
            epoch: CheckpointEpoch(epoch),
            created_at_ms: 0,
        }
    }

    /// Epoch 1's finalizer must save where the source stood at marker 1, not
    /// where it stands when the finalizer comes.
    #[test]
    fn a_finalizer_gets_the_position_of_its_own_marker() {
        let positions = SourcePositions::default();
        let finalizer = CheckpointMessage::Finalizer(CheckpointEpoch(9));
        positions.record(&[marker(1), finalizer], &100);
        positions.record(&[marker(2), marker(3)], &200);
        positions.record(&[marker(3)], &300);
        assert_eq!(positions.at(3), Some(200), "sent twice");
        assert_eq!(positions.at(9), None, "a finalizer records nothing");

        assert_eq!(positions.finalized(1), Some(100));
        assert_eq!(positions.at(1), None);
        assert_eq!(positions.finalized(3), Some(200));
        assert_eq!(positions.at(2), None, "3 covers it");
        assert_eq!(positions.finalized(4), None, "its marker was never sent");
    }

    #[test]
    fn the_last_position_holds_at_every_later_marker() {
        let positions = SourcePositions::default();
        positions.record(&[marker(1)], &100);
        assert_eq!(positions.at(2), None, "still on its way there");
        positions.finish(150);
        assert_eq!(positions.at(1), Some(100));
        assert_eq!(positions.finalized(2), Some(150));
        assert_eq!(positions.at(7), Some(150));
    }

    /// The finalizer of an epoch that was saved must not save the end, which
    /// that epoch does not cover.
    #[test]
    fn a_repeated_finalizer_does_not_get_the_last_position() {
        let positions = SourcePositions::default();
        positions.record(&[marker(1)], &100);
        assert_eq!(positions.finalized(1), Some(100));
        positions.finish(150);
        assert_eq!(positions.finalized(1), None);
        assert_eq!(positions.finalized(2), Some(150));
    }

    /// The end of a short second phase must not be saved for a marker that the
    /// first phase sent.
    #[test]
    fn a_marker_before_the_first_row_does_not_get_the_last_position() {
        let positions = SourcePositions::default();
        let (sender, receiver) = crossbeam::channel::unbounded();
        let schema = Arc::new(Schema::empty());
        assert!(positions.before_the_first_row(&receiver, &schema).is_none());
        sender.send(marker(1)).unwrap();
        let batch = positions.before_the_first_row(&receiver, &schema).unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(
            extract_checkpoint_messages(batch.schema().metadata()).len(),
            1
        );

        positions.finish(150);
        assert_eq!(positions.finalized(1), None);
        assert_eq!(positions.finalized(2), Some(150));
    }

    #[test]
    fn a_checkpoint_batch_takes_the_messages_and_keeps_the_schema() {
        let metadata = [("source".to_string(), "a".to_string())].into();
        let schema = Arc::new(Schema::empty().with_metadata(metadata));
        let mut messages = vec![marker(1), marker(2)];
        let batch = checkpoint_batch(&mut messages, &schema).unwrap();
        assert!(messages.is_empty());
        assert_eq!(batch.num_rows(), 0);
        let schema = batch.schema();
        assert_eq!(schema.metadata()["source"], "a");
        assert_eq!(extract_checkpoint_messages(schema.metadata()).len(), 2);

        assert!(checkpoint_batch(&mut messages, &schema).is_none());
    }
}
