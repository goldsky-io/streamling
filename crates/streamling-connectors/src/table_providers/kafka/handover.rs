//! Keeps the read positions of a source across a rebalance of its consumer group.
//!
//! librdkafka starts every partition of a new assignment, also one the consumer
//! had before, at the offset that the group committed last. Rows read since then
//! would come again, and an offset left by an earlier pipeline of the same group
//! name would skip rows. So an instance that gives up a partition leaves its
//! position here for the instance that gets it.

use rdkafka::error::KafkaResult;
use rdkafka::{Offset, TopicPartitionList};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Where an instance starts in a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Start {
    offset: Offset,
    /// The last checkpoint that an earlier owner sent the marker of. The rows it
    /// read after the marker are not part of that checkpoint, but come before
    /// `offset`.
    marked: u64,
}

#[derive(Debug)]
struct Released {
    start: Start,
    /// The generation of the group whose assignment had the partition last.
    generation: i32,
    /// The instances whose next assignment may have the partition. Once each got
    /// one without it, another process reads the partition.
    awaited: BTreeSet<usize>,
}

/// The partitions that instances of one source gave up and none took yet.
#[derive(Clone, Debug)]
pub(super) struct Handover {
    instances: usize,
    released: Arc<Mutex<BTreeMap<i32, Released>>>,
    /// The offset at which an instance started first in each partition.
    first_starts: Arc<Mutex<BTreeMap<i32, Offset>>>,
}

impl Handover {
    pub(super) fn new(instances: usize) -> Self {
        Self {
            instances,
            released: Arc::default(),
            first_starts: Arc::default(),
        }
    }

    pub(super) fn instance(&self, instance: usize) -> InstanceReads {
        InstanceReads {
            instance,
            handover: self.clone(),
            reads: Mutex::default(),
        }
    }
}

/// What one instance reads. Rebalance callbacks run while it polls, so never
/// between two of its steps.
#[derive(Debug)]
pub(super) struct InstanceReads {
    instance: usize,
    handover: Handover,
    reads: Mutex<Reads>,
}

#[derive(Debug, Default)]
struct Reads {
    starts: BTreeMap<i32, Start>,
    marked: u64,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl InstanceReads {
    /// Leaves the `revoked` partitions of the group's `generation` to the next
    /// assignment of any instance. `position` is `None` if another process may
    /// have read on.
    pub(super) fn release(
        &self,
        revoked: &TopicPartitionList,
        position: Option<&TopicPartitionList>,
        generation: i32,
    ) {
        let mut reads = lock(&self.reads);
        let mut released = lock(&self.handover.released);
        for element in revoked.elements() {
            let partition = element.partition();
            let start = reads.starts.remove(&partition);
            let Some(position) = position else {
                released.remove(&partition);
                continue;
            };
            let read_up_to = position
                .find_partition(element.topic(), partition)
                .map(|element| element.offset())
                .filter(|offset| matches!(offset, Offset::Offset(_)));
            let Some(offset) = read_up_to.or(start.map(|start| start.offset)) else {
                continue;
            };
            let marked = start.map_or(0, |start| start.marked).max(reads.marked);
            released.insert(
                partition,
                Released {
                    start: Start { offset, marked },
                    generation,
                    awaited: (0..self.handover.instances).collect(),
                },
            );
        }
    }

    /// The group assigned `partitions` to this instance in `generation`, and
    /// [`Self::take`] follows if there are any. A released partition that no
    /// instance got is read by another process.
    pub(super) fn assigned(&self, partitions: &TopicPartitionList, generation: i32) {
        let own: BTreeSet<i32> = partitions
            .elements()
            .iter()
            .map(|p| p.partition())
            .collect();
        lock(&self.handover.released).retain(|partition, released| {
            // An instance can be so late that this is still the assignment of the
            // generation in which another one had the partition.
            if !own.contains(partition) && generation > released.generation {
                released.awaited.remove(&self.instance);
            }
            !released.awaited.is_empty()
        });
    }

    /// The `assigned` partitions that no instance of this process gave up.
    pub(super) fn not_released(&self, assigned: &TopicPartitionList) -> TopicPartitionList {
        let released = lock(&self.handover.released);
        let mut others = TopicPartitionList::new();
        for element in assigned.elements() {
            if !released.contains_key(&element.partition()) {
                others.add_partition(element.topic(), element.partition());
            }
        }
        others
    }

    /// Those of `partitions` that an instance read already, at the offset where
    /// the first one started.
    pub(super) fn first_starts(
        &self,
        partitions: &TopicPartitionList,
    ) -> KafkaResult<TopicPartitionList> {
        let first_starts = lock(&self.handover.first_starts);
        let mut starts = TopicPartitionList::new();
        for element in partitions.elements() {
            let partition = element.partition();
            if let Some(offset) = first_starts.get(&partition) {
                starts.add_partition_offset(element.topic(), partition, *offset)?;
            }
        }
        Ok(starts)
    }

    /// Has the `assigned` partitions start where an instance of this process
    /// stopped, and returns how many do. The others start at the offset they have
    /// in `assigned`.
    pub(super) fn take(&self, assigned: &TopicPartitionList) -> KafkaResult<usize> {
        let mut reads = lock(&self.reads);
        let mut released = lock(&self.handover.released);
        let mut first_starts = lock(&self.handover.first_starts);
        let mut taken = 0;
        for mut element in assigned.elements() {
            let partition = element.partition();
            match released.remove(&partition) {
                Some(Released { start, .. }) => {
                    element.set_offset(start.offset)?;
                    reads.starts.insert(partition, start);
                    taken += 1;
                }
                // At the offset that the group committed.
                None if element.offset() == Offset::Invalid => {
                    reads.starts.remove(&partition);
                }
                None => {
                    let offset = element.offset();
                    reads.starts.insert(partition, Start { offset, marked: 0 });
                    if let Offset::Offset(_) = offset {
                        first_starts.entry(partition).or_insert(offset);
                    }
                }
            }
        }
        Ok(taken)
    }

    /// The offsets to save for the next checkpoint, from the consumer's
    /// `position`: that is invalid for a partition without rows since it was
    /// assigned. A partition is left out if an earlier owner already sent the
    /// marker of that checkpoint, which has its own offset for it.
    pub(super) fn to_save(&self, position: &TopicPartitionList) -> KafkaResult<()> {
        let reads = lock(&self.reads);
        for mut element in position.elements() {
            let Some(start) = reads.starts.get(&element.partition()) else {
                continue;
            };
            if start.marked > reads.marked {
                element.set_offset(Offset::Invalid)?;
            } else if element.offset() == Offset::Invalid
                && let Offset::Offset(_) = start.offset
            {
                element.set_offset(start.offset)?;
            }
        }
        Ok(())
    }

    /// This instance sends the marker of `epoch` after the rows it read.
    pub(super) fn mark(&self, epoch: u64) {
        lock(&self.reads).marked = epoch;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(partitions: &[(i32, Offset)]) -> TopicPartitionList {
        let mut list = TopicPartitionList::new();
        for (partition, offset) in partitions {
            list.add_partition_offset("t", *partition, *offset).unwrap();
        }
        list
    }

    fn offsets(list: &TopicPartitionList) -> Vec<(i32, Offset)> {
        list.elements()
            .iter()
            .map(|element| (element.partition(), element.offset()))
            .collect()
    }

    /// What librdkafka passes to a rebalance callback.
    fn partitions(partitions: &[i32]) -> TopicPartitionList {
        list(
            &partitions
                .iter()
                .map(|p| (*p, Offset::Invalid))
                .collect::<Vec<_>>(),
        )
    }

    /// An instance that reads `partitions` from offset 0 on, in generation 1.
    fn reading(handover: &Handover, instance: usize, assigned: &[i32]) -> InstanceReads {
        let reads = handover.instance(instance);
        let start: Vec<_> = assigned.iter().map(|p| (*p, Offset::Offset(0))).collect();
        reads.take(&list(&start)).unwrap();
        reads
    }

    fn taken(reads: &InstanceReads, generation: i32, assigned: &[i32]) -> Vec<(i32, Offset)> {
        let assigned = partitions(assigned);
        reads.assigned(&assigned, generation);
        reads.take(&assigned).unwrap();
        offsets(&assigned)
    }

    fn to_save(reads: &InstanceReads, position: &[(i32, Offset)]) -> Vec<(i32, Offset)> {
        let position = list(position);
        reads.to_save(&position).unwrap();
        offsets(&position)
    }

    #[test]
    fn a_partition_is_read_on_from_where_its_last_owner_stopped() {
        let handover = Handover::new(2);
        let first = reading(&handover, 0, &[0, 1, 2]);
        let position = list(&[
            (0, Offset::Offset(7)),
            (1, Offset::Offset(9)),
            (2, Offset::Invalid),
        ]);
        first.release(&partitions(&[0, 1, 2]), Some(&position), 1);

        assert_eq!(taken(&first, 2, &[0]), [(0, Offset::Offset(7))], "kept");
        // The second instance is still starting: a saved offset is older.
        let second = handover.instance(1);
        let first_ones = list(&[(1, Offset::Offset(3)), (2, Offset::Beginning)]);
        second.take(&first_ones).unwrap();
        let expected = [(1, Offset::Offset(9)), (2, Offset::Offset(0))];
        assert_eq!(offsets(&first_ones), expected);
        let idle = [(1, Offset::Invalid), (2, Offset::Invalid)];
        assert_eq!(to_save(&second, &idle), expected, "saved without a new row");
    }

    /// Checkpoint 5 is final when both instances' markers are. The first one's
    /// rows between its marker and the rebalance belong to checkpoint 6.
    #[test]
    fn a_checkpoint_that_the_last_owner_marked_keeps_its_offset() {
        let handover = Handover::new(2);
        let first = reading(&handover, 0, &[0, 1]);
        let second = reading(&handover, 1, &[]);
        first.mark(5);
        second.mark(4);
        let position = list(&[(0, Offset::Offset(7)), (1, Offset::Offset(9))]);
        first.release(&partitions(&[0, 1]), Some(&position), 1);
        taken(&first, 2, &[0]);
        taken(&second, 2, &[1]);

        let position = [(1, Offset::Offset(12))];
        assert_eq!(to_save(&second, &position), [(1, Offset::Invalid)]);
        second.mark(5);
        assert_eq!(to_save(&second, &position), position);
        assert_eq!(
            to_save(&first, &[(0, Offset::Offset(8))]),
            [(0, Offset::Offset(8))]
        );
    }

    #[test]
    fn a_partition_that_another_process_reads_is_forgotten() {
        let handover = Handover::new(2);
        let first = reading(&handover, 0, &[0, 1]);
        let second = reading(&handover, 1, &[]);
        let position = list(&[(0, Offset::Offset(7)), (1, Offset::Offset(9))]);
        first.release(&partitions(&[0, 1]), Some(&position), 1);
        taken(&first, 2, &[0]);
        taken(&second, 2, &[]);
        assert_eq!(taken(&second, 3, &[1]), [(1, Offset::Invalid)]);

        // The group had removed the first instance before it noticed.
        first.release(&partitions(&[0]), None, 3);
        assert_eq!(taken(&second, 4, &[0]), [(0, Offset::Invalid)]);

        // Also before it took a partition that the second one had given up.
        let position = list(&[(0, Offset::Offset(7))]);
        second.release(&partitions(&[0]), Some(&position), 4);
        first.assigned(&partitions(&[0]), 5);
        assert_eq!(first.not_released(&partitions(&[0, 1])), partitions(&[1]));
        first.release(&partitions(&[0]), None, 5);
        assert_eq!(taken(&first, 6, &[0]), [(0, Offset::Invalid)]);
    }

    /// The second instance gets its partitions of generation 2 only after the
    /// first one gave up its own, because a third one joined.
    #[test]
    fn a_late_assignment_does_not_forget_the_partitions_of_the_next() {
        let handover = Handover::new(3);
        let first = reading(&handover, 0, &[0, 1, 2, 3]);
        let position = list(&[(0, Offset::Offset(10)), (1, Offset::Offset(20))]);
        taken(&first, 2, &[0, 1]);
        first.release(&partitions(&[0, 1]), Some(&position), 2);
        let second = handover.instance(1);
        taken(&second, 2, &[2, 3]);
        second.release(&partitions(&[2, 3]), Some(&list(&[])), 2);

        assert_eq!(taken(&first, 3, &[0]), [(0, Offset::Offset(10))]);
        taken(&handover.instance(2), 3, &[2, 3]);
        assert_eq!(taken(&second, 3, &[1]), [(1, Offset::Offset(20))]);
    }
}
