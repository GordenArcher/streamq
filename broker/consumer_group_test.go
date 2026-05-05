// Tests for ConsumerGroupRegistry.
//
// The key behaviours to verify:
//   - CommittedOffset returns -1 for unknown groups (new group sentinel)
//   - Commit advances the offset and is stored correctly
//   - Commit never goes backwards (protects against out-of-order acks)
//   - PurgeTopic removes all group state for a deleted topic
//   - All of the above are safe under concurrent access

package broker

import (
	"sync"
	"testing"
)

func TestCommittedOffset_ReturnsNegativeOneForUnknownGroup(t *testing.T) {
	reg := NewConsumerGroupRegistry()

	// Unknown topic + group, should return -1, the "never committed" sentinel.
	offset := reg.CommittedOffset("payments", "billing")
	if offset != -1 {
		t.Errorf("CommittedOffset for unknown group = %d, want -1", offset)
	}
}

func TestCommittedOffset_ReturnsNegativeOneForUnknownTopic(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	reg.Commit("known-topic", "group-a", 5)

	// Different topic, should return -1.
	offset := reg.CommittedOffset("unknown-topic", "group-a")
	if offset != -1 {
		t.Errorf("CommittedOffset for unknown topic = %d, want -1", offset)
	}
}

// TestCommit_StoresAndRetrievesOffset verifies the basic read-after-write
// contract: commit an offset, read it back.
func TestCommit_StoresAndRetrievesOffset(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	reg.Commit("payments", "billing", 42)

	offset := reg.CommittedOffset("payments", "billing")
	if offset != 42 {
		t.Errorf("CommittedOffset = %d, want 42", offset)
	}
}

// TestCommit_AdvancesOffset verifies that committing a higher offset
// replaces the stored one.
func TestCommit_AdvancesOffset(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	reg.Commit("t", "g", 10)
	reg.Commit("t", "g", 20)
	reg.Commit("t", "g", 15) // out-of-order, should be ignored

	offset := reg.CommittedOffset("t", "g")
	if offset != 20 {
		t.Errorf("CommittedOffset after out-of-order commit = %d, want 20", offset)
	}
}

// TestCommit_NeverGoesBackwards verifies the monotonic advance rule:
// committing an older offset must not overwrite a newer one.
// This protects against duplicate delivery caused by late acks.
func TestCommit_NeverGoesBackwards(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	reg.Commit("t", "g", 100)

	// Attempt to roll back.
	reg.Commit("t", "g", 50)

	offset := reg.CommittedOffset("t", "g")
	if offset != 100 {
		t.Errorf("CommittedOffset after rollback attempt = %d, want 100", offset)
	}
}

// TestCommit_IsolatedBetweenGroups verifies that commits to one group
// don't affect another group on the same topic.
func TestCommit_IsolatedBetweenGroups(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	reg.Commit("payments", "billing", 10)
	reg.Commit("payments", "analytics", 99)

	if o := reg.CommittedOffset("payments", "billing"); o != 10 {
		t.Errorf("billing offset = %d, want 10", o)
	}
	if o := reg.CommittedOffset("payments", "analytics"); o != 99 {
		t.Errorf("analytics offset = %d, want 99", o)
	}
}

// TestPurgeTopic_RemovesAllGroupsForTopic verifies that after a topic is
// deleted, all its group offsets are cleared and return -1.
func TestPurgeTopic_RemovesAllGroupsForTopic(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	reg.Commit("payments", "billing", 10)
	reg.Commit("payments", "analytics", 20)
	reg.Commit("events", "logger", 5) // different topic, must not be affected

	reg.PurgeTopic("payments")

	// payments groups should be gone.
	if o := reg.CommittedOffset("payments", "billing"); o != -1 {
		t.Errorf("billing after purge = %d, want -1", o)
	}
	if o := reg.CommittedOffset("payments", "analytics"); o != -1 {
		t.Errorf("analytics after purge = %d, want -1", o)
	}

	// Unrelated topic must be untouched.
	if o := reg.CommittedOffset("events", "logger"); o != 5 {
		t.Errorf("events/logger after purge = %d, want 5", o)
	}
}

// TestConsumerGroupRegistry_ConcurrentAccess verifies there are no data
// races when multiple goroutines commit and read offsets simultaneously.
// Run with: go test ./broker/... -race
func TestConsumerGroupRegistry_ConcurrentAccess(t *testing.T) {
	reg := NewConsumerGroupRegistry()
	const goroutines = 50

	var wg sync.WaitGroup
	wg.Add(goroutines * 2) // writers + readers

	// Concurrent writers
	for i := 0; i < goroutines; i++ {
		i := i
		go func() {
			defer wg.Done()
			reg.Commit("topic", "group", int64(i))
		}()
	}

	// Concurrent readers
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			reg.CommittedOffset("topic", "group")
		}()
	}

	wg.Wait()

	// Final offset must be >= 0 (some commit succeeded).
	offset := reg.CommittedOffset("topic", "group")
	if offset < 0 {
		t.Errorf("offset after concurrent commits = %d, want >= 0", offset)
	}
}
