package raft

import "math/rand"

// electionTimer manages the adaptive election timeout described in §9.3.
//
// The base timeout is randomly chosen from [minTicks, maxTicks] on each reset.
// When a node's election is repeatedly disrupted (e.g. because another node
// keeps winning) the upper bound is widened, spreading nodes further apart in
// time to reduce contention.  This is the "adaptive election timer" optimisation.
type electionTimer struct {
	// elapsed is the number of ticks since the last reset.
	elapsed int
	// timeout is the current randomly chosen timeout in ticks.
	timeout int
	// minTicks and maxTicks bound the random window.
	minTicks int
	maxTicks int
	// rng is the per-node random source (seeded from node ID hash for determinism in tests).
	rng *rand.Rand
}

// newElectionTimer creates a timer with the given tick range and random source.
func newElectionTimer(minTicks, maxTicks int, rng *rand.Rand) *electionTimer {
	t := &electionTimer{
		minTicks: minTicks,
		maxTicks: maxTicks,
		rng:      rng,
	}
	t.reset()
	return t
}

// tick advances the timer by one logical tick and returns true when the
// election timeout has been reached.
func (t *electionTimer) tick() bool {
	t.elapsed++
	return t.elapsed >= t.timeout
}

// reset randomises the timeout and resets the elapsed counter.
// Must be called on receiving a heartbeat or granting a vote.
func (t *electionTimer) reset() {
	span := t.maxTicks - t.minTicks
	if span <= 0 {
		t.timeout = t.minTicks
	} else {
		t.timeout = t.minTicks + t.rng.Intn(span)
	}
	t.elapsed = 0
}

// resetAdaptive widens the max window by delta ticks (up to a ceiling).
// Called when a candidate loses an election to avoid immediately clashing again.
func (t *electionTimer) resetAdaptive(delta, ceiling int) {
	newMax := t.maxTicks + delta
	if newMax > ceiling {
		newMax = ceiling
	}
	t.maxTicks = newMax
	t.reset()
}

// shrinkAdaptive reduces the max window back towards the base after a period
// of stability (i.e., when a leader is established).
func (t *electionTimer) shrinkAdaptive(baseMax int) {
	if t.maxTicks > baseMax {
		t.maxTicks = baseMax
	}
}

// remaining returns the ticks until the next timeout.
func (t *electionTimer) remaining() int {
	r := t.timeout - t.elapsed
	if r < 0 {
		return 0
	}
	return r
}
