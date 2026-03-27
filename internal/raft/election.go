package raft

// election.go — Adaptive election timer and election initiation helpers.
//
// The election timer uses a randomised timeout in [ElectionTickMin, ElectionTickMax).
// If a node repeatedly fails to win an election (split votes), the upper bound
// is widened by adaptiveBackoffDelta ticks (up to adaptiveBackoffCeiling) to
// spread candidates further apart in time and break the symmetry.

const (
	// adaptiveBackoffDelta is how many extra ticks are added to the upper bound
	// after a failed election.
	adaptiveBackoffDelta = 5

	// adaptiveBackoffCeiling is the maximum upper bound (4x default max).
	adaptiveBackoffCeiling = DefaultElectionTickMax * 4
)

// tick advances the timer by one tick and returns true when expired.
func (t *electionTimer) tick() bool {
	t.elapsed++
	return t.elapsed >= t.timeout
}

// reset picks a new random timeout and resets the elapsed counter.
func (t *electionTimer) reset() {
	span := t.maxTicks - t.minTicks
	if span <= 1 {
		t.timeout = t.minTicks
	} else {
		t.timeout = t.minTicks + t.rng.Intn(span)
	}
	t.elapsed = 0
}

// backoff widens the timeout window after a failed election.
func (t *electionTimer) backoff() {
	t.maxTicks += adaptiveBackoffDelta
	if t.maxTicks > adaptiveBackoffCeiling {
		t.maxTicks = adaptiveBackoffCeiling
	}
	t.reset()
}

// shrink returns the window to its original base max (called when a stable
// leader is detected).
func (t *electionTimer) shrink(baseMax int) {
	if t.maxTicks > baseMax {
		t.maxTicks = baseMax
	}
}

// remaining returns how many ticks remain until the next timeout.
func (t *electionTimer) remaining() int {
	r := t.timeout - t.elapsed
	if r < 0 {
		return 0
	}
	return r
}
