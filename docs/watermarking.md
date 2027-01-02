# Event-Time Watermarking and Out-of-Order Semantics

In distributed stream processing, network delays, distributed clock skews, and partition rebalancing cause events to arrive out of chronological order. Weir separates system wall-clock processing time from event-time, employing low-overhead monotonic watermarks to establish completeness guarantees for stateful operators.

## Theoretical Foundations

A stream $S$ is an infinite sequence of records:
$$S = \langle (e_1, t_1), (e_2, t_2), \dots, (e_n, t_n) \rangle$$
where each event $e_i$ is tagged with an event timestamp $t_i \in \mathbb{R}^+$ generated at the event origin (e.g., GPS sensor, order entry gateway).

In the physical runtime, records arrive at an operator at processing times:
$$\tau_1 \le \tau_2 \le \dots \le \tau_n$$
Because of network latency jitter $\delta_i$, it is common for $t_i > t_j$ when $\tau_i < \tau_j$.

### Definition: Monotonic Watermark
A watermark $W(t)$ is a monotonic control signal embedded into the stream asserting that no subsequent records with event timestamp $t' \le t$ will arrive:
$$\forall (e', t') \text{ arriving at } \tau' > \tau_{W(t)}, \quad t' > t$$

When an operator observes watermark $W(t)$, it concludes that all events belonging to windows with upper bound $w_{\text{end}} \le t$ have arrived. The operator can safely materialize the window computation and reclaim its memory state. The native window operator enforces this inclusive completeness contract for tumbling, sliding and session modes: events at or below a seen watermark are dropped (including events that could also belong to a still-open sliding interval), and duplicate or regressive marks are not forwarded. The first watermark is tracked separately from the initial sentinel. No allowed-lateness or retrospective correction policy is implied.

```mermaid
sequenceDiagram
    autonumber
    participant Source as Source Partition
    participant Generator as Watermark Generator
    participant Aligner as Partition Aligner
    participant Operator as Window Operator

    Source->>Generator: Record(key=A, ts=100)
    Generator->>Aligner: Record(key=A, ts=100)
    Source->>Generator: Record(key=B, ts=130)
    Note over Generator: High water update: max_ts = 130
    Generator->>Aligner: Watermark(ts = 130 - bound)
    Aligner->>Operator: Aligned Watermark = min(all partitions)
    Note over Operator: Fire all windows where window_end <= Watermark
    Operator->>Operator: Purge state for expired windows
```

## Bounded Out-of-Orderness Model

Real-world event latency exhibits bounded jitter. If maximum network delay is bounded by constant $\Delta$, the generator establishes:
$$W(\tau) = \max_{i \le n(\tau)} \{t_i\} - \Delta$$

In Weir, `BoundedOutOfOrdernessGenerator` tracks the observed high-water mark with microsecond granularity:
- As new records arrive, `observed_max = max(observed_max, record.timestamp)`.
- When emitting punctuation marks, `watermark = observed_max - max_delay`.
- Monotonicity is strictly enforced: $W_{k+1} \ge W_k$. If an event arrives with timestamp less than `observed_max`, the emitted watermark never regresses.

## Multi-Partition Minimum Alignment Theorem

When an operator consumes from $M$ parallel channels $C_1, C_2, \dots, C_M$, each channel progresses at an independent rate due to source skew or load variance.

**Theorem (Partition Alignment Safety):**
Let $W_m(\tau)$ be the current watermark received on channel $C_m$. To guarantee that no window $[w_{\text{start}}, w_{\text{end}})$ fires before all upstream partitions have observed all events $t \le w_{\text{end}}$, the operator's effective watermark $W_{\text{eff}}(\tau)$ must satisfy:
$$W_{\text{eff}}(\tau) = \min_{m \in \{1, \dots, M\}} \{ W_m(\tau) \}$$

*Proof:*
Suppose for contradiction that $W_{\text{eff}}(\tau) > \min_{m} \{ W_m(\tau) \}$. Let $k = \arg\min_m \{ W_m(\tau) \}$, meaning $W_k(\tau) < W_{\text{eff}}(\tau)$.
Because channel $C_k$ is only guaranteed complete up to $W_k(\tau)$, there may exist a pending in-flight record $(e^*, t^*)$ on channel $C_k$ such that:
$$W_k(\tau) < t^* \le W_{\text{eff}}(\tau)$$
If a window $[w_{\text{start}}, w_{\text{end}})$ exists where $w_{\text{end}} = W_{\text{eff}}(\tau)$, the operator would fire and purge that window. When $(e^*, t^*)$ eventually arrives on channel $C_k$, its window is already closed and purged, resulting in data loss or incomplete aggregation.
Therefore, safety requires $W_{\text{eff}}(\tau) = \min_{m} \{ W_m(\tau) \}$. $\blacksquare$

### Handling Channel Idleness
When an upstream partition produces no data, naive minimum alignment blocks pipeline progress because its watermark remains frozen. Weir implements an idle channel timeout:
- If a channel produces no records or heartbeats within `idle_timeout`, the tracker temporarily masks that channel from the minimum calculation.
- As soon as a record arrives on the idle channel, it is automatically unmasked and integrated back into the alignment set.

## Late Data Policy and Dead-Letter Routing

When network partitions or device disconnections exceed the bounded out-of-orderness threshold $\Delta$, a record arrives with:
$$t_{\text{record}} < W_{\text{eff}}(\tau)$$

Weir provides three configurable strategies via `LateDataHandler`:
1. **Drop**: The record is silently discarded to protect state integrity, updating the `dropped_late_records` telemetry counter.
2. **Dead-Letter Side Output**: The late record is tagged and forwarded to an auxiliary `side_output` sink for post-hoc correction or audit logging.
3. **Allowed Lateness Accumulation**: Window state is retained for an additional duration $\Delta_{\text{allowed}}$. Late events trigger secondary incremental updates.

## Local session-window replay

The keyed session operator merges intervals that touch, using one fixed positive gap. It emits and removes complete intervals on an inclusive watermark, rejects later-arriving data at or before that watermark, and suppresses duplicate or regressing session watermarks. This stricter contract is scoped to session mode; fixed-window operators retain their existing behavior.

Run `moon run cmd/session-replay` to inspect the actual native summaries, forwarded watermarks and active-window counts for every history of length zero through four over four synthetic records and three control markers. Every history ends with a final watermark. The records use two keys, integer values and timestamps in seconds; receipt timestamps are milliseconds. `python3 tools/session_replay_verify.py` creates a deterministic source-only archive, executes the native tests and replay in an isolated extracted directory, and checks every output against an independent literal tick oracle. Use `--archive session-source.zip` to save the verified, independently runnable source subset without overwriting any existing file. These are bounded offline controls, not production stream ingestion or a distributed throughput benchmark.


### Asymmetric interval join retention

For a left event at time L, the accepted right interval is
[L - lower, L + upper]. Equivalently a right event at time R admits
left events in [R - upper, R + lower]. Given one inclusive watermark W
already aligned across both inputs, no future on-time right event can
join left L when L + upper <= W. Symmetrically a right R is expired when
R + lower <= W. Therefore the two buffer cutoffs are W - upper and
W - lower respectively, and equality is expired. Applying the shorter
cutoff to both sides may discard a still-matchable event.

The interval join now rejects data at or below a seen watermark and
duplicate/regressive watermarks, with a separate first-mark flag.
The caller supplies an aligned mark, not an individual input frontier.
Join thresholds preserve out-of-domain comparisons as described below;
other timestamp/duration operations remain outside this guarantee. This is
not an allowed-lateness model.

The native tests enumerate retained records independently for 16
asymmetric bound pairs, exercise actual future joins on each side,
and check equality, late records, and regressive marks. The join partitions each side into keyed arrays that retain encounter order.
Only the opposite bucket with the incoming record's key is scanned; empty
buckets are removed during watermark compaction.


### Keyed temporal correlation

Each retained record appears in exactly one bucket of its own side. By
induction on arrival, a bucket is the restriction of the original encounter
sequence to one key: append preserves that restriction, and watermark
compaction filters each bucket in order using the same asymmetric cutoff.
Since an interval match requires identical keys, probing only that bucket
enumerates exactly the same candidates that the literal global scan could
emit, in the same order and with the same payloads and arrival timestamps.
Watermark compaction emits no join output; iteration order across buckets
does not affect the observable records. An empty bucket is removed rather
than kept as a permanently growing key index.

For an incoming key k with n_k retained records on the opposite side,
arrival work is expected O(1 + n_k) hash lookup and scan, versus O(N) for
N total opposite records, excluding payload construction and key hashing
cost. A watermark visits each retained record once, O(N + K) with K
active keys. Transient compaction storage is O(N + K); the single-key case
gets no scan reduction and still pays the map lookup overhead.

The native candidate-probe counter counts actual opposite records visited,
not hash operations or elapsed time. The baseline tests measured 65,536
visits for 256 probes over 256 buffered rows, for both one key and 256
distinct keys. The indexed regression requires 65,536 visits for the
single-key workload and 256 for distinct keys, preserving every output
position. A separate literal global-buffer oracle checks 16 asymmetric
bound pairs across 48 data arrivals each, with mixed keys, out-of-order
event timestamps, inclusive watermarks, late drops, retained counts and
exact payload order. These are bounded algorithm-work and correctness
checks, not a claim of 256x wall-clock speedup or distributed exactly-once
execution.

### Exact comparisons at integer timestamp limits

The join stores signed 64-bit microseconds. Ordinary fixed-width addition
can wrap an upper endpoint past the minimum timestamp, producing an empty
or spurious interval; subtracting a duration from a watermark can similarly
wrap below the minimum. Saturating a strict retention cutoff is also wrong:
if the exact threshold lies below the domain, even the minimum timestamp
must be retained. An endpoint is therefore translated once per arrival or
watermark into one of three ordered states: below-domain, exact Int64, or
above-domain. Overflow detection compares against safe rearranged bounds
before arithmetic. For addition with positive delta d, overflow occurs iff
x > MAX - d; for negative d, underflow iff x < MIN - d. Subtraction uses
MIN + d or MAX + d, so even a delta of MIN is never negated.

An inclusive lower comparison against below-domain is always true; against
above-domain it is always false. Upper comparisons are dual, and a strict
retention comparison obeys the same three-state ordering. This is exactly
the comparison to the mathematical integer x +/- d, without allocating an
arbitrary-precision number or changing the record/key representation. The
keyed scan retains its O(1 + n_k) expected visit bound, with constant-time
threshold comparisons; no wall-clock speedup is claimed.

The native golden fixtures use unbounded integer differences for 1,225
pairs of timestamps and nonnegative asymmetric bounds (2,450 arrival
orders) and 245 inclusive retention cases, including the signed minimum
and maximum. Existing ordinary-range, keyed-probe, late-event and replay
checks remain. The guarantee is scoped to temporal-join comparisons, not
all raw timestamp constructors or other window arithmetic.

### Representable fixed-window endpoints

For a positive period p, the event phase is ((t mod p) - (offset mod p)) mod p, with both residues normalized to [0,p). Subtracting reduced residues is safe in signed 64-bit arithmetic even when t-offset is not. A sliding window whose start is t-d contains the event exactly when 0 <= d < size. Iterate that distance by the positive slide, checking before its addition and before constructing each exact endpoint. At signed representation boundaries, omit only intervals whose start or end cannot be represented; do not clip intervals or wrap an end into the past. Nonpositive durations produce no intervals, and a session requires a representable t+gap. Tests use literal endpoint oracles at both signed extremes and ordinary hopping gaps. This contract concerns these assigners, not general timestamp/duration arithmetic.

The native suite also enumerates 2,352 small signed cases over fixed widths, offsets, slides and timestamps, using linear enumeration of literal interval boundaries rather than the production residue formula.

### Session interval connected components

For well-formed intervals, sort the original indices by (start,end) and
sweep from left to right. A component's enclosing endpoint is the maximum
end seen so far. If the next start is at most that endpoint, the interval
touches or overlaps some member of the component and extends the same
component. If its start is greater, no later start can reconnect to that
component. Thus the sweep identifies exactly the transitive component of
the incoming session. Mark indices in that component, then emit retired
entries in their original order, preserving duplicate identities and
touching zero-length endpoints. Inverted interval input retains the older
fixed-point behavior rather than assuming an ordering contract it violates.

The stable bottom-up merge sort costs O(n log n) work and O(n) auxiliary
storage for n existing intervals plus the candidate. Component selection
and original-order emission cost O(n). The former repeated scan took
quadratic work for reverse-ordered chains. The private structural work
counter counts initialization, sort emissions, sweep and output visits
for the candidate, and initialization/full-pass/output visits for the
baseline. On 512 contiguous reverse-ordered intervals, the native
baseline visited 263,680 entries and the sweep recorded 7,181 work units
(about 36.7x fewer), with the same enclosing interval and all 512 retired
entries in original order. This is an algorithm-work comparison, not a
wall-time benchmark. A separate graph reachability oracle covers 160
mixed interval fixtures and explicit duplicate/touching controls.
Existing state-consumer membership scans are unchanged; this result is
not an end-to-end streaming operator complexity claim.


## Exact retirement membership after session closure

A session merge identifies the transitive component of intervals that touch
or overlap the arriving interval, and returns the retired identities in
original active-list order. The consumer must not equate interval intersection
with identity: two different end times can overlap or share a start without
being equal, and callers can construct a MergeResult with duplicate or
inverted intervals.

The retirement index copies those identities and stably sorts by the
lexicographic pair (start, end). This ordering agrees with exact TimeWindow
equality even for inverted bounds. Binary search maintains a half-open
candidate range [lo, hi); each comparison discards the half that cannot
contain the requested pair. A successful equality test is the only way to
declare an interval retired. Duplicate retired identities need not be removed:
membership is a Boolean predicate, while the original active list determines
the number and order of removed state entries.

For k retired windows and n active windows, the copied index costs O(k log k)
work and O(k) auxiliary storage, and each lookup costs O(log k) worst-case
visits. The original O(n k) scan is replaced by O(k log k + n log k).
The keyed state collector applies the key check before membership and still
accumulates count and sum in the original active order. Thus neither a
foreign key with the same endpoints nor repeated active identities alter
the aggregation semantics. In particular, floating-point sums are not
reassociated by sorting.

The native 512-window reverse-chain control counted 131,328 entry
comparisons in the original membership pass and 9,227 structural work units
after indexing (including copies, merge passes and binary-search visits).
The result is identical. This is a work-count comparison, not a wall-clock
or end-to-end throughput measurement. Permanent controls also cover
duplicate and inverted caller-constructed retirement identities, other-key
states with identical endpoints, a cancellation-sensitive aggregate sum in
original order, and the existing detached session-replay oracle.

### Disconnected session insertion

Before allocating a sort buffer, scan the existing intervals once, validating
both endpoints and testing whether the incoming interval has an incident edge
in the closed-overlap graph: candidate.start <= existing.end and
existing.start <= candidate.end. If no such edge exists, the candidate is an
isolated vertex. A path from it to another interval must start with an
incident edge, so no transitive chain can retire an existing interval.
Return the candidate unchanged and an empty retirement list. Inverted bounds
still use the legacy fixed-point implementation. Any touching interval,
including a zero-length endpoint, continues through the existing exact
component sweep.

For n well-formed existing intervals, this disconnected path needs exactly n
structural visits and constant auxiliary space, rather than sorting n+1
interval indices. A connected candidate adds at most one linear validation
pass to the previous O(n log n) path. Native fixtures cover insertion before,
after and in an interior gap of 1,024 disjoint, reverse-ordered intervals and
compare against independent graph reachability. The window operator still
scans its active state by key; this improvement is specific to the actual
session component merge and does not establish an end-to-end throughput gain.


### Encapsulated keyed active windows

The replay entrypoints use KeyedWindowOperator, while the public legacy
WindowOperator retains its exposed active-window array. The keyed operator
maintains private per-key arrays in encounter order. Only the matching key
is consulted during arrival. Fixed-window updates preserve the original
sequence identity; a new or merged session receives a fresh monotonic
identity. At watermark, visiting all active buckets and sorting completed
entries by identity restores the global order of the former flat list.
Aggregation never occurs in sorted order, preserving floating-point
association and duplicate encounter semantics. Empty keys are discarded.
The rare signed counter exhaustion compacts all live identities in their
original relative order before assigning another identity. An empty state
resets the counter.

For N total active windows, k matching-key windows and F completed windows,
arrival lookup visits O(k) entries (plus session component/membership work),
instead of O(N). Watermark work is O(N + F log F), with O(N) retained state
and O(F) sorting scratch. This deliberately trades watermark sorting for
bounded unrelated-key arrival work; a single hot key still has O(k) scans.
The probe counter counts only actual data-arrival bucket visits, not hash
cost, sorting, component work or wall time. Native controls compare full
ordered outputs with the original operator for 4,096 unrelated keys, repeated
hot-key values and forced sequence compaction; the existing fixed/session
replay oracles separately check externally visible event-time behavior.
