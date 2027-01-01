///|
/// Temporal Window Join Operator for streaming stream-to-stream correlation.
///
/// Buffers records from two streams within a temporal window relative to event-time
/// and emits matched pairs that share matching partition keys.


///|
/// A translated threshold can lie outside the timestamp domain. Keeping
/// that distinction (rather than clamping) is necessary for strict cutoffs.
priv enum JoinThreshold {
  BelowDomain
  InDomain(Int64)
  AboveDomain
}

///|
fn join_shift_add(value : Int64, delta : Int64) -> JoinThreshold {
  let low = -9223372036854775807L - 1L
  let high = 9223372036854775807L
  if delta > 0L && value > high - delta {
    AboveDomain
  } else if delta < 0L && value < low - delta {
    BelowDomain
  } else {
    InDomain(value + delta)
  }
}

///|
fn join_shift_sub(value : Int64, delta : Int64) -> JoinThreshold {
  let low = -9223372036854775807L - 1L
  let high = 9223372036854775807L
  // Avoid negating delta: MIN has no representable positive counterpart.
  if delta > 0L && value < low + delta {
    BelowDomain
  } else if delta < 0L && value > high + delta {
    AboveDomain
  } else {
    InDomain(value - delta)
  }
}

///|
fn join_at_least(time : Int64, threshold : JoinThreshold) -> Bool {
  match threshold {
    BelowDomain => true
    AboveDomain => false
    InDomain(value) => time >= value
  }
}

///|
fn join_at_most(time : Int64, threshold : JoinThreshold) -> Bool {
  match threshold {
    BelowDomain => false
    AboveDomain => true
    InDomain(value) => time <= value
  }
}

///|
fn join_strictly_after(time : Int64, threshold : JoinThreshold) -> Bool {
  match threshold {
    BelowDomain => true
    AboveDomain => false
    InDomain(value) => time > value
  }
}

///|
/// Temporal interval window join operator.
pub struct TemporalJoinOperator {
  name : String
  lower_bound : @types.Duration
  upper_bound : @types.Duration
  mut left_buffer : Map[String, Array[@types.StreamRecord]]
  mut right_buffer : Map[String, Array[@types.StreamRecord]]
  metrics : OperatorMetrics
  mut watermark_seen : Bool
  mut candidate_probes : Int64
}

///|
/// Creates a TemporalJoinOperator with symmetric or asymmetric time bounds.
pub fn TemporalJoinOperator::new(
  name : String,
  lower_bound : @types.Duration,
  upper_bound : @types.Duration,
) -> TemporalJoinOperator {
  {
    name,
    lower_bound,
    upper_bound,
    left_buffer: Map([]),
    right_buffer: Map([]),
    metrics: OperatorMetrics::new(),
    watermark_seen: false,
    candidate_probes: 0L,
  }
}

///|
/// Processes a record arriving from the Left stream.
pub fn TemporalJoinOperator::process_left(
  self : TemporalJoinOperator,
  record : @types.StreamRecord,
  out : Collector,
) -> Unit {
  self.metrics.record_in()
  if record.is_data() {
    let key = record.get_key()
    let ts = record.get_timestamp()
    if self.watermark_seen && ts <= self.metrics.current_watermark.get_timestamp() {
      self.metrics.record_drop()
      return
    }
    let min_ts = join_shift_sub(ts.to_micros(), self.lower_bound.to_micros())
    let max_ts = join_shift_add(ts.to_micros(), self.upper_bound.to_micros())

    // Only records sharing the key can match, in original arrival order.
    match self.right_buffer.get(key) {
      Some(bucket) =>
        for i = 0; i < bucket.length(); i = i + 1 {
          self.candidate_probes = self.candidate_probes + 1L
          let r_entry = bucket[i]
          let r_ts = r_entry.get_timestamp()
          if join_at_least(r_ts.to_micros(), min_ts) && join_at_most(r_ts.to_micros(), max_ts) {
            let joined_payload = @types.EventPayload::map([
              ("left", record.get_payload()),
              ("right", r_entry.get_payload()),
            ])
            self.metrics.record_out()
            out.collect(@types.StreamRecord::data(key, ts, joined_payload))
          }
        }
      None => ()
    }
    match self.left_buffer.get(key) {
      Some(bucket) => bucket.push(record)
      None => self.left_buffer[key] = [record]
    }
  }
}

///|
/// Processes a record arriving from the Right stream.
pub fn TemporalJoinOperator::process_right(
  self : TemporalJoinOperator,
  record : @types.StreamRecord,
  out : Collector,
) -> Unit {
  self.metrics.record_in()
  if record.is_data() {
    let key = record.get_key()
    let ts = record.get_timestamp()
    if self.watermark_seen && ts <= self.metrics.current_watermark.get_timestamp() {
      self.metrics.record_drop()
      return
    }
    let min_ts = join_shift_sub(ts.to_micros(), self.upper_bound.to_micros())
    let max_ts = join_shift_add(ts.to_micros(), self.lower_bound.to_micros())

    // Preserve the opposite encounter order even for out-of-order event time.
    match self.left_buffer.get(key) {
      Some(bucket) =>
        for i = 0; i < bucket.length(); i = i + 1 {
          self.candidate_probes = self.candidate_probes + 1L
          let l_entry = bucket[i]
          let l_ts = l_entry.get_timestamp()
          if join_at_least(l_ts.to_micros(), min_ts) && join_at_most(l_ts.to_micros(), max_ts) {
            let joined_payload = @types.EventPayload::map([
              ("left", l_entry.get_payload()),
              ("right", record.get_payload()),
            ])
            self.metrics.record_out()
            out.collect(@types.StreamRecord::data(key, ts, joined_payload))
          }
        }
      None => ()
    }
    match self.right_buffer.get(key) {
      Some(bucket) => bucket.push(record)
      None => self.right_buffer[key] = [record]
    }
  }
}

///|
/// Advances watermark and purges expired entries from both buffers.
pub fn TemporalJoinOperator::on_watermark(
  self : TemporalJoinOperator,
  wm : @types.Watermark,
) -> Unit {
  if self.watermark_seen && wm <= self.metrics.current_watermark {
    self.metrics.record_drop()
    return
  }
  self.watermark_seen = true
  self.metrics.update_watermark(wm)

  // Left t can match a future right timestamp at most t + upper.
  // Right t can match a future left timestamp at most t + lower.
  // The aligned watermark is inclusive, so equality is already complete.
  let left_cutoff = join_shift_sub(wm.get_timestamp().to_micros(), self.upper_bound.to_micros())
  let right_cutoff = join_shift_sub(wm.get_timestamp().to_micros(), self.lower_bound.to_micros())

  self.left_buffer = retained_join_buckets(self.left_buffer, left_cutoff)
  self.right_buffer = retained_join_buckets(self.right_buffer, right_cutoff)
}

///|
/// Count of opposite-buffer records visited during data arrival.
pub fn TemporalJoinOperator::probe_count(self : TemporalJoinOperator) -> Int64 {
  self.candidate_probes
}

///|
/// Compact each bucket independently and discard expired keys entirely.
/// Watermarks do not emit pairs, so cross-key iteration order is irrelevant.
fn retained_join_buckets(
  buffer : Map[String, Array[@types.StreamRecord]],
  cutoff : JoinThreshold,
) -> Map[String, Array[@types.StreamRecord]] {
  let retained : Map[String, Array[@types.StreamRecord]] = Map([])
  for key, bucket in buffer {
    let kept : Array[@types.StreamRecord] = []
    for i = 0; i < bucket.length(); i = i + 1 {
      if join_strictly_after(bucket[i].get_timestamp().to_micros(), cutoff) {
        kept.push(bucket[i])
      }
    }
    if kept.length() > 0 {
      retained[key] = kept
    }
  }
  retained
}

///|
fn join_buffer_length(buffer : Map[String, Array[@types.StreamRecord]]) -> Int {
  let mut count = 0
  for _, bucket in buffer {
    count = count + bucket.length()
  }
  count
}

///|
/// Returns total retained records on either side, not the number of keys.
pub fn TemporalJoinOperator::buffered_counts(self : TemporalJoinOperator) -> (Int, Int) {
  (join_buffer_length(self.left_buffer), join_buffer_length(self.right_buffer))
}
