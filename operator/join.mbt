///|
/// Temporal Window Join Operator for streaming stream-to-stream correlation.
///
/// Buffers records from two streams within a temporal window relative to event-time
/// and emits matched pairs that share matching partition keys.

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
    let min_ts = ts.sub_duration(self.lower_bound)
    let max_ts = ts.add_duration(self.upper_bound)

    // Only records sharing the key can match, in original arrival order.
    match self.right_buffer.get(key) {
      Some(bucket) =>
        for i = 0; i < bucket.length(); i = i + 1 {
          self.candidate_probes = self.candidate_probes + 1L
          let r_entry = bucket[i]
          let r_ts = r_entry.get_timestamp()
          if r_ts >= min_ts && r_ts <= max_ts {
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
    let min_ts = ts.sub_duration(self.upper_bound)
    let max_ts = ts.add_duration(self.lower_bound)

    // Preserve the opposite encounter order even for out-of-order event time.
    match self.left_buffer.get(key) {
      Some(bucket) =>
        for i = 0; i < bucket.length(); i = i + 1 {
          self.candidate_probes = self.candidate_probes + 1L
          let l_entry = bucket[i]
          let l_ts = l_entry.get_timestamp()
          if l_ts >= min_ts && l_ts <= max_ts {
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
  let left_cutoff = wm.get_timestamp().sub_duration(self.upper_bound)
  let right_cutoff = wm.get_timestamp().sub_duration(self.lower_bound)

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
  cutoff : @types.Timestamp,
) -> Map[String, Array[@types.StreamRecord]] {
  let retained : Map[String, Array[@types.StreamRecord]] = Map([])
  for key, bucket in buffer {
    let kept : Array[@types.StreamRecord] = []
    for i = 0; i < bucket.length(); i = i + 1 {
      if bucket[i].get_timestamp() > cutoff {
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
