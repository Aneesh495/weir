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
  left_buffer : Array[@types.StreamRecord]
  right_buffer : Array[@types.StreamRecord]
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
    left_buffer: [],
    right_buffer: [],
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

    // Probe right buffer for matching keys within [min_ts, max_ts]
    for i = 0; i < self.right_buffer.length(); i = i + 1 {
      self.candidate_probes = self.candidate_probes + 1L
      let r_entry = self.right_buffer[i]
      if r_entry.get_key() == key {
        let r_ts = r_entry.get_timestamp()
        if r_ts >= min_ts && r_ts <= max_ts {
          let joined_payload = @types.EventPayload::map([
            ("left", record.get_payload()),
            ("right", r_entry.get_payload()),
          ])
          let joined_rec = @types.StreamRecord::data(key, ts, joined_payload)
          self.metrics.record_out()
          out.collect(joined_rec)
        }
      }
    }

    self.left_buffer.push(record)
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

    // Probe left buffer for matching keys within [min_ts, max_ts]
    for i = 0; i < self.left_buffer.length(); i = i + 1 {
      self.candidate_probes = self.candidate_probes + 1L
      let l_entry = self.left_buffer[i]
      if l_entry.get_key() == key {
        let l_ts = l_entry.get_timestamp()
        if l_ts >= min_ts && l_ts <= max_ts {
          let joined_payload = @types.EventPayload::map([
            ("left", l_entry.get_payload()),
            ("right", record.get_payload()),
          ])
          let joined_rec = @types.StreamRecord::data(key, ts, joined_payload)
          self.metrics.record_out()
          out.collect(joined_rec)
        }
      }
    }

    self.right_buffer.push(record)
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

  let new_left : Array[@types.StreamRecord] = []
  for i = 0; i < self.left_buffer.length(); i = i + 1 {
    if self.left_buffer[i].get_timestamp() > left_cutoff {
      new_left.push(self.left_buffer[i])
    }
  }
  self.left_buffer.clear()
  for i = 0; i < new_left.length(); i = i + 1 {
    self.left_buffer.push(new_left[i])
  }

  let new_right : Array[@types.StreamRecord] = []
  for i = 0; i < self.right_buffer.length(); i = i + 1 {
    if self.right_buffer[i].get_timestamp() > right_cutoff {
      new_right.push(self.right_buffer[i])
    }
  }
  self.right_buffer.clear()
  for i = 0; i < new_right.length(); i = i + 1 {
    self.right_buffer.push(new_right[i])
  }
}

///|
/// Count of opposite-buffer records visited during data arrival.
pub fn TemporalJoinOperator::probe_count(self : TemporalJoinOperator) -> Int64 {
  self.candidate_probes
}
