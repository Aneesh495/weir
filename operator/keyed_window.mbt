///|
/// Encapsulated keyed window aggregation, with the same emission order as
/// WindowOperator. No mutable active-state array is exposed to callers.
struct KeyedWindowOperator {
  assigner : (@types.Timestamp) -> Array[@window.TimeWindow]
  session_mode : Bool
  mut watermark_seen : Bool
  mut buckets : Map[String, Array[OrderedWindow]]
  mut next_order : Int64
  mut active_count : Int
  mut candidate_probes : Int64
  metrics : OperatorMetrics
}

///|
priv struct OrderedWindow {
  mut order : Int64
  state : ActiveWindowState
}

///|
pub fn KeyedWindowOperator::new(assigner : (@types.Timestamp) -> Array[@window.TimeWindow]) -> KeyedWindowOperator {
  { assigner, session_mode: false, watermark_seen: false, buckets: Map([]), next_order: 0L, active_count: 0, candidate_probes: 0L, metrics: OperatorMetrics::new() }
}

///|
pub fn KeyedWindowOperator::new_session(gap : @types.Duration) -> KeyedWindowOperator {
  let assigner = @window.SessionEventTimeWindows::with_gap(gap)
  { assigner: fn(ts) { assigner.assign_windows(ts) }, session_mode: true, watermark_seen: false, buckets: Map([]), next_order: 0L, active_count: 0, candidate_probes: 0L, metrics: OperatorMetrics::new() }
}

///|
fn ordered_windows(rows : Array[OrderedWindow]) -> Array[OrderedWindow] {
  let mut sorted = rows
  let n = rows.length()
  let mut width = 1
  while width < n {
    let next : Array[OrderedWindow] = []
    let mut left = 0
    while left < n {
      let middle = if width > n - left { n } else { left + width }
      let stop = if width > n - middle { n } else { middle + width }
      let mut i = left
      let mut j = middle
      while i < middle || j < stop {
        if j >= stop || (i < middle && sorted[i].order <= sorted[j].order) {
          next.push(sorted[i])
          i = i + 1
        } else {
          next.push(sorted[j])
          j = j + 1
        }
      }
      left = stop
    }
    sorted = next
    width = if width > n - width { n } else { width * 2 }
  }
  sorted
}

///|
fn KeyedWindowOperator::allocate_order(self : KeyedWindowOperator) -> Int64 {
  if self.next_order == 9223372036854775807L {
    let active : Array[OrderedWindow] = []
    for _, bucket in self.buckets {
      for entry in bucket { active.push(entry) }
    }
    let sorted = ordered_windows(active)
    self.next_order = 0L
    for entry in sorted {
      entry.order = self.next_order
      self.next_order = self.next_order + 1L
    }
  }
  let order = self.next_order
  self.next_order = order + 1L
  order
}

///|
fn KeyedWindowOperator::state_for(self : KeyedWindowOperator, key : String, win : @window.TimeWindow) -> ActiveWindowState {
  let bucket = match self.buckets.get(key) {
    Some(rows) => rows
    None => []
  }
  if !self.session_mode {
    for entry in bucket {
      self.candidate_probes = self.candidate_probes + 1L
      if entry.state.window == win { return entry.state }
    }
    let state : ActiveWindowState = { key, window: win, count: 0L, sum: 0.0 }
    let order = self.allocate_order()
    bucket.push({ order, state })
    self.buckets[key] = bucket
    self.active_count = self.active_count + 1
    return state
  }
  let intervals : Array[@window.TimeWindow] = []
  for entry in bucket {
    self.candidate_probes = self.candidate_probes + 1L
    intervals.push(entry.state.window)
  }
  let merge = @window.SessionWindowMerger::merge(intervals, win)
  let retired = @window.SessionWindowMerger::retired_membership(merge)
  let state : ActiveWindowState = { key, window: merge.merged_window, count: 0L, sum: 0.0 }
  let kept : Array[OrderedWindow] = []
  for entry in bucket {
    self.candidate_probes = self.candidate_probes + 1L
    if retired(entry.state.window) {
      state.count = state.count + entry.state.count
      state.sum = state.sum + entry.state.sum
      self.active_count = self.active_count - 1
    } else {
      kept.push(entry)
    }
  }
  let order = self.allocate_order()
  kept.push({ order, state })
  self.buckets[key] = kept
  self.active_count = self.active_count + 1
  state
}

///|
pub fn KeyedWindowOperator::process_element(self : KeyedWindowOperator, record : @types.StreamRecord, out : Collector) -> Unit {
  self.metrics.record_in()
  if record.is_data() {
    if self.watermark_seen && record.get_timestamp() <= self.metrics.current_watermark.get_timestamp() {
      self.metrics.record_drop()
      return
    }
    let value = window_value(record)
    for win in (self.assigner)(record.get_timestamp()) {
      let state = self.state_for(record.get_key(), win)
      state.count = state.count + 1L
      state.sum = state.sum + value
    }
  } else if record.is_watermark() {
    let wm = @types.Watermark::from_timestamp(record.get_timestamp())
    if self.watermark_seen && wm <= self.metrics.current_watermark {
      self.metrics.record_drop()
      return
    }
    self.watermark_seen = true
    self.metrics.update_watermark(wm)
    let completed : Array[OrderedWindow] = []
    let retained : Map[String, Array[OrderedWindow]] = Map([])
    for key, bucket in self.buckets {
      let kept : Array[OrderedWindow] = []
      for entry in bucket {
        if wm.get_timestamp() >= entry.state.window.get_end() {
          completed.push(entry)
          self.active_count = self.active_count - 1
        } else { kept.push(entry) }
      }
      if kept.length() > 0 { retained[key] = kept }
    }
    self.buckets = retained
    for entry in ordered_windows(completed) { emit_window(entry.state, self.metrics, out) }
    if self.active_count == 0 { self.next_order = 0L }
    self.metrics.record_out()
    out.collect(record)
  } else {
    self.metrics.record_out()
    out.collect(record)
  }
}

///|
pub fn KeyedWindowOperator::active_window_count(self : KeyedWindowOperator) -> Int { self.active_count }

///|
/// Active-state visits on data arrival (excludes interval-merger internals).
pub fn KeyedWindowOperator::probe_count(self : KeyedWindowOperator) -> Int64 { self.candidate_probes }
