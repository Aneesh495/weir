///|
/// Dynamic interval merger for session window defragmentation.
///
/// Merges overlapping or contiguous session intervals into consolidated
/// windows and identifies merged-out redundant intervals for state collation.

///|
/// Result of merging an incoming session window with existing active sessions.
pub struct MergeResult {
  merged_window : TimeWindow
  retired_windows : Array[TimeWindow]
}

///|
/// Checks and consolidates overlapping session windows.
pub struct SessionWindowMerger {
  _unit : Unit
}

///|
/// Creates a SessionWindowMerger instance.
pub fn SessionWindowMerger::new() -> SessionWindowMerger {
  { _unit: () }
}

///|
/// Merges a new candidate window into a list of existing active windows.
/// Returns the new merged window and any existing windows that were absorbed.
pub fn SessionWindowMerger::merge(
  existing : Array[TimeWindow],
  candidate : TimeWindow,
) -> MergeResult {
  let (result, _) = merge_with_work(existing, candidate)
  result
}

///|
fn merge_with_work(
  existing : Array[TimeWindow],
  candidate : TimeWindow,
) -> (MergeResult, Int64) {
  // Retain the previous behavior for malformed/inverted intervals.
  if candidate.start > candidate.end {
    return merge_unordered_with_work(existing, candidate)
  }
  // A disconnected candidate has no incident edge in the interval graph.
  // Validate the inputs and prove that fact before allocating sort buffers.
  let mut work = 0L
  let mut touches = false
  for win in existing {
    work = work + 1L
    if win.start > win.end {
      return merge_unordered_with_work(existing, candidate)
    }
    if candidate.start <= win.end && win.start <= candidate.end {
      touches = true
    }
  }
  if !touches {
    return ({ merged_window: candidate, retired_windows: [] }, work)
  }
  let windows : Array[TimeWindow] = []
  let mut order : Array[Int] = []
  for i = 0; i < existing.length(); i = i + 1 {
    windows.push(existing[i])
    order.push(i)
    work = work + 1L
  }
  let candidate_idx = existing.length()
  windows.push(candidate)
  order.push(candidate_idx)
  work = work + 1L
  let n = windows.length()

  // Stable bottom-up mergesort on indices, keeping input identity.
  let mut width = 1
  while width < n {
    let next : Array[Int] = []
    let mut left = 0
    while left < n {
      let middle = if width > n - left { n } else { left + width }
      let stop = if width > n - middle { n } else { middle + width }
      let mut i = left
      let mut j = middle
      while i < middle || j < stop {
        if j >= stop || (i < middle && windows[order[i]] <= windows[order[j]]) {
          next.push(order[i])
          i = i + 1
        } else {
          next.push(order[j])
          j = j + 1
        }
        work = work + 1L
      }
      left = stop
    }
    order = next
    width = if width > n - width { n } else { width * 2 }
  }

  // A sorted interval component ends at the first strictly disjoint start.
  // Touching intervals and equal zero-length endpoints belong together.
  let mut component_start = 0
  let mut component_stop = n
  let mut current = windows[order[0]]
  let mut contains_candidate = order[0] == candidate_idx
  work = work + 1L
  for i = 1; i < n; i = i + 1 {
    let win = windows[order[i]]
    work = work + 1L
    if win.start <= current.end {
      current = current.merge(win)
      contains_candidate = contains_candidate || order[i] == candidate_idx
    } else {
      if contains_candidate {
        component_stop = i
        break
      }
      component_start = i
      current = win
      contains_candidate = order[i] == candidate_idx
    }
  }

  // Restore the original order and multiplicity, not sorted retirement order.
  let absorbed = FixedArray::make(existing.length(), false)
  for i = component_start; i < component_stop; i = i + 1 {
    let idx = order[i]
    if idx != candidate_idx {
      absorbed[idx] = true
    }
    work = work + 1L
  }
  let retired : Array[TimeWindow] = []
  for i = 0; i < existing.length(); i = i + 1 {
    if absorbed[i] {
      retired.push(existing[i])
    }
    work = work + 1L
  }
  ({ merged_window: current, retired_windows: retired }, work)
}

///|
fn merge_unordered_with_work(
  existing : Array[TimeWindow],
  candidate : TimeWindow,
) -> (MergeResult, Int64) {
  let mut work = 0L
  let mut current = candidate
  // The candidate may bridge a neighbour that was examined earlier.
  // Expand to a fixed point, then emit retired entries in original order.
  let absorbed : Array[Bool] = []
  for i = 0; i < existing.length(); i = i + 1 {
    work = work + 1L
    absorbed.push(false)
  }
  let mut changed = true
  while changed {
    changed = false
    for i = 0; i < existing.length(); i = i + 1 {
      work = work + 1L
      if !absorbed[i] {
        let win = existing[i]
        if current.intersects(win) || current.end == win.start || win.end == current.start {
          current = current.merge(win)
          absorbed[i] = true
          changed = true
        }
      }
    }
  }
  let retired : Array[TimeWindow] = []
  for i = 0; i < existing.length(); i = i + 1 {
    work = work + 1L
    if absorbed[i] {
      retired.push(existing[i])
    }
  }
  ({ merged_window: current, retired_windows: retired }, work)
}

///|
/// Build a sorted copy for exact membership. The input order and duplicate
/// instances remain untouched; this index is only a membership predicate.
fn retired_index_with_work(result : MergeResult) -> (Array[TimeWindow], Int64) {
  let mut sorted : Array[TimeWindow] = []
  let mut work = 0L
  for i = 0; i < result.retired_windows.length(); i = i + 1 {
    sorted.push(result.retired_windows[i])
    work = work + 1L
  }
  let n = sorted.length()
  let mut width = 1
  while width < n {
    let next : Array[TimeWindow] = []
    let mut left = 0
    while left < n {
      let middle = if width > n - left { n } else { left + width }
      let stop = if width > n - middle { n } else { middle + width }
      let mut i = left
      let mut j = middle
      while i < middle || j < stop {
        if j >= stop || (i < middle && sorted[i] <= sorted[j]) {
          next.push(sorted[i])
          i = i + 1
        } else {
          next.push(sorted[j])
          j = j + 1
        }
        work = work + 1L
      }
      left = stop
    }
    sorted = next
    width = if width > n - width { n } else { width * 2 }
  }
  (sorted, work)
}

///|
fn retired_contains_with_work(
  sorted : Array[TimeWindow],
  target : TimeWindow,
) -> (Bool, Int64) {
  let mut lo = 0
  let mut hi = sorted.length()
  let mut work = 0L
  while lo < hi {
    let mid = lo + (hi - lo) / 2
    let found = sorted[mid]
    work = work + 1L
    if found == target {
      return (true, work)
    }
    if found < target {
      lo = mid + 1
    } else {
      hi = mid
    }
  }
  (false, work)
}

///|
/// Returns a reusable exact predicate over retired endpoints. Each query
/// is logarithmic in the number of retired windows, regardless of their order.
pub fn SessionWindowMerger::retired_membership(
  result : MergeResult,
) -> (TimeWindow) -> Bool {
  let (sorted, _) = retired_index_with_work(result)
  fn(win) {
    let (present, _) = retired_contains_with_work(sorted, win)
    present
  }
}

///|
/// Replaces absorbed windows with the merged window in an active window set.
pub fn SessionWindowMerger::update_window_list(
  existing : Array[TimeWindow],
  result : MergeResult,
) -> Array[TimeWindow] {
  let (updated, _) = update_window_list_with_work(existing, result)
  updated
}

///|
fn update_window_list_with_work(
  existing : Array[TimeWindow],
  result : MergeResult,
) -> (Array[TimeWindow], Int64) {
  let updated : Array[TimeWindow] = []
  let (sorted, build_work) = retired_index_with_work(result)
  let mut work = build_work
  for i = 0; i < existing.length(); i = i + 1 {
    let (was_retired, query_work) = retired_contains_with_work(sorted, existing[i])
    work = work + query_work
    if !was_retired {
      updated.push(existing[i])
    }
  }
  updated.push(result.merged_window)
  (updated, work)
}
