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
/// Replaces absorbed windows with the merged window in an active window set.
pub fn SessionWindowMerger::update_window_list(
  existing : Array[TimeWindow],
  result : MergeResult,
) -> Array[TimeWindow] {
  let updated : Array[TimeWindow] = []
  for i = 0; i < existing.length(); i = i + 1 {
    let mut was_retired = false
    for j = 0; j < result.retired_windows.length(); j = j + 1 {
      if existing[i] == result.retired_windows[j] {
        was_retired = true
        break
      }
    }
    if !was_retired {
      updated.push(existing[i])
    }
  }
  updated.push(result.merged_window)
  updated
}
