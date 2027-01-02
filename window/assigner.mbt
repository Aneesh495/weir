///|
/// Window assigners for streaming event-time partitioning.
///
/// Implements tumbling, sliding (hopping), and session window allocation strategies.

///|
// Reduce both operands before subtracting: a signed timestamp minus an
// offset can exceed Int64 even when its phase is representable.
fn phase_residue(timestamp : Int64, offset : Int64, period : Int64) -> Int64 {
  let a = timestamp % period
  let b = offset % period
  let left = if a < 0L { a + period } else { a }
  let right = if b < 0L { b + period } else { b }
  let rem = left - right
  if rem < 0L { rem + period } else { rem }
}

///|
fn minimum_epoch() -> Int64 {
  -9223372036854775807L - 1L
}

///|
fn maximum_epoch() -> Int64 {
  9223372036854775807L
}

///|
/// Assigns events to fixed-size, non-overlapping tumbling windows.
pub struct TumblingEventTimeWindows {
  size : @types.Duration
  offset : @types.Duration
}

///|
/// Creates a tumbling window assigner with specified duration size.
pub fn TumblingEventTimeWindows::of(
  size : @types.Duration,
) -> TumblingEventTimeWindows {
  { size, offset: @types.Duration::zero() }
}

///|
/// Creates a tumbling window assigner with specified duration size and phase offset.
pub fn TumblingEventTimeWindows::of_with_offset(
  size : @types.Duration,
  offset : @types.Duration,
) -> TumblingEventTimeWindows {
  { size, offset }
}

///|
/// Assigns a timestamp to its corresponding tumbling TimeWindow.
pub fn TumblingEventTimeWindows::assign_windows(
  self : TumblingEventTimeWindows,
  timestamp : @types.Timestamp,
) -> Array[TimeWindow] {
  let ts = timestamp.to_micros()
  let off = self.offset.to_micros()
  let sz = self.size.to_micros()

  if sz <= 0L {
    return []
  }
  let rem = phase_residue(ts, off, sz)
  if ts < minimum_epoch() + rem {
    return []
  }
  let start_micros = ts - rem
  if start_micros > maximum_epoch() - sz {
    return []
  }
  let end_micros = start_micros + sz

  [
    TimeWindow::new(
      @types.Timestamp::from_micros(start_micros),
      @types.Timestamp::from_micros(end_micros),
    ),
  ]
}

///|
/// Assigns events to fixed-size, overlapping sliding (hopping) windows.
pub struct SlidingEventTimeWindows {
  size : @types.Duration
  slide : @types.Duration
  offset : @types.Duration
}

///|
/// Creates a sliding window assigner with size and slide intervals.
pub fn SlidingEventTimeWindows::of(
  size : @types.Duration,
  slide : @types.Duration,
) -> SlidingEventTimeWindows {
  { size, slide, offset: @types.Duration::zero() }
}

///|
/// Assigns a timestamp to all overlapping sliding windows.
pub fn SlidingEventTimeWindows::assign_windows(
  self : SlidingEventTimeWindows,
  timestamp : @types.Timestamp,
) -> Array[TimeWindow] {
  let ts = timestamp.to_micros()
  let off = self.offset.to_micros()
  let slide_sz = self.slide.to_micros()
  let win_sz = self.size.to_micros()

  if slide_sz <= 0L || win_sz <= 0L {
    return []
  }
  let windows : Array[TimeWindow] = []
  // Enumerate distance from the event, not the possibly overflowing
  // lower limit ts - win_sz. d < size is exactly half-open membership.
  let mut distance = phase_residue(ts, off, slide_sz)
  while distance < win_sz {
    if ts < minimum_epoch() + distance {
      break
    }
    let start = ts - distance
    if start <= maximum_epoch() - win_sz {
      windows.push(
        TimeWindow::new(
          @types.Timestamp::from_micros(start),
          @types.Timestamp::from_micros(start + win_sz),
        ),
      )
    }
    // Earlier windows can have valid end points even when the latest
    // candidate does not. Stop before the distance addition can wrap.
    if slide_sz >= win_sz - distance {
      break
    }
    distance = distance + slide_sz
  }

  // Reverse so windows are returned in chronological start order
  let result : Array[TimeWindow] = []
  for i = windows.length() - 1; i >= 0; i = i - 1 {
    result.push(windows[i])
  }
  result
}

///|
/// Assigns events to dynamic session windows separated by inactivity gaps.
pub struct SessionEventTimeWindows {
  inactivity_gap : @types.Duration
}

///|
/// Creates a session window assigner with maximum inactivity gap.
pub fn SessionEventTimeWindows::with_gap(
  inactivity_gap : @types.Duration,
) -> SessionEventTimeWindows {
  { inactivity_gap, }
}

///|
/// Assigns an event to an initial session window spanning [ts, ts + inactivity_gap).
pub fn SessionEventTimeWindows::assign_windows(
  self : SessionEventTimeWindows,
  timestamp : @types.Timestamp,
) -> Array[TimeWindow] {
  let gap = self.inactivity_gap.to_micros()
  let ts = timestamp.to_micros()
  if gap <= 0L || ts > maximum_epoch() - gap {
    return []
  }
  [TimeWindow::new(timestamp, @types.Timestamp::from_micros(ts + gap))]
}
