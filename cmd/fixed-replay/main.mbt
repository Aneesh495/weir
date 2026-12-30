///|
/// Finite synthetic fixed-window replay, using the real native operator.
/// Each labelled history is independent, with no real source or transport.
fn field(payload : @types.EventPayload, key : String) -> String {
  match payload.get_field(key) {
    Some(v) => v.to_string()
    None => "missing"
  }
}

///|
fn run_case(mode : String, codes : Array[Int], case_id : String) -> Unit {
  let size = @types.Duration::from_seconds(4L)
  let tumbling = @window.TumblingEventTimeWindows::of(size)
  let sliding = @window.SlidingEventTimeWindows::of(size, @types.Duration::from_seconds(2L))
  let op = if mode == "t" {
    @operator.WindowOperator::new("fixed_tumbling", fn(ts) { tumbling.assign_windows(ts) })
  } else {
    @operator.WindowOperator::new("fixed_sliding", fn(ts) { sliding.assign_windows(ts) })
  }
  let col = @operator.Collector::new()
  let times = [-3L, -1L, 0L, 2L, 5L, -1L, 2L, 4L, 10L]
  let values = [1L, 3L, 5L, 7L, 9L]
  for step = 0; step <= codes.length(); step = step + 1 {
    let code = if step < codes.length() { codes[step] } else { 8 }
    let ts = @types.Timestamp::from_seconds(times[code])
    let record = if code < 5 {
      @types.StreamRecord::data(if code == 1 || code == 4 { "b" } else { "a" }, ts, @types.EventPayload::int(values[code]))
    } else {
      @types.StreamRecord::watermark(ts)
    }
    op.process_element(record, col)
    let rows = col.drain()
    let prefix = "FIXED|" + mode + "|" + case_id + "|" + step.to_string() + "|"
    for i = 0; i < rows.length(); i = i + 1 {
      let row = rows[i]
      if row.is_watermark() {
        println(prefix + "W|" + row.get_timestamp().to_millis().to_string())
      } else {
        let p = row.get_payload()
        println(prefix + "S|" + row.get_key() + "|" + field(p, "window_start") + "|" + field(p, "window_end") + "|" + field(p, "count") + "|" + field(p, "sum"))
      }
    }
    println(prefix + "A|" + op.active_window_count().to_string())
  }
}

///|
fn main {
  let mut bound = 1
  for depth = 0; depth <= 4; depth = depth + 1 {
    for code = 0; code < bound; code = code + 1 {
      let digits : Array[Int] = []
      let mut n = code
      let mut case_id = "p"
      for i = 0; i < depth; i = i + 1 {
        let digit = n % 8
        digits.push(digit)
        case_id = case_id + digit.to_string()
        n = n / 8
      }
      run_case("t", digits, case_id)
      run_case("s", digits, case_id)
    }
    bound = bound * 8
  }
}
