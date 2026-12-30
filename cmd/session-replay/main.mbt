///|
/// Read-only, finite synthetic event-time replay. Every prefix is independent.
fn field(payload : @types.EventPayload, key : String) -> String {
  match payload.get_field(key) {
    Some(v) => v.to_string()
    None => "missing"
  }
}

///|
fn emit(op : @operator.WindowOperator, col : @operator.Collector, case_id : String, step : Int, record : @types.StreamRecord) -> Unit {
  op.process_element(record, col)
  let rows = col.drain()
  let prefix = "SESSION|" + case_id + "|" + step.to_string() + "|"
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

///|
fn run_case(codes : Array[Int], case_id : String) -> Unit {
  let op = @operator.WindowOperator::new_session("offline_replay", @types.Duration::from_seconds(2L))
  let col = @operator.Collector::new()
  let times = [0L, 2L, 4L, 1L, 2L, 4L, 6L]
  let values = [1L, 3L, 5L, 7L]
  for i = 0; i < codes.length(); i = i + 1 {
    let code = codes[i]
    let ts = @types.Timestamp::from_seconds(times[code])
    let record = if code < 4 {
      @types.StreamRecord::data(if code == 3 { "b" } else { "a" }, ts, @types.EventPayload::int(values[code]))
    } else {
      @types.StreamRecord::watermark(ts)
    }
    emit(op, col, case_id, i, record)
  }
  emit(op, col, case_id, codes.length(), @types.StreamRecord::watermark(@types.Timestamp::from_seconds(9L)))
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
        let digit = n % 7
        digits.push(digit)
        case_id = case_id + digit.to_string()
        n = n / 7
      }
      run_case(digits, case_id)
    }
    bound = bound * 7
  }
}
