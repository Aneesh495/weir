///|
/// Comprehensive tests for streaming operators: Map, FlatMap, Filter, KeyBy, WindowOperator, and TemporalJoin.

///|
test "map operator transforms records and forwards control" {
  let map_op = MapOperator::new("double_metric", fn(rec) {
    let new_val = match rec.get_payload() {
      @types.EventPayload::DoublePayload(d) => @types.EventPayload::double(d * 2.0)
      _ => rec.get_payload()
    }
    @types.StreamRecord::data(rec.get_key(), rec.get_timestamp(), new_val)
  })

  let col = Collector::new()
  let ts = @types.Timestamp::from_seconds(10L)
  let r_in = @types.StreamRecord::data("temp", ts, @types.EventPayload::double(25.0))
  map_op.process_element(r_in, col)

  assert_eq(col.length(), 1)
  let r_out = col.drain()[0]
  assert_true(r_out.get_payload() == @types.EventPayload::double(50.0))
  assert_eq(map_op.metrics.in_records, 1L)
  assert_eq(map_op.metrics.out_records, 1L)
}

///|
test "flatmap operator expands single record into multiple" {
  let flat_op = FlatMapOperator::new("word_expand", fn(rec) {
    let ts = rec.get_timestamp()
    [
      @types.StreamRecord::data("word", ts, @types.EventPayload::string("token_1")),
      @types.StreamRecord::data("word", ts, @types.EventPayload::string("token_2")),
    ]
  })

  let col = Collector::new()
  let ts = @types.Timestamp::from_seconds(10L)
  let r_in = @types.StreamRecord::data("doc", ts, @types.EventPayload::null())
  flat_op.process_element(r_in, col)

  assert_eq(col.length(), 2)
  let drained = col.drain()
  assert_true(drained[0].get_payload() == @types.EventPayload::string("token_1"))
  assert_true(drained[1].get_payload() == @types.EventPayload::string("token_2"))
}

///|
test "filter operator discards non-matching events" {
  let filter_op = FilterOperator::new("high_temp", fn(rec) {
    match rec.get_payload() {
      @types.EventPayload::DoublePayload(d) => d > 30.0
      _ => false
    }
  })

  let col = Collector::new()
  let ts = @types.Timestamp::from_seconds(10L)
  let r_cold = @types.StreamRecord::data("temp", ts, @types.EventPayload::double(20.0))
  let r_hot = @types.StreamRecord::data("temp", ts, @types.EventPayload::double(35.0))

  filter_op.process_element(r_cold, col)
  assert_eq(col.length(), 0)
  assert_eq(filter_op.metrics.dropped_records, 1L)

  filter_op.process_element(r_hot, col)
  assert_eq(col.length(), 1)
  assert_eq(filter_op.metrics.out_records, 1L)
}

///|
test "key_by operator rekeys stream records" {
  let keyby = KeyByOperator::new("region_key", fn(rec) {
    match rec.get_payload().get_field("region") {
      Some(@types.EventPayload::StringPayload(r)) => r
      _ => "unknown"
    }
  })

  let col = Collector::new()
  let ts = @types.Timestamp::from_seconds(10L)
  let payload = @types.EventPayload::map([("region", @types.EventPayload::string("us-east"))])
  let r_in = @types.StreamRecord::data("raw_event", ts, payload)

  keyby.process_element(r_in, col)
  assert_eq(col.length(), 1)
  let r_out = col.drain()[0]
  assert_eq(r_out.get_key(), "us-east")
}

///|
test "window operator accumulates and triggers on watermark" {
  let sz = @types.Duration::from_seconds(10L)
  let assigner = @window.TumblingEventTimeWindows::of(sz)
  let win_op = WindowOperator::new("tumble_10s", fn(ts) {
    assigner.assign_windows(ts)
  })

  let col = Collector::new()

  // Ingest events in [0..10s) window
  let r1 = @types.StreamRecord::data("cpu", @types.Timestamp::from_seconds(2L), @types.EventPayload::double(10.0))
  let r2 = @types.StreamRecord::data("cpu", @types.Timestamp::from_seconds(6L), @types.EventPayload::double(20.0))
  win_op.process_element(r1, col)
  win_op.process_element(r2, col)
  assert_eq(col.length(), 0) // Window has not fired yet!
  assert_eq(win_op.active_window_count(), 1)

  // Watermark at 5s does not trigger window ending at 10s
  let wm_5 = @types.StreamRecord::watermark(@types.Timestamp::from_seconds(5L))
  win_op.process_element(wm_5, col)
  assert_eq(col.length(), 1) // Only watermark forwarded
  let _ = col.drain()

  // Watermark at 10s FIRES the [0..10s) window!
  let wm_10 = @types.StreamRecord::watermark(@types.Timestamp::from_seconds(10L))
  win_op.process_element(wm_10, col)
  assert_eq(col.length(), 2) // 1 window result record + 1 watermark record!

  let outputs = col.drain()
  let win_res = outputs[0]
  assert_eq(win_res.get_key(), "cpu")
  assert_true(win_res.get_payload().get_field("count") == Some(@types.EventPayload::int(2L)))
  assert_true(win_res.get_payload().get_field("sum") == Some(@types.EventPayload::double(30.0)))
  assert_eq(win_op.active_window_count(), 0) // State purged!
}

///|
test "temporal join operator matches left and right stream events within window" {
  let lower = @types.Duration::from_seconds(2L)
  let upper = @types.Duration::from_seconds(2L)
  let join_op = TemporalJoinOperator::new("order_payment_join", lower, upper)
  let col = Collector::new()

  // Order arrives at t=10s on Left
  let r_order = @types.StreamRecord::data(
    "order_100",
    @types.Timestamp::from_seconds(10L),
    @types.EventPayload::string("order_created"),
  )
  join_op.process_left(r_order, col)
  assert_eq(col.length(), 0) // No match on Right yet

  // Payment arrives at t=11s on Right (within [8s..12s])
  let r_pay = @types.StreamRecord::data(
    "order_100",
    @types.Timestamp::from_seconds(11L),
    @types.EventPayload::string("payment_cleared"),
  )
  join_op.process_right(r_pay, col)
  assert_eq(col.length(), 1) // Match found!

  let joined = col.drain()[0]
  assert_eq(joined.get_key(), "order_100")
  assert_true(joined.get_payload().get_field("left") == Some(@types.EventPayload::string("order_created")))
  assert_true(joined.get_payload().get_field("right") == Some(@types.EventPayload::string("payment_cleared")))
}


///|
test "session operator bridges disjoint keyed aggregates and emits once" {
  let op = WindowOperator::new_session("sessions", @types.Duration::from_seconds(5L))
  let col = Collector::new()
  let times = [0L, 9L, 5L]
  let orders = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]]
  for i = 0; i < orders.length(); i = i + 1 {
    let session = WindowOperator::new_session("ordered_sessions", @types.Duration::from_seconds(5L))
    for j = 0; j < 3; j = j + 1 {
      let index = orders[i][j]
      session.process_element(@types.StreamRecord::data("alpha", @types.Timestamp::from_seconds(times[index]), @types.EventPayload::int(2L)), col)
    }
    session.process_element(@types.StreamRecord::data("beta", @types.Timestamp::from_seconds(5L), @types.EventPayload::int(7L)), col)
    assert_eq(session.active_window_count(), 2)
    session.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(10L)), col)
    let first = col.drain()
    assert_eq(first.length(), 2)
    assert_eq(first[0].get_key(), "beta")
    assert_true(first[0].get_payload().get_field("sum") == Some(@types.EventPayload::double(7.0)))
    session.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(14L)), col)
    let second = col.drain()
    assert_eq(second.length(), 2)
    assert_eq(second[0].get_key(), "alpha")
    assert_true(second[0].get_payload().get_field("count") == Some(@types.EventPayload::int(3L)))
    assert_true(second[0].get_payload().get_field("sum") == Some(@types.EventPayload::double(6.0)))
    assert_true(second[0].get_payload().get_field("window_start") == Some(@types.EventPayload::int(0L)))
    assert_true(second[0].get_payload().get_field("window_end") == Some(@types.EventPayload::int(14000L)))
    assert_eq(session.active_window_count(), 0)
  }
  assert_eq(op.active_window_count(), 0)
}

///|
// Independent count-by-tick sweep, not an interval-merger implementation.
test "session summaries equal a literal tick histogram on every three-event sequence" {
  for a = 0L; a < 6L; a = a + 1L {
    for b = 0L; b < 6L; b = b + 1L {
      for c = 0L; c < 6L; c = c + 1L {
        let op = WindowOperator::new_session("histogram", @types.Duration::from_seconds(2L))
        let col = Collector::new()
        let times = [a, b, c]
        for i = 0; i < times.length(); i = i + 1 {
          op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(times[i]), @types.EventPayload::int(1L)), col)
        }
        let starts : Array[Int64] = []
        let ends : Array[Int64] = []
        let counts : Array[Int64] = []
        for tick = 0L; tick < 6L; tick = tick + 1L {
          let mut multiplicity = 0L
          for i = 0; i < times.length(); i = i + 1 {
            if times[i] == tick {
              multiplicity = multiplicity + 1L
            }
          }
          if multiplicity > 0L {
            let last = starts.length() - 1
            if last >= 0 && tick <= ends[last] {
              ends[last] = tick + 2L
              counts[last] = counts[last] + multiplicity
            } else {
              starts.push(tick)
              ends.push(tick + 2L)
              counts.push(multiplicity)
            }
          }
        }
        op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(10L)), col)
        let actual = col.drain()
        assert_eq(actual.length(), starts.length() + 1)
        assert_eq(op.active_window_count(), 0)
        for i = 0; i < starts.length(); i = i + 1 {
          let mut matches = 0
          for j = 0; j < actual.length() - 1; j = j + 1 {
            let payload = actual[j].get_payload()
            if payload.get_field("window_start") == Some(@types.EventPayload::int(starts[i] * 1000L)) {
              assert_true(payload.get_field("window_end") == Some(@types.EventPayload::int(ends[i] * 1000L)))
              assert_true(payload.get_field("count") == Some(@types.EventPayload::int(counts[i])))
              assert_true(payload.get_field("sum") == Some(@types.EventPayload::double(counts[i].to_double())))
              matches = matches + 1
            }
          }
          assert_eq(matches, 1)
        }
      }
    }
  }
}


///|
test "inclusive session watermarks prevent re-opening emitted touching windows" {
  let col = Collector::new()
  let op = WindowOperator::new_session("session_watermark", @types.Duration::from_seconds(5L))
  op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(0L), @types.EventPayload::int(2L)), col)
  op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(5L)), col)
  let first = col.drain()
  assert_eq(first.length(), 2)
  assert_eq(op.active_window_count(), 0)
  for t = 4L; t <= 5L; t = t + 1L {
    op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(t), @types.EventPayload::int(90L)), col)
  }
  op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(4L)), col)
  op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(5L)), col)
  assert_eq(op.metrics.dropped_records, 4L)
  assert_eq(op.active_window_count(), 0)
  assert_eq(col.length(), 0)
  op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(6L), @types.EventPayload::int(3L)), col)
  op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(11L)), col)
  let second = col.drain()
  assert_eq(second.length(), 2)
  assert_true(second[0].get_payload().get_field("count") == Some(@types.EventPayload::int(1L)))
  assert_true(second[0].get_payload().get_field("sum") == Some(@types.EventPayload::double(3.0)))
  assert_eq(op.active_window_count(), 0)
}


///|
test "fixed window watermarks reject late records and never emit a duplicate interval" {
  let size = @types.Duration::from_seconds(4L)
  let slide = @types.Duration::from_seconds(2L)
  let tumbling = @window.TumblingEventTimeWindows::of(size)
  let sliding = @window.SlidingEventTimeWindows::of(size, slide)
  for mode = 0; mode < 2; mode = mode + 1 {
    let op = if mode == 0 {
      WindowOperator::new("tumbling", fn(ts) { tumbling.assign_windows(ts) })
    } else {
      WindowOperator::new("sliding", fn(ts) { sliding.assign_windows(ts) })
    }
    let col = Collector::new()
    op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(1L), @types.EventPayload::int(2L)), col)
    op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(4L)), col)
    let emitted = col.drain()
    assert_eq(emitted.length(), if mode == 0 { 2 } else { 3 })
    assert_eq(op.active_window_count(), 0)
    for ts = 1L; ts <= 4L; ts = ts + 1L {
      op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(ts), @types.EventPayload::int(99L)), col)
    }
    op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(2L)), col)
    op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(4L)), col)
    assert_eq(op.metrics.dropped_records, 6L)
    assert_eq(op.active_window_count(), 0)
    assert_eq(col.length(), 0)
    op.process_element(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(5L), @types.EventPayload::int(3L)), col)
    op.process_element(@types.StreamRecord::watermark(@types.Timestamp::from_seconds(8L)), col)
    let second = col.drain()
    assert_eq(second.length(), if mode == 0 { 2 } else { 3 })
    for i = 0; i < second.length() - 1; i = i + 1 {
      assert_true(second[i].get_payload().get_field("count") == Some(@types.EventPayload::int(1L)))
      assert_true(second[i].get_payload().get_field("sum") == Some(@types.EventPayload::double(3.0)))
    }
    assert_eq(op.active_window_count(), 0)
  }
}


///|
test "temporal join retains asymmetric future matches" {
  let op = TemporalJoinOperator::new("asymmetric", @types.Duration::from_seconds(2L), @types.Duration::from_seconds(10L))
  let col = Collector::new()
  op.process_left(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(10L), @types.EventPayload::int(10L)), col)
  op.on_watermark(@types.Watermark::from_seconds(15L))
  op.process_right(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(18L), @types.EventPayload::int(18L)), col)
  assert_eq(col.length(), 1)
  assert_true(col.drain()[0].get_payload().get_field("left") == Some(@types.EventPayload::int(10L)))
}

///|
test "temporal join expiration uses opposite-side maximum time" {
  for lower = 1L; lower <= 4L; lower = lower + 1L {
    for upper = 1L; upper <= 4L; upper = upper + 1L {
      let op = TemporalJoinOperator::new("cutoffs", @types.Duration::from_seconds(lower), @types.Duration::from_seconds(upper))
      let col = Collector::new()
      for t = 1L; t <= 10L; t = t + 1L {
        op.process_left(@types.StreamRecord::data("left", @types.Timestamp::from_seconds(t), @types.EventPayload::int(t)), col)
        op.process_right(@types.StreamRecord::data("right", @types.Timestamp::from_seconds(t), @types.EventPayload::int(t)), col)
      }
      op.on_watermark(@types.Watermark::from_seconds(10L))
      let mut left_count = 0
      let mut right_count = 0
      for t = 1L; t <= 10L; t = t + 1L {
        if t + upper > 10L { left_count = left_count + 1 }
        if t + lower > 10L { right_count = right_count + 1 }
      }
      assert_eq(op.buffered_counts(), (left_count, right_count))
      assert_eq(col.length(), 0)
    }
  }
}


///|
test "temporal join rejects inclusive late records and regressive marks" {
  let op = TemporalJoinOperator::new("aligned", @types.Duration::from_seconds(10L), @types.Duration::from_seconds(2L))
  let col = Collector::new()
  op.process_right(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(10L), @types.EventPayload::int(10L)), col)
  op.on_watermark(@types.Watermark::from_seconds(15L))
  op.on_watermark(@types.Watermark::from_seconds(14L))
  op.on_watermark(@types.Watermark::from_seconds(15L))
  op.process_left(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(15L), @types.EventPayload::int(15L)), col)
  op.process_right(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(14L), @types.EventPayload::int(14L)), col)
  assert_eq(col.length(), 0)
  assert_eq(op.metrics.dropped_records, 4L)
  op.process_left(@types.StreamRecord::data("k", @types.Timestamp::from_seconds(19L), @types.EventPayload::int(19L)), col)
  assert_eq(col.length(), 1)
  assert_true(col.drain()[0].get_payload().get_field("right") == Some(@types.EventPayload::int(10L)))
  op.on_watermark(@types.Watermark::from_seconds(20L))
  let (_, right_count) = op.buffered_counts()
  assert_eq(right_count, 0)
}


///|
test "temporal join candidate probes on sparse and single-key workloads" {
  for keys = 1; keys <= 256; keys = keys * 256 {
    let op = TemporalJoinOperator::new("probe_count", @types.Duration::from_seconds(2L), @types.Duration::from_seconds(3L))
    let col = Collector::new()
    let mut expected_matches = 0
    for i = 0; i < 256; i = i + 1 {
      let key = (i % keys).to_string()
      op.process_right(@types.StreamRecord::data(key, @types.Timestamp::from_seconds(10L), @types.EventPayload::int(i.to_int64())), col)
    }
    for i = 0; i < 256; i = i + 1 {
      let key = (i % keys).to_string()
      op.process_left(@types.StreamRecord::data(key, @types.Timestamp::from_seconds(10L), @types.EventPayload::int(i.to_int64())), col)
      let actual = col.drain()
      let expected = 256 / keys
      expected_matches = expected_matches + expected
      assert_eq(actual.length(), expected)
      for k = 0; k < expected; k = k + 1 {
        assert_true(actual[k].get_payload().get_field("left") == Some(@types.EventPayload::int(i.to_int64())))
        assert_true(actual[k].get_payload().get_field("right") == Some(@types.EventPayload::int(((i % keys) + k * keys).to_int64())))
      }
    }
    assert_eq(expected_matches, 65536 / keys)
    println("JOIN-PROBES keys=" + keys.to_string() + " visits=" + op.probe_count().to_string() + " matched=" + expected_matches.to_string())
    assert_eq(op.probe_count(), expected_matches.to_int64())
  }
}


///|
// Literal global encounter-order oracle: compare pairs after every arrival,
// including time-disordered records before and after an aligned watermark.
test "keyed temporal join matches literal arrival oracle across asymmetric bounds" {
  for lower = 1L; lower <= 4L; lower = lower + 1L {
    for upper = 1L; upper <= 4L; upper = upper + 1L {
      let op = TemporalJoinOperator::new("literal", @types.Duration::from_seconds(lower), @types.Duration::from_seconds(upper))
      let col = Collector::new()
      let mut left : Array[@types.StreamRecord] = []
      let mut right : Array[@types.StreamRecord] = []
      let mut expected_probes = 0L
      let mut expected_drops = 0L
      for i = 0; i < 48; i = i + 1 {
        if i == 24 {
          op.on_watermark(@types.Watermark::from_seconds(12L))
          let lkeep : Array[@types.StreamRecord] = []
          let rkeep : Array[@types.StreamRecord] = []
          for k = 0; k < left.length(); k = k + 1 {
            if left[k].get_timestamp().to_millis() + upper * 1000L > 12000L { lkeep.push(left[k]) }
          }
          for k = 0; k < right.length(); k = k + 1 {
            if right[k].get_timestamp().to_millis() + lower * 1000L > 12000L { rkeep.push(right[k]) }
          }
          left = lkeep
          right = rkeep
        }
        let key = ((i * 7 + i / 3) % 5).to_string()
        let time = ((i * 11) % 21).to_int64()
        let record = @types.StreamRecord::data(key, @types.Timestamp::from_seconds(time), @types.EventPayload::int(i.to_int64()))
        let on_left = i % 3 != 0
        let late = i >= 24 && time <= 12L
        let expected : Array[(@types.EventPayload, @types.EventPayload)] = []
        if late {
          expected_drops = expected_drops + 1L
        } else if on_left {
          for k = 0; k < right.length(); k = k + 1 {
            let other = right[k]
            let delta = other.get_timestamp().to_millis() - time * 1000L
            if other.get_key() == key {
              expected_probes = expected_probes + 1L
              if delta >= -lower * 1000L && delta <= upper * 1000L {
                expected.push((record.get_payload(), other.get_payload()))
              }
            }
          }
          left.push(record)
        } else {
          for k = 0; k < left.length(); k = k + 1 {
            let other = left[k]
            let delta = time * 1000L - other.get_timestamp().to_millis()
            if other.get_key() == key {
              expected_probes = expected_probes + 1L
              if delta >= -lower * 1000L && delta <= upper * 1000L {
                expected.push((other.get_payload(), record.get_payload()))
              }
            }
          }
          right.push(record)
        }
        if on_left { op.process_left(record, col) } else { op.process_right(record, col) }
        let actual = col.drain()
        assert_eq(actual.length(), expected.length())
        for k = 0; k < actual.length(); k = k + 1 {
          let (l, r) = expected[k]
          assert_true(actual[k].get_payload().get_field("left") == Some(l))
          assert_true(actual[k].get_payload().get_field("right") == Some(r))
          assert_eq(actual[k].get_key(), key)
          assert_eq(actual[k].get_timestamp().to_millis(), record.get_timestamp().to_millis())
        }
        assert_eq(op.buffered_counts(), (left.length(), right.length()))
        assert_eq(op.probe_count(), expected_probes)
        assert_eq(op.metrics.dropped_records, expected_drops)
      }
      op.on_watermark(@types.Watermark::from_seconds(30L))
      assert_eq(op.buffered_counts(), (0, 0))
      assert_eq(op.left_buffer.length(), 0)
      assert_eq(op.right_buffer.length(), 0)
    }
  }
}

 
///|
// Golden truth tables generated using unbounded integer subtraction, not
// the representable endpoint arithmetic of the join operator.
test "temporal join matches exact differences at signed timestamp limits" {
  let times = [(-9223372036854775807L - 1L), -9223372036854775807L, -1L, 0L, 1L, 9223372036854775806L, 9223372036854775807L]
  let bounds = [0L, 1L, 2L, 9223372036854775806L, 9223372036854775807L]
  let expected = [
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, false, true, true, true, true, false, true, true, true, true, false, true, true, true, true, false, true, true, true, true, false, true, true,
    true, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false, true, false, false,
    false, false, true, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, false, false, false, true, true, false, false, false, true, true, false, false, false, true, true,
    false, false, false, true, true, false, false, false, true, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false,
    true, false, false, false, false, true, false, false, false, false, true, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, false, true, true, true, true, false, true,
    true, true, true, false, true, true, true, true, false, true, true, true, true, false, true, true, true, true, false, false, true, true, true, false,
    false, true, true, true, false, false, true, true, true, false, false, true, true, true, false, false, true, true, true, false, false, false, false, true,
    false, false, false, false, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, false,
    false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, false, true, true, true, true, false, true, true, true, true, false, true, true, true, true, false, true, true, true, true, false, true, true,
    true, true, false, false, false, true, true, false, false, false, true, true, false, false, false, true, true, false, false, false, true, true, false, false,
    false, true, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false, true, false, false, false, false, true, false,
    false, false, false, true, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, false, false, false, true, true, false, false, false, true, true, false, false, false, true, true,
    false, false, false, true, true, false, false, false, true, true, false, false, false, true, true, false, false, false, true, true, false, false, false, true,
    true, false, false, false, true, true, false, false, false, true, true, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, true, true, true, true, true, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, false, true, true, true, true, false, true,
    true, true, true, false, true, true, true, true, false, true, true, true, true, false, true, true, true, true, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, false,
    false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true,
  ]
  let mut index = 0
  for left in times {
    for right in times {
      for lower in bounds {
        for upper in bounds {
          let l = @types.StreamRecord::data("k", @types.Timestamp::from_micros(left), @types.EventPayload::int(11L))
          let r = @types.StreamRecord::data("k", @types.Timestamp::from_micros(right), @types.EventPayload::int(22L))
          for mode = 0; mode < 2; mode = mode + 1 {
            let op = TemporalJoinOperator::new("exact_delta", @types.Duration::from_micros(lower), @types.Duration::from_micros(upper))
            let col = Collector::new()
            if mode == 0 {
              op.process_left(l, col)
              op.process_right(r, col)
            } else {
              op.process_right(r, col)
              op.process_left(l, col)
            }
            let rows = col.drain()
            assert_eq(rows.length(), if expected[index] { 1 } else { 0 })
            if expected[index] {
              assert_true(rows[0].get_payload().get_field("left") == Some(@types.EventPayload::int(11L)))
              assert_true(rows[0].get_payload().get_field("right") == Some(@types.EventPayload::int(22L)))
              assert_eq(rows[0].get_timestamp().to_micros(), if mode == 0 { right } else { left })
            }
          }
          index = index + 1
        }
      }
    }
  }
  assert_eq(index, expected.length())
}

///|
test "temporal join retention is exact when cutoff would underflow" {
  let times = [(-9223372036854775807L - 1L), -9223372036854775807L, -1L, 0L, 1L, 9223372036854775806L, 9223372036854775807L]
  let bounds = [0L, 1L, 2L, 9223372036854775806L, 9223372036854775807L]
  let expected = [
    false, true, true, true, true, false, false, true, true, true, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, true, true, true, true, true, false, true, true, true, true, false, false, false,
    false, true, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, true, true,
    true, true, true, true, true, true, true, true, false, true, true, true, true, false, false, true, true, true, false, false, false, true, true, false,
    false, false, false, false, false, false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    false, true, true, true, true, false, false, true, true, true, false, false, false, false, true, false, false, false, false, false, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, false, true, true, true, true, false, false, false,
    true, true, false, false, false, false, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, false, true, true, true, true, false, false, true, true, true, true, true, true, true, true, true,
    true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
    false, true, true, true, true,
  ]
  let mut index = 0
  for time in times {
    for mark in times {
      for bound in bounds {
        let op = TemporalJoinOperator::new("exact_retention", @types.Duration::from_micros(bound), @types.Duration::from_micros(bound))
        let col = Collector::new()
        op.process_left(@types.StreamRecord::data("l", @types.Timestamp::from_micros(time), @types.EventPayload::int(time)), col)
        op.process_right(@types.StreamRecord::data("r", @types.Timestamp::from_micros(time), @types.EventPayload::int(time)), col)
        op.on_watermark(@types.Watermark::from_timestamp(@types.Timestamp::from_micros(mark)))
        let count = if expected[index] { 1 } else { 0 }
        assert_eq(op.buffered_counts(), (count, count))
        index = index + 1
      }
    }
  }
  assert_eq(index, expected.length())
}


///|
test "session merge keeps foreign keys and exact duplicate aggregate order" {
  let op = WindowOperator::new_session("retirement", @types.Duration::from_seconds(1L))
  let win = fn(start : Int64, end : Int64) {
    @window.TimeWindow::new(@types.Timestamp::from_micros(start), @types.Timestamp::from_micros(end))
  }
  let a = win(1L, 3L)
  let b = win(3L, 5L)
  let d = win(20L, 21L)
  op.active_windows.push({ key: "k", window: a, count: 2L, sum: 10000000000000000.0 })
  op.active_windows.push({ key: "other", window: a, count: 9L, sum: 40.0 })
  op.active_windows.push({ key: "k", window: b, count: 3L, sum: -10000000000000000.0 })
  op.active_windows.push({ key: "k", window: a, count: 4L, sum: 3.0 })
  op.active_windows.push({ key: "k", window: d, count: 8L, sum: -7.0 })
  let merged = op.merge_session_state("k", win(0L, 1L))
  assert_true(merged.window == win(0L, 5L))
  assert_eq(merged.count, 9L)
  assert_eq(merged.sum, 3.0)
  assert_eq(op.active_windows.length(), 3)
  assert_eq(op.active_windows[0].key, "other")
  assert_eq(op.active_windows[0].count, 9L)
  assert_true(op.active_windows[1].window == d)
  assert_eq(op.active_windows[2].count, 9L)
}

///|
test "keyed operator isolates unrelated windows and preserves global output order" {
  for mode = 0; mode < 2; mode = mode + 1 {
    let gap = @types.Duration::from_seconds(2L)
    let assigner = @window.TumblingEventTimeWindows::of(gap)
    let legacy = if mode == 0 { WindowOperator::new("old", fn(ts) { assigner.assign_windows(ts) }) } else { WindowOperator::new_session("old", gap) }
    let keyed = if mode == 0 { KeyedWindowOperator::new(fn(ts) { assigner.assign_windows(ts) }) } else { KeyedWindowOperator::new_session(gap) }
    let a = Collector::new()
    let b = Collector::new()
    for i = 0; i < 4096; i = i + 1 {
      let r = @types.StreamRecord::data(i.to_string(), @types.Timestamp::from_seconds(0L), @types.EventPayload::int(1L))
      legacy.process_element(r, a)
      keyed.process_element(r, b)
    }
    assert_eq(keyed.probe_count(), 0L)
    for value in [10000000000000000.0, -10000000000000000.0, 3.0] {
      let r = @types.StreamRecord::data("7", @types.Timestamp::from_seconds(1L), @types.EventPayload::double(value))
      legacy.process_element(r, a)
      keyed.process_element(r, b)
    }
    assert_eq(keyed.probe_count(), if mode == 0 { 3L } else { 6L })
    // Exercise rare counter compaction with nonempty interleaved buckets.
    keyed.next_order = 9223372036854775807L
    let r = @types.StreamRecord::data("new", @types.Timestamp::from_seconds(0L), @types.EventPayload::int(9L))
    legacy.process_element(r, a)
    keyed.process_element(r, b)
    for ts in [2L, 2L, 3L, 4L] {
      let mark = @types.StreamRecord::watermark(@types.Timestamp::from_seconds(ts))
      legacy.process_element(mark, a)
      keyed.process_element(mark, b)
      let expected = a.drain()
      let actual = b.drain()
      assert_eq(actual.length(), expected.length())
      for i = 0; i < expected.length(); i = i + 1 { assert_true(actual[i] == expected[i]) }
      assert_eq(keyed.active_window_count(), legacy.active_window_count())
    }
    assert_eq(keyed.active_window_count(), 0)
    assert_eq(keyed.next_order, 0L)
  }
}
