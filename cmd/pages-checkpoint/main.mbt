///|
/// Capture every bounded acknowledgement sequence from the original coordinator.
/// The browser only selects these actual local native snapshots.
fn emit(prefix : Array[String]) -> Unit {
  let c = @checkpoint.CheckpointCoordinator::new()
  let ts = @types.Timestamp::from_seconds(1000L)
  let id = c.trigger_checkpoint(["A", "B", "C"], ts)
  let mut path = ""
  let mut last = false
  for i = 0; i < prefix.length(); i = i + 1 {
    let op = prefix[i]
    let seq = (i + 1).to_int64()
    let entry = @state.MemTableEntry::new(op, Some(@types.EventPayload::int(seq)), seq)
    last = c.acknowledge(id, op, [entry], ts)
    path = path + op
  }
  let mut manifest = "-"
  let mut valid = true
  match c.get_snapshot_manifest(id) {
    None => ()
    Some(snapshots) => {
      manifest = ""
      for i = 0; i < snapshots.length(); i = i + 1 {
        let (op, entries) = snapshots[i]
        manifest = manifest + op
        let mut first = 0L
        for j = 0; j < prefix.length(); j = j + 1 {
          if prefix[j] == op && first == 0L {
            first = (j + 1).to_int64()
          }
        }
        if first == 0L || entries.length() != 1 {
          valid = false
        } else if entries[0] != @state.MemTableEntry::new(op, Some(@types.EventPayload::int(first)), first) {
          valid = false
        }
      }
    }
  }
  let latest = c.get_latest_completed_id() is Some(_)
  println("WEIR|" + path + "|" + last.to_string() + "|" + manifest + "|" + valid.to_string() + "|" + latest.to_string())
}

///|
fn main {
  let alphabet = ["A", "B", "C", "X"]
  let mut bound = 1
  for depth = 0; depth <= 4; depth = depth + 1 {
    for code = 0; code < bound; code = code + 1 {
      let prefix : Array[String] = []
      let mut n = code
      for i = 0; i < depth; i = i + 1 {
        prefix.push(alphabet[n % 4])
        n = n / 4
      }
      emit(prefix)
    }
    bound = bound * 4
  }
}
