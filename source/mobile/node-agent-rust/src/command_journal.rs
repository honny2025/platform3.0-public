use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Entry {
    cmd_id: String,
    ts: f64,
}

pub struct CommandJournal {
    path: PathBuf,
    seen: HashMap<String, f64>,
    unavailable: bool,
}

impl CommandJournal {
    pub fn open(path: PathBuf) -> Result<Self, String> {
        let mut seen = HashMap::new();
        if path.exists() {
            let file = fs::File::open(&path).map_err(|e| e.to_string())?;
            let mut reader = BufReader::new(file);
            let mut line = Vec::new();
            loop {
                line.clear();
                let read = reader.read_until(b'\n', &mut line).map_err(|e| e.to_string())?;
                if read == 0 {
                    break;
                }
                if !line.ends_with(b"\n") {
                    return Err("command journal has an unterminated tail; manual recovery required".into());
                }
                line.pop();
                let line = std::str::from_utf8(&line).map_err(|e| e.to_string())?;
                let entry: Entry = serde_json::from_str(line).map_err(|e| e.to_string())?;
                if entry.cmd_id.is_empty() || !entry.ts.is_finite() {
                    return Err("invalid command journal entry".into());
                }
                seen.insert(entry.cmd_id, entry.ts);
            }
        }
        Ok(Self { path, seen, unavailable: false })
    }

    pub fn mark_before_execution(&mut self, cmd_id: &str, ts: f64) -> Result<bool, String> {
        if self.unavailable {
            return Err("command journal unavailable after I/O failure".into());
        }
        if self.seen.contains_key(cmd_id) {
            return Ok(true);
        }
        if cmd_id.is_empty() || cmd_id.len() > 128 || !ts.is_finite() {
            return Err("invalid command id or timestamp".into());
        }
        let result = (|| -> Result<(), String> {
            if let Some(parent) = self.path.parent() {
                fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            let mut file = OpenOptions::new().create(true).read(true).append(true)
                .open(&self.path).map_err(|e| e.to_string())?;
            let length = file.metadata().map_err(|e| e.to_string())?.len();
            if length > 0 {
                let mut last = [0u8; 1];
                file.seek(std::io::SeekFrom::End(-1)).map_err(|e| e.to_string())?;
                file.read_exact(&mut last).map_err(|e| e.to_string())?;
                if last[0] != b'\n' {
                    return Err("command journal has an unterminated tail; manual recovery required".into());
                }
            }
            let mut entry = serde_json::to_vec(&Entry { cmd_id: cmd_id.to_string(), ts })
                .map_err(|e| e.to_string())?;
            entry.push(b'\n');
            file.write_all(&entry)
                .and_then(|_| file.sync_data())
                .map_err(|e| e.to_string())
        })();
        if let Err(error) = result {
            self.unavailable = true;
            return Err(error);
        }
        self.seen.insert(cmd_id.to_string(), ts);
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::CommandJournal;
    use std::io::Write;

    #[test]
    fn rejects_same_command_after_restart() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        let mut first = CommandJournal::open(path.clone()).unwrap();
        assert!(!first.mark_before_execution("cmd-1", 100.0).unwrap());
        assert!(first.mark_before_execution("cmd-1", 101.0).unwrap());
        drop(first);

        let mut restarted = CommandJournal::open(path.clone()).unwrap();
        assert!(restarted.mark_before_execution("cmd-1", 102.0).unwrap());
        assert!(!restarted.mark_before_execution("cmd-2", 102.0).unwrap());
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents.lines().count(), 2);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn corrupt_journal_fails_closed() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        std::fs::write(&path, b"{broken\n").unwrap();
        assert!(CommandJournal::open(path.clone()).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn unterminated_corrupt_tail_fails_closed_without_modification() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        let mut journal = CommandJournal::open(path.clone()).unwrap();
        assert!(!journal.mark_before_execution("cmd-safe", 100.0).unwrap());
        drop(journal);

        let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"cmd_id\":\"partially-written").unwrap();
        drop(file);

        assert!(CommandJournal::open(path.clone()).is_err());
        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(contents.ends_with("{\"cmd_id\":\"partially-written"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn append_refuses_unterminated_tail_without_concatenating() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        let mut journal = CommandJournal::open(path.clone()).unwrap();
        assert!(!journal.mark_before_execution("cmd-safe", 100.0).unwrap());

        let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"cmd_id\":\"partial\"").unwrap();
        drop(file);
        let before = std::fs::read(&path).unwrap();

        assert!(journal.mark_before_execution("cmd-new", 101.0).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn complete_corrupt_line_still_fails_closed() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        std::fs::write(&path, b"{broken\n").unwrap();
        assert!(CommandJournal::open(path.clone()).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn valid_unterminated_entry_fails_closed_without_modification() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        std::fs::write(&path, br#"{"cmd_id":"possibly-executed","ts":100.0}"#).unwrap();
        assert!(CommandJournal::open(path.clone()).is_err());
        assert_eq!(
            std::fs::read(&path).unwrap(),
            br#"{"cmd_id":"possibly-executed","ts":100.0}"#
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn retains_first_id_after_old_window_is_filled() {
        let path = std::env::temp_dir().join(format!("edge-command-{}.jsonl", uuid::Uuid::new_v4()));
        let mut journal = CommandJournal::open(path.clone()).unwrap();
        for index in 0..520 {
            assert!(!journal.mark_before_execution(&format!("win-{index}"), index as f64).unwrap());
        }
        assert!(journal.mark_before_execution("win-0", 521.0).unwrap());
        drop(journal);
        let mut restarted = CommandJournal::open(path.clone()).unwrap();
        assert!(restarted.mark_before_execution("win-0", 522.0).unwrap());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn io_failure_poison_prevents_later_admission() {
        let dir = std::env::temp_dir().join(format!("edge-command-{}", uuid::Uuid::new_v4()));
        let path = dir.join("commands.jsonl");
        let mut journal = CommandJournal::open(path.clone()).unwrap();
        std::fs::create_dir_all(&path).unwrap();
        assert!(journal.mark_before_execution("cmd-1", 100.0).is_err());
        std::fs::remove_dir(&path).unwrap();
        assert!(journal.mark_before_execution("cmd-2", 101.0).is_err());
        assert!(!path.exists());
        std::fs::remove_dir(dir).unwrap();
    }
}
