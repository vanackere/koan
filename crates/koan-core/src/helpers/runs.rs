//! Which rows of a list are one record under one heading.
//!
//! A queue or a playlist is in the order someone chose, so a record is a run
//! of rows next to each other, never gathered from across the list: two
//! visits to one record are two runs.

/// A row's place among the records of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunRole {
    /// On no record: a row of its own.
    Alone,
    /// The only track of its run. It gets no heading, because the heading would
    /// take more room than the track.
    Single,
    /// The first row of a run of two or more, under the record's heading.
    Opens,
    /// A later row of the run above.
    Continues,
}

/// What a row says about the record it is on.
#[derive(Debug, Clone, Copy)]
pub struct RecordOf<'a> {
    /// The library's record, where the row is a library track.
    pub album_id: Option<i64>,
    pub album: &'a str,
    pub album_artist: &'a str,
}

impl RecordOf<'_> {
    /// Whether this row is on the record of a run opened by `first`, the run
    /// so far filed under `id`. Two records can share a title and artist, as
    /// editions do: the id tells them apart wherever the run and the row both
    /// have one, whichever row of the run gave it.
    fn joins(&self, first: &Self, id: Option<i64>) -> bool {
        match (id, self.album_id) {
            (Some(a), Some(b)) => a == b,
            _ => self.album == first.album && self.album_artist == first.album_artist,
        }
    }
}

/// Each row's place among the records of `rows`, in order.
pub fn record_runs(rows: &[RecordOf]) -> Vec<RunRole> {
    let mut roles = Vec::with_capacity(rows.len());
    let mut i = 0;
    while i < rows.len() {
        let first = &rows[i];
        if first.album.is_empty() {
            roles.push(RunRole::Alone);
            i += 1;
            continue;
        }
        let mut id = first.album_id;
        let len = 1 + rows[i + 1..]
            .iter()
            .take_while(|r| {
                let joins = r.joins(first, id);
                id = id.or(r.album_id);
                joins
            })
            .count();
        if len == 1 {
            roles.push(RunRole::Single);
        } else {
            roles.push(RunRole::Opens);
            roles.extend(std::iter::repeat_n(RunRole::Continues, len - 1));
        }
        i += len;
    }
    roles
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(album_id: Option<i64>, album: &str) -> RecordOf<'_> {
        RecordOf {
            album_id,
            album,
            album_artist: "Artist",
        }
    }

    #[test]
    fn rows_next_to_each_other_on_one_record_are_one_run() {
        use RunRole::*;
        let rows = [
            row(Some(1), "Record"),
            row(Some(1), "Record"),
            row(None, ""),
            row(Some(2), "Other"),
            row(Some(1), "Record"),
        ];
        // A run of one track gets no heading, even if the record appears again
        // later in the queue.
        assert_eq!(
            record_runs(&rows),
            [Opens, Continues, Alone, Single, Single]
        );
    }

    #[test]
    fn an_id_tells_editions_apart_and_a_missing_one_falls_back_to_the_names() {
        use RunRole::*;
        let rows = [
            row(Some(1), "Record"),
            row(Some(2), "Record"),
            row(None, "Record"),
            row(Some(2), "Record"),
        ];
        assert_eq!(record_runs(&rows), [Single, Opens, Continues, Continues]);
        // A run opened without an id takes the first id it meets.
        let rows = [
            row(None, "Record"),
            row(Some(1), "Record"),
            row(Some(2), "Record"),
        ];
        assert_eq!(record_runs(&rows), [Opens, Continues, Single]);
    }
}
