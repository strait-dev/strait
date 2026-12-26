The 11 run states and the moves a job run may make. `run_state_test.go` reads
this table and compares it with the move table in `run_state.go`, so a change to
either one alone fails the test.

| From | To |
|---|---|
| `scheduled` | `queued`, `canceled`, `expired` |
| `queued` | `running`, `canceled`, `expired`, `timed_out`, `paused` |
| `running` | `waiting`, `paused`, `completed`, `failed`, `timed_out`, `canceled`, `dead_letter`, `queued` |
| `waiting` | `running`, `queued`, `timed_out`, `canceled` |
| `paused` | `queued`, `canceled`, `timed_out` |
| `completed`, `failed`, `timed_out`, `expired`, `canceled`, `dead_letter` | none |
