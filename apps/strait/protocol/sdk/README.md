# What every SDK shares

The words and the names of the Strait SDKs, whatever their language. An SDK of a new language starts here. There is no
product code here, and the server does not read these files.

## Files

- [`GLOSSARY.md`](GLOSSARY.md): what each word means. A word that is also in the [glossary of the server](../../../../GLOSSARY.md)
  means the same there.
- `names.json`: every public name that the SDKs share, with its arguments in order and its options. The words are in
  snake_case, and each SDK writes them in the case of its language.

This folder is the source. An SDK copies it with the [worker protocol](../worker/v1/README.md) and the
[workflow protocol](../workflow/v1/README.md), and one of its tests compares `names.json` with what the SDK exports, in
both directions. What only one language has stays in that SDK, with the reason. To add or rename a shared name, change it
here first.

## One set of names for every SDK

The names have to work in TypeScript, Go, Python, Ruby and Rust. TypeScript is the only SDK that is published. All SDKs share the words, the order of the arguments, the
behavior and the error codes, and differ only in case: `wait_for_event` is `waitForEvent` in TypeScript and `WaitForEvent`
in Go. The alternative was to let each SDK pick the names its community likes. It is not taken, so that one page of docs,
one support answer and one coding agent work for all of them.

A name must therefore be legal and safe in all five languages, which is why some look longer than one language needs:
`continue_as_new`, because `continue` is a keyword in Python and Rust, and `send_event`, because `send` belongs to every
object in Ruby. The conformance suite proves that the SDKs behave the same.

## A job has no waits

The server can hold the run of a job until an event arrives or a child run ends, but an SDK has no call for it in the
context of a job. Such a call would not wait: it returns, the run is held, and later the job starts again from the top,
while `wait_for_event` of a workflow gives the event and goes on. One name would have two behaviors, and a timeout would
end the run of the job where a step gives nothing.

Waiting is what a workflow is for, so that is the one way in every SDK. Do not add a wait to the context of a job because
the server has a route for it.

## Two deadlines

The attempt deadline is when the current attempt of a job must have ended. It is `deadline` in the context of a job, and
the next attempt has a new one. The run deadline is when the whole run must have ended, its retries and waits included. An
SDK never calls one by the name of the other.
