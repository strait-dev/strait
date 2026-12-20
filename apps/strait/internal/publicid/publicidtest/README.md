# publicidtest

Finds the ids in a sent message that have no prefix, and calls the API with public ids for a test that knows the
stored ones. Only tests and test harnesses import it.

## Interface

- `Bare`: the path of every field of a JSON message whose text or key holds a UUID.
- `BareHeaders`: the names of the headers whose value holds one.
- `Customer`: a handler that sends each UUID of a request on with the prefix of its kind, and gives the test the answer
  with UUIDs.
- `Transport`: the same over HTTP, for the client of a test harness.
- `Request`: one request with public ids.
- `Stored`: an answer with a UUID in place of each public id.

## Hides

Walking a message of any shape, and what a UUID looks like inside a longer text.

## Seams

None.

## Edges

Imports `domain` and `publicid`. Imported by the tests of the packages that send something.

## Data

None.

## How it works

It decodes the message and looks at every text in it. A message that is no JSON is one text.

## Invariants and gotchas

- `Customer` finds the kind of an id by the part of the path before it or by the name of its field. A test that sends text
  that is no id, or that reads the public form itself, calls the server without it.
- It also reports the ids a customer wrote in a result or a log line, which Strait sends as they are. Leave such ids out
  of a test message.

## Testing

`go test ./internal/publicid/publicidtest/`

## Changing it

A test that expects one bare id names its path, so a second one still fails.
