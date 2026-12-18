# telemetrytest

Records the spans, metrics and logs of a test in memory, so a test reads what the code reported
without a network.

## Interface

`Install(t)` takes the place of the global tracer and meter providers, the propagator and the
default logger until the test ends. `New(t)` leaves the globals alone and gives a `TracerProvider`,
a `MeterProvider` and a `Logger` to pass to the code. Both return a `Recorder`.

- Spans: `Spans`, `SpansNamed`, `Span` (the only one of a name) and `Open` (started and not ended).
  `Attribute` reads one attribute of a span.
- Metrics: `Metric` by name, and `Count` for the sum of an integer counter over matching points.
- Logs: `Logs`, each with its level, message, attributes by dotted key, and the trace and span of the
  context it was logged with.

## Invariants and gotchas

- A test that calls `Install` must not be parallel: the globals belong to the process.
- The recorder keeps what the code reported, before any exporter or log handler changes it. A test
  that a value is scrubbed must pass it through the production handler or processor.
- An instrument or tracer that a package holds in a variable reports nothing to `Install`. Read it
  through `New` and the constructor of the package.
- Do not swap the globals by hand. The defaults of OpenTelemetry pass everything on to the first
  provider that is set, for ever, so every later test of the package would get real spans. `Install`
  first replaces them with ones that do nothing.
- `telemetry.Init` and `telemetry.InitLogBridge` refuse an address outside the machine in a test
  binary, so an environment variable of the developer cannot send the telemetry of a test away.

## Testing

Test code, with its own tests.
